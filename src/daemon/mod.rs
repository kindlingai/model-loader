//! The reconcile loop connecting catalog, store, source, discovery, and
//! transfer modules: for every model a node wants, ensure its manifest and
//! files exist locally, pulling from LAN peers first and falling back to WAN
//! only when this node is root-eligible.

mod dedup;
mod disk;
mod evict;
mod peer;
mod pull;
mod pullstats;
mod purge;
mod reconcile;
mod relay;
mod requests;
mod reserve;

#[cfg(test)]
mod contract_test;
#[cfg(test)]
mod daemon_test;
#[cfg(test)]
mod dedup_test;
#[cfg(test)]
mod disk_test;
#[cfg(test)]
mod fleet_test;
#[cfg(test)]
mod hf_test;
#[cfg(test)]
mod partial_test;
#[cfg(test)]
mod pull_test;
#[cfg(test)]
mod pull_workers_test;
#[cfg(test)]
mod purge_test;
#[cfg(test)]
mod rate_test;
#[cfg(test)]
mod relay_test;
#[cfg(test)]
mod requests_test;
#[cfg(test)]
mod review_pullchunk_test;
#[cfg(test)]
mod review_pulldup_test;
#[cfg(test)]
mod review_runs_test;
#[cfg(test)]
mod review_whole_test;
#[cfg(test)]
mod scale_test;
#[cfg(test)]
mod small_test;
#[cfg(test)]
mod testutil;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::catalog::gofmt::os_error;
use crate::catalog::{Catalog, Selection};
use crate::discovery::Discoverer;
use crate::p2p::{P2pConfig, P2pManager};
use crate::request;
use crate::server::{self, DiskStatus, HeldStatus, ModelStatus, RemovalStatus, StatusResponse};
use crate::source;
use crate::store::{Manifest, RevisionState, Store};
use crate::transfer::{self, Ctx, Limiter, PeerClient, Rate, Reorder, Stats};
use crate::want::{self, Want};

pub use relay::parse_relay_for;
pub use reserve::InUse;

use disk::{Reserved, Serving};
use peer::{AVAILABILITY_QUERIES, Sources};
use pull::{CachedSources, DEFAULT_PULL_WORKERS, Flights, REORDER_BYTES};
use relay::CachedRelayed;
use requests::{ResolvedNeed, sort_by_priority};

/// Caps simultaneous segment transfers per node. home-ops hit real OOMs
/// at 4 concurrent Hugging Face downloads; 2 is a safe default for a box
/// that may also be serving an LLM workload.
const DEFAULT_MAX_CONCURRENT_TRANSFERS: usize = 2;

/// Classifies a daemon [`Error`]. Joined errors carry the union of their kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Model or range is not available for pull-through.
    NotPullable,
    /// No relayed peer holds the requested range.
    NotRelayed,
    /// A consumer checksum did not match.
    CheckFailed,
    /// Context was cancelled.
    Canceled,
    /// Context deadline expired.
    DeadlineExceeded,
    /// Range is unavailable at the peer.
    RangeUnavailable,
    /// Peer does not support `/segments`.
    NoSegments,
    /// Some pieces of a want were left out; the rest are fetched.
    SomePieces,
    /// A dedup twin is no longer held whole.
    NotHeld,
    /// Model is only available via peer-to-peer and peer-to-peer downloads are disabled.
    P2pDisabled,
}

impl ErrorKind {
    fn bit(self) -> u16 {
        1 << (self as u16)
    }
}

/// An error from the daemon; [`Error::is`] tests whether it carries a given [`ErrorKind`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    msg: String,
    kinds: u16,
}

impl Error {
    /// An error of `kind` with text `msg`.
    pub fn new(kind: ErrorKind, msg: impl Into<String>) -> Error {
        Error {
            msg: msg.into(),
            kinds: kind.bit(),
        }
    }

    /// An error of no particular kind.
    pub fn other(msg: impl Into<String>) -> Error {
        Error {
            msg: msg.into(),
            kinds: 0,
        }
    }

    /// Constructs a [`ErrorKind::NotPullable`] error.
    pub fn not_pullable() -> Error {
        Error::new(ErrorKind::NotPullable, server::ERR_NOT_PULLABLE)
    }

    /// Constructs a [`ErrorKind::NotRelayed`] error.
    pub fn not_relayed() -> Error {
        Error::new(ErrorKind::NotRelayed, server::ERR_NOT_RELAYED)
    }

    /// Returns whether this error carries `kind`.
    pub fn is(&self, kind: ErrorKind) -> bool {
        self.kinds & kind.bit() != 0
    }

    /// Whether this is a cancellation or a deadline.
    pub fn is_context(&self) -> bool {
        self.is(ErrorKind::Canceled) || self.is(ErrorKind::DeadlineExceeded)
    }

    /// Prefixes the error message while preserving its kinds.
    pub fn wrap(self, prefix: impl fmt::Display) -> Error {
        Error {
            msg: format!("{prefix}: {}", self.msg),
            kinds: self.kinds,
        }
    }

    /// Joins errors into one, placing each message on its own line and unioning their kinds.
    pub fn join(errs: impl IntoIterator<Item = Error>) -> Option<Error> {
        let mut out: Option<Error> = None;
        for e in errs {
            out = Some(match out {
                None => e,
                Some(o) => Error {
                    msg: format!("{}\n{}", o.msg, e.msg),
                    kinds: o.kinds | e.kinds,
                },
            });
        }
        out
    }

    /// The error as a [`server::Error`], for the server's traits.
    pub fn to_server(&self) -> server::Error {
        let kind = if self.is(ErrorKind::NotPullable) {
            server::ErrorKind::NotPullable
        } else if self.is(ErrorKind::NotRelayed) {
            server::ErrorKind::NotRelayed
        } else if self.is(ErrorKind::CheckFailed) {
            server::ErrorKind::CheckFailed
        } else {
            server::ErrorKind::Other
        };
        server::Error::new(kind, self.msg.clone())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}

impl From<transfer::Error> for Error {
    fn from(e: transfer::Error) -> Error {
        use transfer::ErrorKind as T;
        let mut kinds = 0;
        for (t, k) in [
            (T::RangeUnavailable, ErrorKind::RangeUnavailable),
            (T::NoSegments, ErrorKind::NoSegments),
            (T::CheckFailed, ErrorKind::CheckFailed),
            (T::Canceled, ErrorKind::Canceled),
            (T::DeadlineExceeded, ErrorKind::DeadlineExceeded),
        ] {
            if e.is(t) {
                kinds |= k.bit();
            }
        }
        Error {
            msg: e.to_string(),
            kinds,
        }
    }
}

impl From<want::Error> for Error {
    fn from(e: want::Error) -> Error {
        Error::other(e.0)
    }
}

/// An I/O error as Go writes it.
fn io_err(e: &io::Error) -> Error {
    Error::other(os_error(e))
}

/// Locks `m`, whatever a panic elsewhere left in it.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs blocking file work off the async threads, passing on a panic.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T, Error> {
    match tokio::task::spawn_blocking(f).await {
        Ok(v) => Ok(v),
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(Error::other(format!("blocking task: {e}"))),
    }
}

/// Waits for every task of `set`, passing on a panic.
async fn join_all_tasks(set: &mut JoinSet<()>) {
    while let Some(r) = set.join_next().await {
        if let Err(e) = r
            && e.is_panic()
        {
            std::panic::resume_unwind(e.into_panic());
        }
    }
}

/// Configures a [`Daemon`]. `store`, `catalog`, `selection`, `sources`
/// and `discoverer` are required (see [`Config::new`]); the rest have
/// sane defaults.
pub struct Config {
    /// This node's ID.
    pub node_id: String,
    /// The node's run-time mode: some combination of "root" and "peer". A
    /// node is WAN-eligible when it contains "root" (see
    /// [`Daemon::is_wan_eligible`]).
    pub roles: Vec<String>,

    /// The store.
    pub store: Store,
    /// Other stores to read, never initialized or modified.
    pub seed_stores: Vec<PathBuf>,
    /// If nonempty, reload this catalog before every selection.
    pub catalog_path: String,
    /// The catalog.
    pub catalog: Catalog,
    /// What this node wants.
    pub selection: Selection,
    /// The origins.
    pub sources: source::Registry,
    /// Finds the other nodes.
    pub discoverer: Arc<dyn Discoverer>,

    /// If set, re-read at the start of every reconcile pass, so a selection
    /// file created or edited after startup takes effect without a restart.
    /// A missing file is an empty selection; one that fails to parse
    /// leaves `selection` unchanged. Empty: none.
    pub selection_path: String,

    /// Talks to other nodes' HTTP APIs. Defaults to `PeerClient::new(None)`.
    pub peers: Option<PeerClient>,

    /// Bounds simultaneous segment transfers across all files and models.
    /// 0 or less: the default, 2.
    pub max_concurrent_transfers: i64,

    /// Re-hashes every held segment of a model the first time this process
    /// reconciles it, and fetches again any that no longer match the
    /// manifest.
    pub verify_on_start: bool,

    /// Bounds how many segments a root fetches from origins at once, for
    /// pull-through and for what it wants itself, and how many files of one
    /// model it fetches at once. 0 or less: the default, 4.
    pub pull_workers: i64,

    /// Caps, in bytes per second, what this node reads from origins, across
    /// every transfer. 0 is no cap.
    pub origin_rate: i64,
    /// Caps, in bytes per second, what this node reads from other nodes,
    /// across every transfer. 0 is no cap.
    pub peer_rate: i64,

    /// The segment size of manifests a root publishes for pull-through.
    /// Defaults to `store::DEFAULT_SEGMENT_SIZE`; tests set it small.
    pub segment_size: i64,

    /// If set, holds the named requests of local consumers. Their pieces
    /// are wanted along with the selection's.
    pub requests: Option<request::Registry>,

    /// The most the store may hold, in bytes. Fetches evict what they may
    /// to stay under it. 0 means no budget.
    pub disk_budget: i64,

    /// The free space, in bytes, to keep on the store's filesystem: fetches
    /// evict what they may to leave it. 0 means no floor.
    pub min_free: i64,

    /// Copies a file another revision in the store holds whole with the
    /// same sha256 instead of fetching it.
    pub dedup: bool,

    /// The nodes, as host:port, this node relays for. Empty: no relay.
    pub relay_for: Vec<String>,

    /// Peer-to-peer download and seeding configuration.
    pub p2p: P2pConfig,
}

impl Config {
    /// A Config of the required parts, everything else at its default.
    pub fn new(
        store: Store,
        catalog: Catalog,
        selection: Selection,
        sources: source::Registry,
        discoverer: Arc<dyn Discoverer>,
    ) -> Config {
        Config {
            node_id: String::new(),
            roles: Vec::new(),
            store,
            catalog,
            selection,
            sources,
            discoverer,
            selection_path: String::new(),
            seed_stores: Vec::new(),
            catalog_path: String::new(),
            peers: None,
            max_concurrent_transfers: 0,
            verify_on_start: false,
            pull_workers: 0,
            origin_rate: 0,
            peer_rate: 0,
            segment_size: 0,
            requests: None,
            disk_budget: 0,
            min_free: 0,
            dedup: false,
            relay_for: Vec::new(),
            p2p: P2pConfig::default(),
        }
    }
}

/// Builds a [`Daemon`] from `cfg`, applying defaults for unset fields.
pub fn new(cfg: Config) -> Arc<Daemon> {
    Daemon::new(cfg)
}

/// What `Daemon::mu` guards.
struct Shared {
    statuses: HashMap<String, ModelStatus>,
    disk: Option<DiskStatus>, // see disk_pass
    verified: HashSet<String>,
    reused: HashMap<String, i64>, // bytes copied by dedup, by want::key
    selection: Arc<Selection>,
    removals: Vec<RemovalStatus>, // see purge_pass
    held: Vec<HeldStatus>,        // see held_pass
}

/// What `run` has going: each model's updates channel, and the disk pass
/// (`None`).
type Busy = Arc<Mutex<HashMap<String, Option<watch::Sender<Option<Want>>>>>>;

/// Removes key from busy when dropped, so a task that panics frees it.
struct BusyKey(Busy, String);

impl Drop for BusyKey {
    fn drop(&mut self) {
        lock(&self.0).remove(&self.1);
    }
}

/// A hook tests set: called as each run pass starts.
type PassHook = Arc<dyn Fn() + Send + Sync>;

/// Runs the reconcile loop and reports status through the server's
/// traits ([`server::StatusProvider`] and the rest). Made by [`Daemon::new`]
/// behind an `Arc`.
pub struct Daemon {
    me: Weak<Daemon>,

    node_id: String,
    roles: Vec<String>,
    store: Store,
    catalog: RwLock<Arc<Catalog>>,
    seed_stores: Vec<PathBuf>,
    catalog_path: String,
    sources: Arc<source::Registry>,
    p2p: Arc<P2pManager>,
    discoverer: RwLock<Arc<dyn Discoverer>>,
    selection_path: Option<PathBuf>,
    peers: PeerClient,
    verify_on_start: bool,
    pull_workers: usize,
    segment_size_cfg: i64,
    requests: Option<Arc<request::Registry>>,
    disk_budget: i64,
    min_free: i64,
    evicted: AtomicI64, // held bytes evicted since start; see status
    #[cfg(test)]
    avail: Mutex<Option<Arc<dyn Fn() -> i64 + Send + Sync>>>, // stands in for the filesystem's free space
    dedup: bool,
    relay_for: Vec<String>,

    limit: Arc<Limiter>,    // segment transfers, by priority
    avail_slots: Semaphore, // see AVAILABILITY_QUERIES
    kick: Notify,           // see kick
    wants_gen: AtomicU64,   // see kick
    on_pass: Mutex<Option<PassHook>>,

    disk_mu: tokio::sync::Mutex<()>, // serializes making room and evicting
    reserved: Reserved,              // room held for fetches
    pin_mu: Mutex<()>,               // orders request changes and eviction
    bs: OnceLock<i64>,               // see block_size
    serving: Arc<Serving>,           // segments in use and active reclaims

    mu: Mutex<Shared>,
    change: watch::Sender<u64>, // bumped on every status change

    states: Mutex<HashMap<String, Arc<RevisionState>>>, // see rev_state
    state_load_mu: Mutex<()>, // orders state loads and retiring; see rev_state

    manifests: Arc<Flights<Arc<Manifest>>>, // see manifest
    relayed_calls: Arc<Flights<Option<server::RelayedHolder>>>, // see relayed_at
    pull_srcs_calls: Arc<Flights<Arc<Sources>>>, // see pull_sources
    claims: Mutex<HashMap<String, HashMap<usize, CancellationToken>>>, // see claim_segments
    pull_srcs: Mutex<HashMap<String, CachedSources>>,

    needs: Mutex<HashMap<String, ResolvedNeed>>, // see resolve_request
    pull_limit: Arc<Limiter>,                    // pull-through segment fetches, by priority
    pull_flush: Arc<Limiter>,                    // pull-through syncs to the store
    pull_reorder: Arc<Reorder>, // pull-through runs waiting for their file's whole-file hash
    pull_stats: Arc<Stats>,     // where pull-through transfers spend their time
    origin_rate: Option<Arc<Rate>>,
    peer_rate: Option<Arc<Rate>>,

    relayed: Mutex<HashMap<String, CachedRelayed>>, // see relayed_at
}

impl Daemon {
    /// Builds a Daemon from cfg, applying defaults for anything left zero.
    pub fn new(cfg: Config) -> Arc<Daemon> {
        let max_concurrent = match usize::try_from(cfg.max_concurrent_transfers) {
            Ok(n) if n > 0 => n,
            _ => DEFAULT_MAX_CONCURRENT_TRANSFERS,
        };
        let pull_workers = match usize::try_from(cfg.pull_workers) {
            Ok(n) if n > 0 => n,
            _ => DEFAULT_PULL_WORKERS,
        };
        let mut p2p_cfg = cfg.p2p;
        if p2p_cfg.catalog_dir.is_none() && !cfg.catalog_path.is_empty() {
            p2p_cfg.catalog_dir = std::path::Path::new(&cfg.catalog_path)
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(PathBuf::from);
        }
        let p2p = Arc::new(P2pManager::new(cfg.store.clone(), p2p_cfg));
        Arc::new_cyclic(|me| Daemon {
            me: me.clone(),
            node_id: cfg.node_id,
            roles: cfg.roles,
            store: cfg.store,
            catalog: RwLock::new(Arc::new(cfg.catalog)),
            seed_stores: cfg.seed_stores,
            catalog_path: cfg.catalog_path,
            sources: Arc::new(cfg.sources),
            p2p,
            discoverer: RwLock::new(cfg.discoverer),
            selection_path: Some(PathBuf::from(cfg.selection_path))
                .filter(|p| !p.as_os_str().is_empty()),
            peers: cfg.peers.unwrap_or_else(|| PeerClient::new(None)),
            verify_on_start: cfg.verify_on_start,
            pull_workers,
            segment_size_cfg: cfg.segment_size,
            requests: cfg.requests.map(Arc::new),
            disk_budget: cfg.disk_budget,
            min_free: cfg.min_free,
            evicted: AtomicI64::new(0),
            #[cfg(test)]
            avail: Mutex::new(None),
            dedup: cfg.dedup,
            relay_for: cfg.relay_for,
            limit: Arc::new(Limiter::new(max_concurrent)),
            avail_slots: Semaphore::new(AVAILABILITY_QUERIES),
            kick: Notify::new(),
            wants_gen: AtomicU64::new(0),
            on_pass: Mutex::new(None),
            disk_mu: tokio::sync::Mutex::new(()),
            reserved: Reserved::default(),
            pin_mu: Mutex::new(()),
            bs: OnceLock::new(),
            serving: Arc::default(),
            mu: Mutex::new(Shared {
                statuses: HashMap::new(),
                disk: None,
                verified: HashSet::new(),
                reused: HashMap::new(),
                selection: Arc::new(cfg.selection),
                removals: Vec::new(),
                held: Vec::new(),
            }),
            change: watch::Sender::new(0),
            states: Mutex::default(),
            state_load_mu: Mutex::new(()),
            manifests: Arc::default(),
            relayed_calls: Arc::default(),
            pull_srcs_calls: Arc::default(),
            claims: Mutex::default(),
            pull_srcs: Mutex::default(),
            needs: Mutex::default(),
            pull_limit: Arc::new(Limiter::new(pull_workers)),
            pull_flush: Arc::new(Limiter::new(pull_workers)),
            pull_reorder: Arc::new(Reorder::new(REORDER_BYTES)),
            pull_stats: Arc::default(),
            origin_rate: Rate::new(cfg.origin_rate),
            peer_rate: Rate::new(cfg.peer_rate),
            relayed: Mutex::default(),
        })
    }

    /// This daemon as an `Arc`, for tasks that outlive a borrow of it.
    fn arc(&self) -> Arc<Daemon> {
        self.me
            .upgrade()
            .expect("a daemon's methods run only while it is alive")
    }

    /// The catalog as it is now.
    fn catalog(&self) -> Arc<Catalog> {
        self.catalog
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    // Registry::for_model dispatches on each new model, not on cached catalog entries.
    fn set_catalog(&self, c: Catalog) {
        *self.catalog.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(c);
    }

    /// The discoverer as it is now.
    fn discoverer(&self) -> Arc<dyn Discoverer> {
        self.discoverer
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replaces the discoverer (tests do; Go assigns `cfg.Discoverer`).
    #[cfg(test)]
    fn set_discoverer(&self, d: Arc<dyn Discoverer>) {
        *self
            .discoverer
            .write()
            .unwrap_or_else(PoisonError::into_inner) = d;
    }

    /// The selection as it is now.
    fn selection(&self) -> Arc<Selection> {
        lock(&self.mu).selection.clone()
    }

    /// Sets the hook called as each run pass starts (tests).
    #[cfg(test)]
    fn set_on_pass(&self, f: impl Fn() + Send + Sync + 'static) {
        *lock(&self.on_pass) = Some(Arc::new(f));
    }

    /// Whether this node may fetch catalog entries from WAN when no LAN
    /// peer has them yet.
    pub fn is_wan_eligible(&self) -> bool {
        self.roles.iter().any(|r| r == "root")
    }

    /// Access to the peer-to-peer session manager.
    pub fn p2p(&self) -> &Arc<P2pManager> {
        &self.p2p
    }

    /// Loads a manifest off the async worker threads.
    pub(super) async fn load_manifest_async(
        &self,
        model: &str,
        revision: &str,
    ) -> io::Result<Manifest> {
        let st = self.store.clone();
        let (model, revision) = (model.to_string(), revision.to_string());
        blocking(move || st.load_manifest(&model, &revision))
            .await
            .unwrap_or_else(|e| Err(io::Error::other(e.to_string())))
    }

    /// Saves a manifest off the async worker threads.
    pub(super) async fn save_manifest_async(&self, mf: Manifest) -> io::Result<Manifest> {
        let st = self.store.clone();
        blocking(move || {
            st.save_manifest(&mf)?;
            Ok(mf)
        })
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e.to_string())))
    }

    /// Loads or retrieves a revision state off the async worker threads.
    pub(super) async fn rev_state_async(
        &self,
        m: &Arc<Manifest>,
    ) -> io::Result<Arc<RevisionState>> {
        let (d, m) = (self.arc(), m.clone());
        blocking(move || d.rev_state(&m))
            .await
            .unwrap_or_else(|e| Err(io::Error::other(e.to_string())))
    }

    /// Current status reported by `/status`.
    pub fn status(&self) -> StatusResponse {
        let g = lock(&self.mu);
        StatusResponse {
            node_id: self.node_id.clone(),
            roles: self.roles.clone(),
            models: g.statuses.values().cloned().collect(),
            disk: g.disk.map(|ds| DiskStatus {
                evicted_bytes: self.evicted.load(Ordering::Relaxed),
                ..ds
            }),
            removals: g.removals.clone(),
            download_control: true,
            held: g.held.clone(),
        }
    }

    fn set_status(&self, mut ms: ModelStatus) {
        ms.updated_at = time::OffsetDateTime::now_utc();
        let key = want::key(&ms.model, &ms.revision);
        let mut g = lock(&self.mu);
        ms.bytes_reused = g.reused.get(&key).copied().unwrap_or(0);
        g.statuses.insert(key, ms);
        self.notify();
    }

    /// Reconciles every wanted model immediately, then again every
    /// interval, until `cancel` is cancelled. Each tick re-reads the
    /// selection file and starts every wanted model that isn't still busy
    /// from an earlier tick, so a model whose fetch failed retries with
    /// freshly discovered peers on the next tick instead of waiting for
    /// every other model's transfer to finish. A failure is passed to
    /// `on_err`, which may be called concurrently, and does not stop the
    /// loop.
    pub async fn run<F>(&self, cancel: CancellationToken, interval: Duration, on_err: F)
    where
        F: Fn(Error) + Send + Sync + 'static,
    {
        let on_err = Arc::new(on_err);
        let me = self.arc();
        let ctx = Ctx::new(cancel.clone());
        // What runs now: a model's updates channel, or the disk pass.
        let busy: Busy = Arc::default();
        let tasks = TaskTracker::new();
        if self.is_wan_eligible() {
            let (d, cancel) = (me.clone(), cancel.clone());
            tasks.spawn(async move { d.log_pull_stats(cancel, pullstats::PULL_STATS_EVERY).await });
        }
        let mut ticker = tokio::time::interval_at(Instant::now() + interval, interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let generation = self.wants_gen.load(Ordering::SeqCst); // before the wants it goes with
            let hook = lock(&self.on_pass).clone();
            if let Some(f) = hook {
                f();
            }
            let (wants, err) = self.refresh_wants().await;
            if let Some(err) = err {
                on_err(err);
            }
            let start_disk = {
                let mut b = lock(&busy);
                if b.contains_key(DISK_PASS_KEY) {
                    false
                } else {
                    b.insert(DISK_PASS_KEY.to_string(), None);
                    true
                }
            };
            if start_disk {
                let (d, ctx, busy) = (me.clone(), ctx.clone(), busy.clone());
                tasks.spawn(async move {
                    let _key = BusyKey(busy, DISK_PASS_KEY.to_string());
                    d.disk_pass(&ctx).await;
                });
            }
            for w in wants {
                let key = want::key(&w.model.name, &w.model.revision);
                let rx = {
                    let mut b = lock(&busy);
                    if let Some(tx) = b.get(&key) {
                        // The pass under way starts what a new request asks
                        // for at a higher priority now (see reconcile_model).
                        if let Some(tx) = tx {
                            tx.send_replace(Some(w));
                        }
                        continue;
                    }
                    let (tx, rx) = watch::channel(None);
                    b.insert(key.clone(), Some(tx));
                    rx
                };
                let (d, ctx, busy, on_err) =
                    (me.clone(), ctx.clone(), busy.clone(), on_err.clone());
                tasks.spawn(async move {
                    let held = BusyKey(busy, key.clone());
                    let res = d.reconcile_model(&ctx, &w, Some(rx)).await;
                    drop(held);
                    if let Err(e) = res {
                        on_err(e.wrap(format!("model {key}")));
                    }
                    if d.wants_gen.load(Ordering::SeqCst) != generation {
                        d.wake(); // wants changed since they were read: look again.
                    }
                });
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = ticker.tick() => {}
                _ = self.kick.notified() => {}
            }
        }
        tasks.close();
        tasks.wait().await;
        self.p2p.stop_all();
    }

    /// Runs one pass over every catalog entry this node's selection wants,
    /// bringing each one's manifest and files up to date. Models are
    /// reconciled concurrently; file transfers are bounded by
    /// `max_concurrent_transfers` regardless of how many models are in
    /// flight.
    pub async fn reconcile(&self, cancel: &CancellationToken) -> Result<(), Error> {
        let (wants, sel_err) = self.refresh_wants().await;
        let ctx = Ctx::new(cancel.clone());
        let mut set = JoinSet::new();
        let me = self.arc();
        for (i, w) in wants.into_iter().enumerate() {
            let (d, ctx) = (me.clone(), ctx.clone());
            set.spawn(async move {
                let res = d.reconcile_model(&ctx, &w, None).await.map_err(|e| {
                    e.wrap(format!(
                        "model {}",
                        want::key(&w.model.name, &w.model.revision)
                    ))
                });
                (i, res)
            });
        }
        let mut errs: Vec<(usize, Error)> = Vec::new();
        while let Some(r) = set.join_next().await {
            match r {
                Ok((i, Err(e))) => errs.push((i, e)),
                Ok(_) => {}
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => errs.push((usize::MAX, Error::other(e.to_string()))),
            }
        }
        errs.sort_by_key(|(i, _)| *i);
        Error::join(errs.into_iter().map(|(_, e)| e).chain(sel_err)).map_or(Ok(()), Err)
    }

    /// Re-reads the selection file off the async threads and returns what this
    /// node wants now, dropping models it no longer wants from `/status`. A
    /// selection file that fails to parse leaves the last good selection in
    /// place and returns its error alongside the wants.
    async fn refresh_wants(&self) -> (Vec<Want>, Option<Error>) {
        let d = self.arc();
        let sel_err = blocking(move || {
            Error::join(
                [d.reload_catalog().err(), d.reload_selection().err()]
                    .into_iter()
                    .flatten(),
            )
        })
        .await
        .unwrap_or_else(Some);
        self.prune_expired_requests();
        let sel = self.selection();
        let (sel, prio) = self.with_requests(&sel);
        let (mut wants, err) = want::from_selection(&self.catalog(), &sel);
        sort_by_priority(&mut wants, &prio);
        self.prune_statuses(&wants);
        (
            wants,
            Error::join(sel_err.into_iter().chain(err.map(Error::from))),
        )
    }

    fn reload_catalog(&self) -> Result<(), Error> {
        if !self.catalog_path.is_empty() {
            let catalog =
                crate::catalog::load(&self.catalog_path).map_err(|e| Error::other(e.0))?;
            self.set_catalog(catalog);
        }
        Ok(())
    }

    fn reload_selection(&self) -> Result<(), Error> {
        let Some(path) = &self.selection_path else {
            return Ok(());
        };
        let sel = match crate::catalog::load_selection(path) {
            Ok(s) => s,
            Err(_) if matches!(std::fs::metadata(path), Err(e) if e.kind() == io::ErrorKind::NotFound) => {
                Selection::default()
            }
            Err(e) => return Err(Error::other(e.0)),
        };
        let _pin = lock(&self.pin_mu);
        lock(&self.mu).selection = Arc::new(sel);
        Ok(())
    }

    /// Drops models the selection no longer wants from `/status`.
    fn prune_statuses(&self, wants: &[Want]) {
        let keep: HashSet<String> = wants
            .iter()
            .map(|w| want::key(&w.model.name, &w.model.revision))
            .collect();
        lock(&self.mu).statuses.retain(|k, _| keep.contains(k));
    }

    /// Whether this process has re-verified `key` already.
    pub(super) fn visited(&self, key: &str) -> bool {
        lock(&self.mu).verified.contains(key)
    }

    pub(super) fn mark_visited(&self, key: &str) {
        lock(&self.mu).verified.insert(key.to_string());
    }
}

/// Keys the disk pass in `run`'s busy map; no model key contains NUL.
const DISK_PASS_KEY: &str = "\x00disk";

impl server::StatusProvider for Daemon {
    fn status(&self) -> StatusResponse {
        Daemon::status(self)
    }

    fn as_cataloger(&self) -> Option<&dyn server::Cataloger> {
        Some(self)
    }

    fn as_use_tracker(&self) -> Option<&dyn server::UseTracker> {
        Some(self)
    }

    fn as_state_source(&self) -> Option<&dyn server::StateSource> {
        Some(self)
    }
}
