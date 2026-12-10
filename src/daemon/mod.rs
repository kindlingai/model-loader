//! Port of the Go package `internal/daemon`: the reconcile loop that ties
//! the catalog, store, source, discovery, and transfer modules together:
//! for every model a node wants, make sure its manifest and files exist
//! locally, pulling from LAN peers first and falling back to WAN only when
//! this node is root-eligible and nobody on the LAN has it yet.
//!
//! One submodule per Go file: this file is `daemon.go`; `disk` (budget and
//! eviction), `pull` (a root's pull-through), `requests` (named local
//! requests), `peer` (peers and source order), `dedup` (copying a file the
//! store holds already), `relay` and `pullstats`.

mod dedup;
mod disk;
mod peer;
mod pull;
mod pullstats;
mod relay;
mod requests;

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
mod partial_test;
#[cfg(test)]
mod pull_test;
#[cfg(test)]
mod pull_workers_test;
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
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::catalog::gofmt::{os_error, path_error};
use crate::catalog::{Catalog, Selection};
use crate::discovery::Discoverer;
use crate::logf;
use crate::request;
use crate::server::{
    self, DiskStatus, ModelStatus, SELECTION_PARTIAL, STATE_DOWNLOADING, STATE_ERROR,
    STATE_PARTIAL, STATE_PENDING, STATE_READY, StatusResponse,
};
use crate::source;
use crate::store::{Manifest, RevisionState, Store};
use crate::transfer::{self, Ctx, Limiter, PeerClient, Rate, Reorder, Stats};
use crate::want::{self, Need, Want};

pub use disk::InUse;
pub use relay::parse_relay_for;

use disk::{Reserved, SpaceNeed, segment_needs};
use peer::{AVAILABILITY_QUERIES, Sources};
use pull::{CachedSources, DEFAULT_PULL_WORKERS, Flights, REORDER_BYTES, chunk_workers, lazy};
use relay::CachedRelayed;
use requests::{FileJob, ResolvedNeed, resolve_each, sort_by_priority};

/// Caps simultaneous segment transfers per node. home-ops hit real OOMs
/// at 4 concurrent Hugging Face downloads; 2 is a safe default for a box
/// that may also be serving an LLM workload.
const DEFAULT_MAX_CONCURRENT_TRANSFERS: usize = 2;

/// What an [`Error`] is, for Go's `errors.Is`. An error joined from
/// several is each kind any of them is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Go's `server.ErrNotPullable`.
    NotPullable,
    /// Go's `server.ErrNotRelayed`.
    NotRelayed,
    /// Wraps `store.ErrCheckFailed`: a consumer checksum did not match.
    CheckFailed,
    /// Go's `context.Canceled`.
    Canceled,
    /// Go's `context.DeadlineExceeded`.
    DeadlineExceeded,
    /// Go's `transfer.ErrRangeUnavailable`.
    RangeUnavailable,
    /// Go's `transfer.ErrNoSegments`.
    NoSegments,
    /// Some pieces of a want were left out; the rest are fetched.
    SomePieces,
    /// A dedup twin is no longer held whole.
    NotHeld,
}

impl ErrorKind {
    fn bit(self) -> u16 {
        1 << (self as u16)
    }
}

/// An error from the daemon. Its text is the Go implementation's;
/// [`Error::is`] stands in for `errors.Is`.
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

    /// Go's `server.ErrNotPullable`.
    pub fn not_pullable() -> Error {
        Error::new(ErrorKind::NotPullable, server::ERR_NOT_PULLABLE)
    }

    /// Go's `server.ErrNotRelayed`.
    pub fn not_relayed() -> Error {
        Error::new(ErrorKind::NotRelayed, server::ERR_NOT_RELAYED)
    }

    /// Go's `errors.Is(err, <the sentinel of kind>)`.
    pub fn is(&self, kind: ErrorKind) -> bool {
        self.kinds & kind.bit() != 0
    }

    /// Whether this is a cancellation or a deadline.
    pub fn is_context(&self) -> bool {
        self.is(ErrorKind::Canceled) || self.is(ErrorKind::DeadlineExceeded)
    }

    /// Go's `fmt.Errorf("<prefix>: %w", err)`.
    pub fn wrap(self, prefix: impl fmt::Display) -> Error {
        Error {
            msg: format!("{prefix}: {}", self.msg),
            kinds: self.kinds,
        }
    }

    /// Go's `errors.Join`: `None` for no errors, else one error with each
    /// text on its own line and every kind of each.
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

    /// Copies a file another revision in the store holds whole with the
    /// same sha256 instead of fetching it.
    pub dedup: bool,

    /// The nodes, as host:port, this node relays for. Empty: no relay.
    pub relay_for: Vec<String>,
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
            peers: None,
            max_concurrent_transfers: 0,
            verify_on_start: false,
            pull_workers: 0,
            origin_rate: 0,
            peer_rate: 0,
            segment_size: 0,
            requests: None,
            disk_budget: 0,
            dedup: false,
            relay_for: Vec::new(),
        }
    }
}

/// Go's `daemon.New`: builds a Daemon from cfg, applying defaults for
/// anything left zero.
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
    sources: Arc<source::Registry>,
    discoverer: RwLock<Arc<dyn Discoverer>>,
    selection_path: Option<PathBuf>,
    peers: PeerClient,
    verify_on_start: bool,
    pull_workers: usize,
    segment_size_cfg: i64,
    requests: Option<Arc<request::Registry>>,
    disk_budget: i64,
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
    serving: Arc<Mutex<HashMap<String, i64>>>, // segments in use; see use_key

    mu: Mutex<Shared>,
    change: watch::Sender<u64>, // bumped on every status change

    states: Mutex<HashMap<String, Arc<RevisionState>>>, // see rev_state
    state_load_mu: Mutex<()>, // orders state loads and retiring; see rev_state

    manifests: Arc<Flights<Arc<Manifest>>>, // see manifest
    relayed_calls: Arc<Flights<Option<server::RelayedHolder>>>, // see relayed_at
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
        Arc::new_cyclic(|me| Daemon {
            me: me.clone(),
            node_id: cfg.node_id,
            roles: cfg.roles,
            store: cfg.store,
            catalog: RwLock::new(Arc::new(cfg.catalog)),
            sources: Arc::new(cfg.sources),
            discoverer: RwLock::new(cfg.discoverer),
            selection_path: Some(PathBuf::from(cfg.selection_path))
                .filter(|p| !p.as_os_str().is_empty()),
            peers: cfg.peers.unwrap_or_else(|| PeerClient::new(None)),
            verify_on_start: cfg.verify_on_start,
            pull_workers,
            segment_size_cfg: cfg.segment_size,
            requests: cfg.requests.map(Arc::new),
            disk_budget: cfg.disk_budget,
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
            }),
            change: watch::Sender::new(0),
            states: Mutex::default(),
            state_load_mu: Mutex::new(()),
            manifests: Arc::default(),
            relayed_calls: Arc::default(),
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

    /// Replaces the catalog (tests do; Go assigns `cfg.Catalog`).
    #[cfg(test)]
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

    /// The status /status reports (Go's `Status`).
    pub fn status(&self) -> StatusResponse {
        let g = lock(&self.mu);
        StatusResponse {
            node_id: self.node_id.clone(),
            roles: self.roles.clone(),
            models: g.statuses.values().cloned().collect(),
            disk: g.disk,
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
            let (wants, err) = self.refresh_wants();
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
    }

    /// Runs one pass over every catalog entry this node's selection wants,
    /// bringing each one's manifest and files up to date. Models are
    /// reconciled concurrently; file transfers are bounded by
    /// `max_concurrent_transfers` regardless of how many models are in
    /// flight.
    pub async fn reconcile(&self, cancel: &CancellationToken) -> Result<(), Error> {
        let (wants, sel_err) = self.refresh_wants();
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

    /// Re-reads the selection file and returns what this node wants now,
    /// dropping models it no longer wants from /status. A selection file
    /// that fails to parse leaves the last good selection in place; its
    /// error is returned with the wants.
    fn refresh_wants(&self) -> (Vec<Want>, Option<Error>) {
        let sel_err = self.reload_selection().err();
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
        let _pin = lock(&self.pin_mu); // see put_request
        lock(&self.mu).selection = Arc::new(sel);
        Ok(())
    }

    /// Drops models the selection no longer wants, so /status doesn't keep
    /// advertising them after the selection file changes.
    fn prune_statuses(&self, wants: &[Want]) {
        let keep: HashSet<String> = wants
            .iter()
            .map(|w| want::key(&w.model.name, &w.model.revision))
            .collect();
        lock(&self.mu).statuses.retain(|k, _| keep.contains(k));
    }

    /// Brings w's manifest and files up to date. Files go highest request
    /// priority first, each fetched at its own (see file_priorities). A want
    /// received on `updates` while files are being fetched (one a new
    /// request changed) starts the files it gives a higher priority, or
    /// adds, at once, alongside those under way.
    async fn reconcile_model(
        &self,
        ctx: &Ctx,
        w: &Want,
        mut updates: Option<watch::Receiver<Option<Want>>>,
    ) -> Result<(), Error> {
        let m = &w.model;
        let manifest = match self.store.load_manifest(&m.name, &m.revision) {
            Ok(mf) => Arc::new(mf),
            Err(_) => match self.acquire_manifest(ctx, w).await {
                Ok(mf) => mf,
                Err(e) => {
                    let mut ms = ModelStatus {
                        model: m.name.clone(),
                        revision: m.revision.clone(),
                        state: STATE_PENDING.to_string(),
                        error: e.to_string(),
                        ..ModelStatus::default()
                    };
                    if !w.whole {
                        ms.selection = SELECTION_PARTIAL.to_string();
                    }
                    self.set_status(ms);
                    return Ok(()); // no source has it yet; retry on the next tick, not fatal.
                }
            },
        };

        // Some pieces left out: the rest are fetched; request_status
        // reports the bad one.
        let need = match resolve_each(&manifest, w) {
            (Some(n), _) => Arc::new(n),
            (None, err) => {
                let err = err.unwrap_or_else(|| Error::other("resolve failed"));
                self.set_status(ModelStatus {
                    model: m.name.clone(),
                    revision: m.revision.clone(),
                    state: STATE_ERROR.to_string(),
                    selection: SELECTION_PARTIAL.to_string(),
                    error: err.to_string(),
                    ..ModelStatus::default()
                });
                return Err(err);
            }
        };

        let rs = self
            .rev_state(&manifest)
            .map_err(|e| Error::other(format!("load state: {}", os_error(&e))))?;
        let key = want::key(&m.name, &m.revision);
        if self.verify_on_start && !self.visited(&key) {
            let (st, mf, rs2) = (self.store.clone(), manifest.clone(), rs.clone());
            let (dropped, res) = blocking(move || st.reverify(&mf, &rs2)).await?;
            res.map_err(|e| Error::other(format!("re-verify: {}", os_error(&e))))?;
            self.mark_visited(&key);
            if dropped > 0 {
                logf!(
                    "model-loader: {}@{}: re-verify dropped {} segments that no longer match the manifest",
                    m.name,
                    m.revision,
                    dropped
                );
            }
        }
        // A consumer checksum given after its range was fetched is checked
        // against the held bytes now; one that fails drops what it covers,
        // so the need is no longer satisfied and that is fetched again.
        {
            let (d, mf, n, rs2) = (self.arc(), manifest.clone(), need.clone(), rs.clone());
            if let Some(err) = blocking(move || d.apply_pending_checks(&mf, &n, &rs2)).await? {
                logf!("model-loader: {}@{}: {}", m.name, m.revision, err);
            }
        }
        if rs.complete() || need.satisfied(&manifest, &rs) {
            self.set_status(progress(w, &manifest, &need, &rs, STATE_READY));
            return Ok(());
        }

        self.set_status(progress(w, &manifest, &need, &rs, STATE_DOWNLOADING));

        let mut needs: Vec<SpaceNeed> = Vec::new();
        for (fi, fm) in manifest.files.iter().enumerate() {
            if let Some(fneed) = need.files.get(&fm.path) {
                needs.extend(segment_needs(
                    &manifest,
                    &rs,
                    fi,
                    &fneed.segments,
                    self.block_size(),
                ));
            }
        }
        let room = match self.make_room(ctx, needs).await {
            Ok(r) => r,
            Err(e) => {
                let mut ms = progress(w, &manifest, &need, &rs, STATE_ERROR);
                ms.error = e.to_string();
                self.set_status(ms);
                return Err(e);
            }
        };

        // A root holding a manifest it published for pull-through fetches
        // what it needs itself the same way it does for a peer: from the
        // origin, one fetch per segment however many ask.
        let pull = self.is_wan_eligible() && lazy(&manifest);
        let pass = Arc::new(Pass {
            d: self.arc(),
            ctx: ctx.clone(),
            w: w.clone(),
            manifest: manifest.clone(),
            need: need.clone(),
            rs: rs.clone(),
            pull,
            // A root fetches several files from the origin at once, so a
            // model of many files is not fetched one file at a time; their
            // segment fetches share its pull slots all the same.
            files: if pull { self.pull_workers } else { 1 },
            st: Mutex::new(PassState {
                errs: Vec::new(),
                last_progress: Instant::now(),
                started: HashSet::new(),
                queued: HashMap::new(),
                stale: false,
                srcs: None,
            }),
            twins: tokio::sync::OnceCell::new(),
        });
        if !pull {
            let s = pass.discover().await;
            lock(&pass.st).srcs = Some(s);
        }

        let prio = self.file_priorities(m, &manifest);
        let js = pass.jobs_for(&need, &prio);
        let mut runs: JoinSet<()> = JoinSet::new();
        runs.spawn(pass.clone().fetch(js));
        loop {
            tokio::select! {
                r = runs.join_next() => match r {
                    None => break,
                    Some(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                    Some(_) => {}
                },
                nw = next_update(&mut updates) => {
                    // A request made since the pass began does not wait for
                    // every file queued before it: its transfers take the
                    // next free slot, ahead of lower-priority ones (#59).
                    let n = match resolve_each(&manifest, &nw) {
                        (Some(n), _) => n,
                        (None, _) => continue,
                    };
                    let prio = self.file_priorities(m, &manifest);
                    let js = pass.jobs_for(&n, &prio);
                    if js.is_empty() {
                        continue;
                    }
                    let pass = pass.clone();
                    runs.spawn(async move {
                        let mut needs = Vec::new();
                        for j in &js {
                            needs.extend(segment_needs(
                                &pass.manifest,
                                &pass.rs,
                                j.fi,
                                &j.fneed.segments,
                                pass.d.block_size(),
                            ));
                        }
                        let room = match pass.d.make_room(&pass.ctx, needs).await {
                            Ok(r) => r,
                            Err(e) => {
                                lock(&pass.st).errs.push(e);
                                return;
                            }
                        };
                        pass.clone().fetch(js).await;
                        drop(room);
                    });
                }
            }
        }
        drop(room);
        let errs = std::mem::take(&mut lock(&pass.st).errs);
        if let Some(err) = Error::join(errs) {
            let mut ms = progress(w, &manifest, &need, &rs, STATE_ERROR);
            ms.error = err.to_string();
            self.set_status(ms);
            return Err(err);
        }

        self.set_status(progress(w, &manifest, &need, &rs, STATE_DOWNLOADING));
        Ok(())
    }

    /// Whether this process has re-verified key already.
    fn visited(&self, key: &str) -> bool {
        lock(&self.mu).verified.contains(key)
    }

    fn mark_visited(&self, key: &str) {
        lock(&self.mu).verified.insert(key.to_string());
    }

    /// Checks every consumer checksum in need that covers only held
    /// segments and has not matched before, and saves rs. Blocking.
    fn apply_pending_checks(&self, m: &Manifest, need: &Need, rs: &RevisionState) -> Option<Error> {
        let mut errs = Vec::new();
        let mut changed = false;
        for fm in &m.files {
            let Some(fneed) = need.files.get(&fm.path) else {
                continue;
            };
            let pending = transfer::pending_checks(fm, rs, &fneed.checks);
            if pending.is_empty() {
                continue;
            }
            changed = true;
            let path = self.store.file_path(&m.model, &m.revision, &fm.path);
            let f = match File::open(&path) {
                Ok(f) => f,
                Err(e) => {
                    // The file is gone: nothing the checks cover is held.
                    for c in &pending {
                        let (first, last) = c.segments(fm);
                        for i in first..=last {
                            rs.drop_segment(fm, i);
                        }
                    }
                    errs.push(Error::other(path_error("open", &path, &e)));
                    continue;
                }
            };
            if let Err(e) = transfer::apply_checks(&f, fm, rs, &fneed.checks) {
                errs.push(Error::from(e).wrap(&fm.path));
            }
        }
        if changed && let Err(e) = self.store.save_state(rs) {
            errs.push(io_err(&e));
        }
        Error::join(errs)
    }
}

/// Keys the disk pass in run's busy map; no model key has a NUL in it.
const DISK_PASS_KEY: &str = "\x00disk";

/// The next want on `updates`; never, without a channel or once its
/// sender is gone.
async fn next_update(updates: &mut Option<watch::Receiver<Option<Want>>>) -> Want {
    if let Some(rx) = updates {
        while rx.changed().await.is_ok() {
            if let Some(w) = rx.borrow_and_update().clone() {
                return w;
            }
        }
    }
    std::future::pending().await
}

/// Builds the status of w from its need and rs: ready once the whole
/// revision is held, partial once every needed piece of a partial want is
/// held, and downloading (or the given state) until then.
fn progress(w: &Want, m: &Manifest, need: &Need, rs: &RevisionState, state: &str) -> ModelStatus {
    let mut ms = ModelStatus {
        model: w.model.name.clone(),
        revision: w.model.revision.clone(),
        state: state.to_string(),
        bytes_total: need.bytes(m),
        bytes_done: need.bytes_done(m, rs),
        ..ModelStatus::default()
    };
    if !w.whole {
        ms.selection = SELECTION_PARTIAL.to_string();
    }
    if rs.complete() {
        ms.state = STATE_READY.to_string();
    } else if state != STATE_ERROR && need.satisfied(m, rs) {
        ms.state = STATE_PARTIAL.to_string();
    }
    ms
}

/// What the tasks of one reconcile pass share.
struct PassState {
    errs: Vec<Error>,
    last_progress: Instant,
    started: HashSet<String>,     // files this pass has begun
    queued: HashMap<String, i64>, // the priority each file was queued at
    stale: bool,                  // a file failed since srcs was found
    srcs: Option<Arc<Sources>>,
}

/// One reconcile pass over a model.
struct Pass {
    d: Arc<Daemon>,
    ctx: Ctx,
    w: Want,
    manifest: Arc<Manifest>,
    need: Arc<Need>,
    rs: Arc<RevisionState>,
    pull: bool,
    files: usize,
    st: Mutex<PassState>,
    twins: tokio::sync::OnceCell<dedup::Twins>, // see dedup; read when first needed
}

impl Pass {
    /// The model's sources as discovery finds them now.
    async fn discover(&self) -> Arc<Sources> {
        let m = &self.w.model;
        // A discovery hiccup shouldn't block falling back to WAN.
        let peers = self
            .d
            .discoverer()
            .peers(&self.ctx.cancel)
            .await
            .unwrap_or_default();
        Arc::new(
            self.d
                .build_sources(&self.ctx, m, &self.manifest, peers)
                .await,
        )
    }

    /// The files n needs that are neither held nor begun, and not yet
    /// queued at their priority in prio or higher, highest first, marked
    /// queued.
    fn jobs_for(&self, n: &Need, prio: &HashMap<String, i64>) -> Vec<FileJob> {
        let mut st = lock(&self.st);
        let mut js = Vec::new();
        for (fi, fm) in self.manifest.files.iter().enumerate() {
            let Some(fneed) = n.files.get(&fm.path) else {
                continue;
            };
            if st.started.contains(&fm.path) || self.rs.view(fm, |fs| fs.complete) {
                continue;
            }
            let p = prio.get(&fm.path).copied().unwrap_or(0);
            if let Some(&q) = st.queued.get(&fm.path)
                && p <= q
            {
                continue;
            }
            st.queued.insert(fm.path.clone(), p);
            js.push(FileJob {
                fi,
                fneed: fneed.clone(),
                prio: p,
            });
        }
        js.sort_by_key(|j| std::cmp::Reverse(j.prio));
        js
    }

    /// Fetches the files of js in turn, `files` at a time, skipping those
    /// another call began. Each one's transfers ask for slots at its
    /// priority, here and, through the priority header, at a root pulling
    /// through.
    async fn fetch(self: Arc<Self>, js: Vec<FileJob>) {
        let slots = Arc::new(Semaphore::new(self.files));
        let workers = chunk_workers(self.d.pull_workers, js.len());
        let mut set = JoinSet::new();
        for j in js {
            let Ok(permit) = slots.clone().acquire_owned().await else {
                break;
            };
            let (begun, rediscover, mut s) = {
                let mut st = lock(&self.st);
                let begun = !st.started.insert(self.manifest.files[j.fi].path.clone());
                let rediscover = !begun && st.stale && !self.pull;
                st.stale = st.stale && !rediscover;
                (begun, rediscover, st.srcs.clone())
            };
            if begun {
                continue;
            }
            if rediscover {
                // A source may be gone, a root rescheduled to a new address
                // say: fetch the files left from those there now (#58).
                let fresh = self.discover().await;
                lock(&self.st).srcs = Some(fresh.clone());
                s = Some(fresh);
            }
            let pass = self.clone();
            set.spawn(async move {
                let _permit = permit;
                pass.fetch_one(j, s, workers).await;
            });
        }
        join_all_tasks(&mut set).await;
    }

    async fn fetch_one(&self, j: FileJob, s: Option<Arc<Sources>>, workers: usize) {
        let d = &self.d;
        let m = &self.w.model;
        let fm = &self.manifest.files[j.fi];
        let ctx = self.ctx.clone().with_priority(j.prio);
        let mut err: Option<Error> = None;
        let mut reused = false;
        let done = d.writing(&m.name, &m.revision, fm);
        if d.dedup && j.fneed.whole {
            // The scan reads every manifest: off the async threads.
            let twins = self
                .twins
                .get_or_try_init(|| {
                    let d = d.clone();
                    blocking(move || d.twins())
                })
                .await
                .cloned();
            let reuse = match twins {
                Ok(twins) => {
                    d.reuse_held(&ctx, m, &self.manifest, j.fi, &self.rs, twins)
                        .await
                }
                Err(e) => Err(e),
            };
            match reuse {
                Ok(r) => reused = r,
                Err(e) => err = Some(e),
            }
        }
        if !reused && err.is_none() {
            if self.pull {
                err = d
                    .pull_file(
                        &ctx,
                        m,
                        &self.manifest,
                        j.fi,
                        &j.fneed.segments,
                        &j.fneed.checks,
                        workers,
                    )
                    .await
                    .err();
            } else {
                let s = s.unwrap_or_default();
                let opts = transfer::Options {
                    need: Some(j.fneed.segments.clone()),
                    order: Some(s.order(fm)),
                    limit: Some(d.limit.clone()),
                    priority: j.prio,
                    checks: j.fneed.checks.clone(),
                    ..transfer::Options::default()
                };
                err = transfer::fetch_file(
                    &ctx,
                    &d.store,
                    &m.name,
                    &m.revision,
                    fm,
                    &self.rs,
                    &s.fetchers,
                    &opts,
                )
                .await
                .err()
                .map(Error::from);
            }
        }
        drop(done);
        let mut st = lock(&self.st);
        if let Some(err) = err {
            // Go on with the other files: one bad piece (a consumer checksum
            // that does not match, say) must not hold back every other
            // request for the model. Say so now, not once every file of a
            // release was tried.
            let err = err.wrap(format!("fetch {}", fm.path));
            logf!("model-loader: {}@{}: {}", m.name, m.revision, err);
            st.errs.push(err.clone());
            st.stale = true;
            let mut ms = progress(
                &self.w,
                &self.manifest,
                &self.need,
                &self.rs,
                STATE_DOWNLOADING,
            );
            ms.error = err.to_string();
            d.set_status(ms);
            st.last_progress = Instant::now();
            return;
        }
        // Progress is worked out over every needed segment: at most once a
        // second, not after each of hundreds of files.
        if st.last_progress.elapsed() >= Duration::from_secs(1) {
            d.set_status(progress(
                &self.w,
                &self.manifest,
                &self.need,
                &self.rs,
                STATE_DOWNLOADING,
            ));
            st.last_progress = Instant::now();
        }
    }
}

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
