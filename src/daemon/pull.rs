//! A root's pull-through: publishing manifests from the origin's file
//! list and fetching what peers ask for, once per segment.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use http::header::{AUTHORIZATION, RANGE};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::peer::{AVAILABILITY_TIMEOUT, Sources};
use super::{Daemon, Error, ErrorKind, blocking, io_err, join_all_tasks, lock};
use crate::catalog::Model;
use crate::server;
use crate::store::{DEFAULT_SEGMENT_SIZE, FileManifest, Manifest, RangeCheck, RevisionState};
use crate::transfer::{self, Ctx, WanFetcher};
use crate::want;

/// Caps how many segments a root fetches from origins at once for
/// pull-through, reusing kept-alive connections to avoid flooding cluster
/// DNS and conntrack.
pub(super) const DEFAULT_PULL_WORKERS: usize = 4;

/// Bounds one segment's fetch from the origin, from when it has a pull
/// slot. It runs on after the request that started it goes away, so other
/// requests waiting on the same segment still get it.
const PULL_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Bounds building a manifest from the origin's file list, which no asking
/// peer's going away ends.
const LAZY_MANIFEST_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// The sha256 of no bytes.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Bounds one consumer checksum's range, since a root fetches every
/// segment a check spans before it serves any of them. An expert half in
/// gr8 is a few MiB.
const MAX_CHECK_SPAN: i64 = 1 << 30;

/// How long a root reuses what LAN nodes reported holding for its pulls,
/// so a burst of peer requests does not ask every node again for each
/// segment.
const PULL_SOURCES_TTL: Duration = Duration::from_secs(10);

/// Maximum cached entries retained in `Daemon::pull_srcs`.
const MAX_CACHED_PULL_SRCS: usize = 256;

/// How much memory the runs of a root's pull-through that land ahead of
/// their file's in-order whole-file hash may hold in all (see
/// `transfer::Reorder`): four 64 MiB runs. It does not grow with
/// -pull-workers. A run that finds no room is not hashed as it streams;
/// the whole-file check reads it back from the store.
pub(super) const REORDER_BYTES: i64 = 4 * DEFAULT_SEGMENT_SIZE;

/// The result of one call, once it is in.
type Flight<T> = watch::Receiver<Option<Result<T, Error>>>;

/// Deduplicates in-flight calls by key: concurrent callers share one spawned
/// task so the initiating caller disconnecting does not abort work other
/// waiters depend on.
pub(super) struct Flights<T> {
    calls: Mutex<HashMap<String, Flight<T>>>,
}

impl<T> Default for Flights<T> {
    fn default() -> Self {
        Flights {
            calls: Mutex::default(),
        }
    }
}

/// Removes a flight's key from `Flights::calls` on drop, including on panic.
struct FlightCleanup<T> {
    flights: Arc<Flights<T>>,
    key: String,
    own: Flight<T>,
}

impl<T> Drop for FlightCleanup<T> {
    fn drop(&mut self) {
        let mut calls = lock(&self.flights.calls);
        if calls
            .get(&self.key)
            .is_some_and(|r| r.same_channel(&self.own))
        {
            calls.remove(&self.key);
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Flights<T> {
    /// Runs `make()` for `key` unless a call for `key` is already in flight,
    /// in which case waits for that call. Any caller (including the initiator)
    /// returns immediately if its `ctx` ends. A call that failed on its own
    /// deadline is retried by joiners whose `ctx` is still active.
    pub(super) async fn once<F, Fut>(
        self: &Arc<Self>,
        ctx: &Ctx,
        key: &str,
        make: F,
    ) -> Result<T, Error>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, Error>> + Send + 'static,
    {
        loop {
            if let Some(e) = ctx.err() {
                return Err(e.into());
            }
            let (mut rx, mine) = {
                let mut calls = lock(&self.calls);
                match calls.get(key) {
                    Some(rx) => (rx.clone(), false),
                    None => {
                        let (tx, rx) = watch::channel(None);
                        calls.insert(key.to_string(), rx.clone());
                        let (me, key, fut) = (self.clone(), key.to_string(), make());
                        let own = rx.clone();
                        tokio::spawn(async move {
                            let cleanup = FlightCleanup {
                                flights: me,
                                key,
                                own,
                            };
                            let v = fut.await;
                            drop(cleanup);
                            let _ = tx.send(Some(v));
                        });
                        (rx, true)
                    }
                }
            };
            tokio::select! {
                r = rx.wait_for(Option::is_some) => {
                    let v = match r {
                        Ok(v) => v.clone().expect("waited for a result"),
                        Err(_) => return Err(Error::other(format!("{key}: the call panicked"))),
                    };
                    if let Err(e) = &v
                        && !mine
                        && e.is_context()
                        && ctx.err().is_none()
                    {
                        continue;
                    }
                    return v;
                }
                e = ctx.done() => return Err(e.into()),
            }
        }
    }
}

/// What LAN nodes reported holding of a revision, for a root's pulls.
pub(super) struct CachedSources {
    srcs: Arc<Sources>,
    at: Instant,
}

/// Ends the caller's claims on segments of one file when dropped.
struct ClaimGuard<'a> {
    d: &'a Daemon,
    file: String,
    mine: Vec<bool>,
}

impl Drop for ClaimGuard<'_> {
    fn drop(&mut self) {
        self.d.release_segments(&self.file, &self.mine);
    }
}

impl Daemon {
    /// Returns the shared [`RevisionState`] for `m`, loading it on first access.
    /// Verifies the manifest still exists under `state_load_mu` so a concurrent
    /// `/blob` or `/segments` call cannot resurrect a retired revision in cache.
    pub(super) fn rev_state(&self, m: &Manifest) -> std::io::Result<Arc<RevisionState>> {
        let key = want::key(&m.model, &m.revision);
        if let Some(rs) = lock(&self.states).get(&key) {
            return Ok(rs.clone());
        }
        let _load = lock(&self.state_load_mu);
        if let Some(rs) = lock(&self.states).get(&key) {
            return Ok(rs.clone());
        }
        if !self.store.has_manifest(&m.model, &m.revision) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("manifest {}@{} not found", m.model, m.revision),
            ));
        }
        let rs = Arc::new(self.store.load_state(m)?);
        lock(&self.states).insert(key, rs.clone());
        Ok(rs)
    }

    /// Finds name@revision in the catalog.
    pub(super) fn catalog_model(&self, name: &str, revision: &str) -> Option<Model> {
        self.catalog()
            .models
            .iter()
            .find(|m| m.name == name && m.revision == revision)
            .cloned()
    }

    /// Publishes a manifest from the origin's file list (without segment hashes)
    /// when a catalog model has no local manifest yet.
    pub(super) async fn manifest(
        &self,
        ctx: &Ctx,
        name: &str,
        revision: &str,
    ) -> Result<Arc<Manifest>, Error> {
        let Some(m) = self.catalog_model(name, revision) else {
            return Err(Error::not_pullable());
        };
        if !self.is_wan_eligible() {
            return Err(Error::not_pullable());
        }
        if let Ok(mf) = self.load_manifest_async(name, revision).await {
            return Ok(Arc::new(mf));
        }
        let key = format!("manifest {}", want::key(name, revision));
        self.manifests
            .once(ctx, &key, || {
                let (d, m, ctx) = (self.arc(), m.clone(), ctx.clone());
                async move {
                    if let Ok(mf) = d.load_manifest_async(&m.name, &m.revision).await {
                        return Ok(Arc::new(mf));
                    }
                    let (bctx, _cancel) = ctx.without_cancel().with_timeout(LAZY_MANIFEST_TIMEOUT);
                    d.publish_lazy_manifest(&bctx, &m).await
                }
            })
            .await
    }

    async fn publish_lazy_manifest(&self, ctx: &Ctx, m: &Model) -> Result<Arc<Manifest>, Error> {
        if m.source.has_magnet() {
            if self.p2p.is_enabled() {
                let mf = self
                    .p2p
                    .resolve_manifest(&ctx.cancel, m, self.segment_size())
                    .await
                    .map_err(|e| {
                        if let Some(ce) = ctx.err() {
                            Error::from(ce).wrap(format!("resolve {}", m.name))
                        } else {
                            Error::other(format!("resolve {}: {e}", m.name))
                        }
                    })?;
                let mf = self.save_manifest_async(mf).await.map_err(|e| {
                    Error::other(format!(
                        "save manifest: {}",
                        crate::catalog::gofmt::os_error(&e)
                    ))
                })?;
                return Ok(Arc::new(mf));
            }
            if m.source.is_p2p_only() {
                return Err(Error::new(
                    ErrorKind::P2pDisabled,
                    crate::p2p::p2p_disabled_error(&m.name, &m.revision),
                ));
            }
            // Dual source (magnet + repo) with peer-to-peer disabled: fall through to Hub.
        }
        let src = self
            .sources
            .for_model(m)
            .map_err(|e| Error::other(e.to_string()))?;
        let resolved = src.resolve(&ctx.cancel, m).await.map_err(|e| {
            Error::from(transfer::Error::from_source(ctx, e)).wrap(format!("resolve {}", m.name))
        })?;
        if resolved.files.is_empty() {
            return Err(Error::other(format!(
                "source for {} resolved no files",
                m.name
            )));
        }
        let mut mf = Manifest {
            model: m.name.clone(),
            revision: m.revision.clone(),
            commit: resolved.commit,
            files: Vec::new(),
        };
        for rf in resolved.files {
            let mut fm = FileManifest {
                segment_size: self.segment_size_for(m, &rf.path),
                path: rf.path,
                size: rf.size,
                sha256: rf.sha256,
                pieces_root: String::new(),
                segment_sha256: Vec::new(),
            };
            if fm.size == 0 && fm.sha256.is_empty() {
                fm.sha256 = EMPTY_SHA256.to_string(); // nothing to fetch; its digest is known.
            }
            mf.files.push(fm);
        }
        mf.validate().map_err(Error::other)?;
        let mf = self.save_manifest_async(mf).await.map_err(|e| {
            Error::other(format!(
                "save manifest: {}",
                crate::catalog::gofmt::os_error(&e)
            ))
        })?;
        Ok(Arc::new(mf))
    }

    fn segment_size(&self) -> i64 {
        if self.segment_size_cfg > 0 {
            self.segment_size_cfg
        } else {
            DEFAULT_SEGMENT_SIZE
        }
    }

    /// The segment size this root gives the file at path of m in a manifest
    /// it makes: the catalog's rule for it, else the default.
    pub(super) fn segment_size_for(&self, m: &Model, path: &str) -> i64 {
        let size = m.segment_size_for(path);
        if size > 0 { size } else { self.segment_size() }
    }

    /// Go's `Pull` (server.Puller): it fetches the segments of path that
    /// [start, end) touches from the origin, unless they are held already,
    /// and verifies checks against the held bytes. A check that fails on a
    /// segment fetched from the origin drops it and fetches it once more,
    /// in case it was damaged on the way; failing again, it is an error.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn pull(
        &self,
        ctx: &Ctx,
        name: &str,
        revision: &str,
        path: &str,
        start: i64,
        end: i64,
        checks: &[RangeCheck],
    ) -> Result<(), Error> {
        let Some(m) = self.catalog_model(name, revision) else {
            return Err(Error::not_pullable());
        };
        if !self.is_wan_eligible() {
            return Err(Error::not_pullable());
        }
        let mf = self.manifest(ctx, name, revision).await?;
        let Some(fi) = mf.files.iter().position(|f| f.path == path) else {
            return Err(Error::not_pullable());
        };
        let fm = &mf.files[fi];
        if start < 0 || end > fm.size || start >= end {
            return Err(Error::other(format!(
                "pull {path}: range {start}-{end} outside the file's {} bytes",
                fm.size
            )));
        }
        let mut segs = vec![false; fm.num_segments()];
        let mark = |segs: &mut [bool], start: i64, end: i64| {
            for s in &mut segs[fm.segment_index(start)..=fm.segment_index(end - 1)] {
                *s = true;
            }
        };
        mark(&mut segs, start, end);
        // A check that spans past the range still covers it: fetch every
        // segment it spans, so it can be checked here before anything is
        // served.
        let mut used = Vec::new();
        for c in checks {
            if !c.overlaps(start, end) {
                continue;
            }
            if c.length > MAX_CHECK_SPAN || c.offset + c.length > fm.size {
                return Err(Error::other(format!(
                    "pull {path}: check offset {} length {} is outside the file or longer than {} bytes",
                    c.offset, c.length, MAX_CHECK_SPAN
                )));
            }
            mark(&mut segs, c.offset, c.offset + c.length);
            used.push(*c);
        }
        let rs = self.rev_state_async(&mf).await.map_err(|e| io_err(&e))?;
        // Every segment the pull needs, the range and what its checks span,
        // is in use until it is over, so making room for it cannot evict one
        // of them.
        let _in_use = self.use_segments(name, revision, fm, &segs);
        let _room = self
            .make_room(
                ctx,
                super::disk::segment_needs(&mf, &rs, fi, &segs, self.block_size()),
            )
            .await?;
        self.pull_file(ctx, &m, &mf, fi, &segs, &used, self.pull_workers, None)
            .await
    }

    /// Fetches the segments of file fi of mf that segs marks and this node
    /// does not hold, from a LAN node that holds them if there is one, else
    /// from the origin. Then it applies checks and completes the file if it
    /// is whole. A check or whole-file check that fails drops what it
    /// covers; that is fetched once more before pull_file gives up. It
    /// fetches at most `workers` chunks of the file at once.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn pull_file(
        &self,
        ctx: &Ctx,
        m: &Model,
        mf: &Arc<Manifest>,
        fi: usize,
        segs: &[bool],
        checks: &[RangeCheck],
        workers: usize,
        on_progress: Option<transfer::ProgressFn>,
    ) -> Result<(), Error> {
        let rs = self.rev_state_async(mf).await.map_err(|e| io_err(&e))?;
        let mut srcs = self.pull_sources(ctx, m, mf).await;
        let mut attempt = 0;
        loop {
            self.pull_segments(
                ctx,
                m,
                mf,
                fi,
                &rs,
                segs,
                &srcs,
                workers,
                on_progress.clone(),
            )
            .await?;
            let (st, mf2, rs2, checks2) =
                (self.store.clone(), mf.clone(), rs.clone(), checks.to_vec());
            let (name, rev) = (m.name.clone(), m.revision.clone());
            let res = blocking(move || -> Result<Result<(), Error>, Error> {
                let fm = &mf2.files[fi];
                let f = st.ensure_file(&name, &rev, fm).map_err(|e| io_err(&e))?;
                let mut err = transfer::apply_checks(&f, fm, &rs2, &checks2)
                    .err()
                    .map(Error::from);
                let serr = if fm.small() && err.is_none() {
                    st.save_state_soon(&rs2) // see transfer::Options::save_soon
                } else {
                    st.save_state(&rs2)
                };
                if err.is_none() {
                    err = serr.err().map(|e| io_err(&e));
                }
                if err.is_none() {
                    err = transfer::finish_file(&st, &f, fm, &rs2)
                        .err()
                        .map(Error::from);
                }
                Ok(err.map_or(Ok(()), Err))
            })
            .await??;
            if res.is_ok() || attempt == 1 {
                return res;
            }
            attempt += 1;
            // What failed may have come from a LAN node or a Hub copy that
            // disagreed with the pinned Merkle root: re-fetch from peer-to-peer
            // alone when the file carries a Merkle root and peer-to-peer is on,
            // otherwise from the origin sources.
            let fm = &mf.files[fi];
            if !fm.pieces_root.is_empty() && m.source.has_magnet() && self.p2p.is_enabled() {
                srcs = Arc::new(self.p2p_only_sources(m, mf, &rs));
            } else {
                srcs = Arc::new(self.origin_sources(&at_commit(m, mf)));
            }
        }
    }

    /// Returns `m`'s sources for pull-through (LAN holders with `X-No-Pull`,
    /// then origin), deduplicating cache misses via `Flights::once` and never
    /// caching cancelled or timed-out discovery results.
    pub(super) async fn pull_sources(
        &self,
        ctx: &Ctx,
        m: &Model,
        mf: &Arc<Manifest>,
    ) -> Arc<Sources> {
        let key = want::key(&m.name, &m.revision);
        if let Some(c) = lock(&self.pull_srcs).get(&key)
            && c.at.elapsed() < PULL_SOURCES_TTL
        {
            return c.srcs.clone();
        }
        if ctx.err().is_some() {
            return Arc::new(Sources::default());
        }
        let v = self
            .pull_srcs_calls
            .once(ctx, &key, || {
                let (d, m, mf, key, ctx) =
                    (self.arc(), m.clone(), mf.clone(), key.clone(), ctx.clone());
                async move {
                    let (qctx, _cancel) = ctx.without_cancel().with_timeout(AVAILABILITY_TIMEOUT);
                    let peers_res = d.discoverer().peers(&qctx.cancel).await;
                    let peers = peers_res.as_ref().cloned().unwrap_or_default();
                    let mut srcs = d.build_sources(&qctx, &m, &mf, peers).await;
                    srcs.holders_only = true;
                    let srcs = Arc::new(srcs);
                    if qctx.err().is_none() && peers_res.is_ok() {
                        let mut cache = lock(&d.pull_srcs);
                        cache.retain(|_, c| c.at.elapsed() < PULL_SOURCES_TTL);
                        if cache.len() >= MAX_CACHED_PULL_SRCS
                            && let Some(oldest) = cache
                                .iter()
                                .min_by_key(|(_, c)| c.at)
                                .map(|(k, _)| k.clone())
                        {
                            cache.remove(&oldest);
                        }
                        cache.insert(
                            key,
                            CachedSources {
                                srcs: srcs.clone(),
                                at: Instant::now(),
                            },
                        );
                    }
                    Ok(srcs)
                }
            })
            .await;
        v.unwrap_or_else(|_| Arc::new(Sources::default()))
    }

    /// m's WAN sources (peer-to-peer when configured and enabled, then Hub/HTTP).
    pub(super) fn origin_sources(&self, m: &Model) -> Sources {
        let mut s = Sources {
            holders_only: true,
            ..Sources::default()
        };
        if self.p2p.is_enabled()
            && m.source.has_magnet()
            && let Ok(Some(p2p_fetcher)) = self.p2p.fetcher(m, None, None)
        {
            s.fetchers.push(p2p_fetcher);
        }
        if let Ok(src) = self.sources.for_model(m) {
            s.fetchers.push(Arc::new(WanFetcher {
                source: src,
                model: m.clone(),
                rate: self.origin_rate.clone(),
            }));
        }
        s
    }

    /// m's peer-to-peer source alone, used when a Hub copy disagrees with the
    /// pinned Merkle root and must be re-fetched from peer-to-peer.
    fn p2p_only_sources(&self, m: &Model, mf: &Arc<Manifest>, rs: &Arc<RevisionState>) -> Sources {
        let mut s = Sources {
            holders_only: true,
            ..Sources::default()
        };
        if self.p2p.is_enabled()
            && m.source.has_magnet()
            && let Ok(Some(p2p_fetcher)) = self.p2p.fetcher(m, Some(mf.clone()), Some(rs.clone()))
        {
            s.fetchers.push(p2p_fetcher);
        }
        s
    }

    /// Fetches the segments segs marks that rs does not hold: one fetch per
    /// segment however many callers want it, at most `workers` of this
    /// call's chunks in flight, and at most `pull_workers` across the node.
    /// Each segment a call fetches is claimed first (see claim_segments);
    /// segments another call is fetching are waited for, not fetched again.
    #[allow(clippy::too_many_arguments)]
    async fn pull_segments(
        &self,
        ctx: &Ctx,
        m: &Model,
        mf: &Arc<Manifest>,
        fi: usize,
        rs: &Arc<RevisionState>,
        segs: &[bool],
        srcs: &Arc<Sources>,
        workers: usize,
        on_progress: Option<transfer::ProgressFn>,
    ) -> Result<(), Error> {
        let fm = &mf.files[fi];
        let file = claim_key(m, fm);
        // Each round fetches what this call claimed and waits for the rest.
        // What another call failed to fetch is claimed by this one next
        // round; a fetch of this call's own that fails ends it.
        loop {
            let (mine, theirs) = self.claim_segments(&file, fm, rs, segs);
            if mine.is_none() && theirs.is_empty() {
                return Ok(());
            }
            if let Some(mine) = mine {
                let guard = ClaimGuard {
                    d: self,
                    file: file.clone(),
                    mine,
                };
                let res = self
                    .fetch_claimed(
                        ctx,
                        m,
                        mf,
                        fi,
                        rs,
                        &guard.mine,
                        srcs,
                        workers,
                        on_progress.clone(),
                    )
                    .await;
                drop(guard);
                res?;
            }
            for ch in theirs {
                tokio::select! {
                    _ = ch.cancelled() => {}
                    e = ctx.done() => return Err(e.into()),
                }
            }
        }
    }

    /// Claims for the caller the segments segs marks that rs does not hold
    /// and no other call is fetching (mine, one bool per segment, `None` if
    /// none), and returns the tokens of those another call is fetching
    /// (theirs), cancelled when that fetch is over.
    pub(super) fn claim_segments(
        &self,
        file: &str,
        fm: &FileManifest,
        rs: &RevisionState,
        segs: &[bool],
    ) -> (Option<Vec<bool>>, Vec<CancellationToken>) {
        // Lock `self.claims` before snapshotting `segments_done` so a concurrent
        // pull cannot mark a segment held and release its claim between the two.
        let mut all = lock(&self.claims);
        let held = rs.view(fm, |fs| fs.segments_done.clone());
        let mut mine: Option<Vec<bool>> = None;
        let mut theirs = Vec::new();
        for (i, &w) in segs.iter().enumerate() {
            if !w || held.get(i).copied().unwrap_or(false) {
                continue;
            }
            let claims = all.entry(file.to_string()).or_default();
            if let Some(c) = claims.get(&i) {
                theirs.push(c.clone());
                continue;
            }
            claims.insert(i, CancellationToken::new());
            mine.get_or_insert_with(|| vec![false; segs.len()])[i] = true;
        }
        if all.get(file).is_some_and(HashMap::is_empty) {
            all.remove(file);
        }
        (mine, theirs)
    }

    /// Ends the caller's claims on mine.
    pub(super) fn release_segments(&self, file: &str, mine: &[bool]) {
        let mut all = lock(&self.claims);
        if let Some(claims) = all.get_mut(file) {
            for (i, &m) in mine.iter().enumerate() {
                if m && let Some(c) = claims.remove(&i) {
                    c.cancel();
                }
            }
            if claims.is_empty() {
                all.remove(file);
            }
        }
    }

    /// Fetches the segments mine marks, a chunk at a time, at most
    /// `workers` chunks at once.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_claimed(
        &self,
        ctx: &Ctx,
        m: &Model,
        mf: &Arc<Manifest>,
        fi: usize,
        rs: &Arc<RevisionState>,
        mine: &[bool],
        srcs: &Arc<Sources>,
        workers: usize,
        on_progress: Option<transfer::ProgressFn>,
    ) -> Result<(), Error> {
        let fm = &mf.files[fi];
        let mut queue = Vec::new();
        for c in 0..fm.num_chunks() {
            let (first, end) = fm.chunk_bounds(c);
            if (first..end).any(|i| mine[i]) {
                let mut need = vec![false; fm.num_segments()];
                need[first..end].copy_from_slice(&mine[first..end]);
                queue.push(need);
            }
        }
        // Each worker takes the next chunk while the caller still waits.
        let queue = Arc::new(Mutex::new(queue.into_iter()));
        let errs = Arc::new(Mutex::new(Vec::new()));
        let mut set = JoinSet::new();
        for _ in 0..workers {
            let (d, ctx, m, mf, rs, srcs, on_progress) = (
                self.arc(),
                ctx.clone(),
                m.clone(),
                mf.clone(),
                rs.clone(),
                srcs.clone(),
                on_progress.clone(),
            );
            let (queue, errs) = (queue.clone(), errs.clone());
            set.spawn(async move {
                loop {
                    if ctx.err().is_some() {
                        return;
                    }
                    let Some(need) = lock(&queue).next() else {
                        return;
                    };
                    if let Err(e) = d
                        .pull_fetch(&ctx, &m, &mf, fi, &rs, need, &srcs, on_progress.clone())
                        .await
                    {
                        lock(&errs).push(e);
                    }
                }
            });
        }
        join_all_tasks(&mut set).await;
        if let Some(e) = ctx.err() {
            return Err(e.into());
        }
        let errs = std::mem::take(&mut *lock(&errs));
        Error::join(errs).map_or(Ok(()), Err)
    }

    /// Fetches the segments need marks, at the caller's priority.
    #[allow(clippy::too_many_arguments)]
    async fn pull_fetch(
        &self,
        ctx: &Ctx,
        m: &Model,
        mf: &Manifest,
        fi: usize,
        rs: &Arc<RevisionState>,
        need: Vec<bool>,
        srcs: &Arc<Sources>,
        on_progress: Option<transfer::ProgressFn>,
    ) -> Result<(), Error> {
        // Each transfer waits for a slot, at the caller's priority (the
        // first caller's, for a chunk many want), as long as the caller does
        // (wait); once a transfer has started it finishes even if the caller
        // goes away, as others may be waiting on it (see PULL_TIMEOUT). It
        // holds the slot while it reads from the source and writes to the
        // store, and syncs within pull_flush, so a slow store sync does not
        // hold the source connection idle (#49).
        let fm = &mf.files[fi];
        let pctx = ctx.without_cancel().with_no_pull();
        let _writing = self.writing_async(&m.name, &m.revision, fm).await;
        let opts = transfer::Options {
            start: crate::xxh64::sum64(self.node_id.as_bytes()) as usize,
            need: Some(need),
            order: Some(srcs.order(fm)),
            save_soon: true,
            limit: Some(self.pull_limit.clone()),
            flush: Some(self.pull_flush.clone()),
            reorder: Some(self.pull_reorder.clone()),
            priority: ctx.priority(),
            wait: Some(ctx.clone()),
            timeout: PULL_TIMEOUT,
            stats: Some(self.pull_stats.clone()),
            on_progress,
            ..transfer::Options::default()
        };
        transfer::fetch_file(
            &pctx,
            &self.store,
            &m.name,
            &m.revision,
            fm,
            rs,
            &srcs.fetchers,
            &opts,
        )
        .await
        .map_err(Error::from)
    }
}

/// m with its revision replaced by the commit mf resolved it to, if any,
/// so what is fetched from the origin is of that commit even after a
/// branch moves.
pub(super) fn at_commit(m: &Model, mf: &Manifest) -> Model {
    let mut m = m.clone();
    if !mf.commit.is_empty() {
        m.revision = mf.commit.clone();
    }
    m
}

/// How many chunks of one file a root fetches at once while it fetches
/// `files` files at a time, within its `slots` pull slots. A model of as
/// many files as slots keeps every slot busy with one chunk of each file;
/// a model of fewer files shares the slots out among them.
pub(super) fn chunk_workers(slots: usize, files: usize) -> usize {
    1.max(slots / 1.max(files.min(slots)))
}

/// Keys the claims on the segments of m's file fm.
pub(super) fn claim_key(m: &Model, fm: &FileManifest) -> String {
    format!("{}\x00{}", want::key(&m.name, &m.revision), fm.path)
}

/// Whether mf has a file with no segment hashes: a manifest a root
/// published for pull-through.
pub(super) fn lazy(mf: &Manifest) -> bool {
    mf.files.iter().any(|fm| !fm.hashed())
}

impl server::Puller for Daemon {
    fn manifest<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<Manifest, server::Error>> {
        Box::pin(async move {
            let ctx = Ctx::new(cancel.clone()).with_priority(server::priority());
            Daemon::manifest(self, &ctx, model, revision)
                .await
                .map(|mf| (*mf).clone())
                .map_err(|e| e.to_server())
        })
    }

    fn pull<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
        path: &'a str,
        start: i64,
        end: i64,
        checks: &'a [RangeCheck],
    ) -> BoxFuture<'a, Result<(), server::Error>> {
        Box::pin(async move {
            // The pull runs in a task of its own, as Go's handler runs on
            // after its client goes away until the pull returns; the client
            // going away (this future dropped) cancels it.
            let cancel = cancel.child_token();
            let _stop = cancel.clone().drop_guard();
            let ctx = Ctx::new(cancel).with_priority(server::priority());
            let d = self.arc();
            let (model, revision, path, checks) = (
                model.to_string(),
                revision.to_string(),
                path.to_string(),
                checks.to_vec(),
            );
            let task = tokio::spawn(async move {
                d.pull(&ctx, &model, &revision, &path, start, end, &checks)
                    .await
            });
            match task.await {
                Ok(r) => r.map_err(|e| e.to_server()),
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => Err(server::Error::other(e.to_string())),
            }
        })
    }

    fn passthrough<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        repo: &'a str,
        rev: &'a str,
        path: &'a str,
        req: &'a server::Request,
    ) -> BoxFuture<'a, Result<server::RelayResponse, server::Error>> {
        Box::pin(async move {
            let resp = self
                .sources
                .hf_passthrough(
                    cancel,
                    &req.method,
                    repo,
                    rev,
                    path,
                    req.headers.get(AUTHORIZATION).cloned(),
                    req.headers.get(RANGE).cloned(),
                )
                .await
                .map_err(|e| Error::other(e.to_string()).to_server())?;
            let status = resp.status();
            let headers = resp.headers().clone();
            let body = resp
                .bytes_stream()
                .map(|c| c.map_err(std::io::Error::other))
                .boxed();
            Ok(server::RelayResponse {
                status,
                headers,
                body,
            })
        })
    }
}
