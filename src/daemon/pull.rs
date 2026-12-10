//! A root's pull-through: publishing manifests from the origin's file
//! list and fetching what peers ask for, once per segment. Port of
//! `pull.go`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::peer::Sources;
use super::{Daemon, Error, blocking, io_err, join_all_tasks, lock};
use crate::catalog::Model;
use crate::server;
use crate::store::{DEFAULT_SEGMENT_SIZE, FileManifest, Manifest, RangeCheck, RevisionState};
use crate::transfer::{self, Ctx, WanFetcher};
use crate::want;

/// Caps how many segments a root fetches from origins at once for
/// pull-through. Every pull reuses the source's kept-alive connections;
/// one connection per range flooded cluster DNS and conntrack in gr8
/// (kindlingai/gr8#147).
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

/// How much memory the runs of a root's pull-through that land ahead of
/// their file's in-order whole-file hash may hold in all (see
/// `transfer::Reorder`): four 64 MiB runs. It does not grow with
/// -pull-workers. A run that finds no room is not hashed as it streams;
/// the whole-file check reads it back from the store.
pub(super) const REORDER_BYTES: i64 = 4 * DEFAULT_SEGMENT_SIZE;

/// The result of one call, once it is in.
type Flight<T> = watch::Receiver<Option<Result<T, Error>>>;

/// In-flight calls later callers wait on (Go's `once`): two peers asking
/// a root for the same range at once cause one fetch from the origin. A
/// call runs in a task of its own, so its first caller going away does not
/// end it.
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

impl<T: Clone + Send + Sync + 'static> Flights<T> {
    /// Runs the future `make` returns for key unless a call for key is in
    /// flight, in which case it waits for that call and returns its result.
    /// A call that failed on its own clock (a deadline) is not taken as the
    /// answer for another caller still waiting: that caller runs it again.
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
                            let v = fut.await;
                            let mut calls = lock(&me.calls);
                            if calls.get(&key).is_some_and(|r| r.same_channel(&own)) {
                                calls.remove(&key);
                            }
                            drop(calls);
                            let _ = tx.send(Some(v));
                        });
                        (rx, true)
                    }
                }
            };
            // The caller that made the call waits for it whatever its own
            // ctx says, as Go's runs it inline; the others give up with
            // their ctx.
            let give_up = async {
                if mine {
                    std::future::pending().await
                } else {
                    ctx.done().await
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
                e = give_up => return Err(e.into()),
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
    /// The one RevisionState this node keeps for m's revision, loading it
    /// from the store the first time. Everything that fetches into a
    /// revision shares it, so concurrent fetches never save over each other.
    pub(super) fn rev_state(&self, m: &Manifest) -> std::io::Result<Arc<RevisionState>> {
        let key = want::key(&m.model, &m.revision);
        if let Some(rs) = lock(&self.states).get(&key) {
            return Ok(rs.clone());
        }
        // Loaded outside states, so a slow load does not hold up begin_use;
        // under state_load_mu, so a retire cannot remove the files between
        // the load and the insert.
        let _load = lock(&self.state_load_mu);
        if let Some(rs) = lock(&self.states).get(&key) {
            return Ok(rs.clone());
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

    /// Go's `Manifest` (server.Puller). A root that has no manifest for a
    /// catalog model publishes one from the origin's file list, with no
    /// segment hashes, so that peers can fetch parts of it through this
    /// root. A model it wants whole is published the same way, before it is
    /// downloaded.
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
        if let Ok(mf) = self.store.load_manifest(name, revision) {
            return Ok(Arc::new(mf));
        }
        let key = format!("manifest {}", want::key(name, revision));
        self.manifests
            .once(ctx, &key, || {
                let (d, m, ctx) = (self.arc(), m.clone(), ctx.clone());
                async move {
                    if let Ok(mf) = d.store.load_manifest(&m.name, &m.revision) {
                        return Ok(Arc::new(mf));
                    }
                    // The asking peer gives up at its manifest timeout, and a
                    // slow origin may take longer. Bound to the asker, the
                    // build would start over at each asking and never finish,
                    // so it runs on its own clock and is saved for the next.
                    let (bctx, _cancel) = ctx.without_cancel().with_timeout(LAZY_MANIFEST_TIMEOUT);
                    d.publish_lazy_manifest(&bctx, &m).await
                }
            })
            .await
    }

    async fn publish_lazy_manifest(&self, ctx: &Ctx, m: &Model) -> Result<Arc<Manifest>, Error> {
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
                segment_sha256: Vec::new(),
            };
            if fm.size == 0 && fm.sha256.is_empty() {
                fm.sha256 = EMPTY_SHA256.to_string(); // nothing to fetch; its digest is known.
            }
            mf.files.push(fm);
        }
        mf.validate().map_err(Error::other)?;
        self.store.save_manifest(&mf).map_err(|e| {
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
        let rs = self.rev_state(&mf).map_err(|e| io_err(&e))?;
        // Every segment the pull needs, the range and what its checks span,
        // is in use until it is over, so making room for it cannot evict one
        // of them.
        let _in_use = self.use_segments(name, revision, fm, &segs);
        let _room = self
            .make_room(
                ctx,
                super::segment_needs(&mf, &rs, fi, &segs, self.block_size()),
            )
            .await?;
        self.pull_file(ctx, &m, &mf, fi, &segs, &used, self.pull_workers)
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
    ) -> Result<(), Error> {
        let rs = self.rev_state(mf).map_err(|e| io_err(&e))?;
        let mut srcs = self.pull_sources(ctx, m, mf).await;
        let mut attempt = 0;
        loop {
            self.pull_segments(ctx, m, mf, fi, &rs, segs, &srcs, workers)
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
            // What failed may have come from a LAN node with a bad copy:
            // get it from the origin this time.
            srcs = Arc::new(self.origin_sources(&at_commit(m, mf)));
        }
    }

    /// m's sources for pull-through: LAN nodes, asked with X-No-Pull so they
    /// serve only what they hold, then the origin.
    async fn pull_sources(&self, ctx: &Ctx, m: &Model, mf: &Manifest) -> Arc<Sources> {
        let key = want::key(&m.name, &m.revision);
        if let Some(c) = lock(&self.pull_srcs).get(&key)
            && c.at.elapsed() < PULL_SOURCES_TTL
        {
            return c.srcs.clone();
        }
        let peers = self
            .discoverer()
            .peers(&ctx.cancel)
            .await
            .unwrap_or_default();
        let mut srcs = self.build_sources(ctx, m, mf, peers).await;
        srcs.holders_only = true;
        let srcs = Arc::new(srcs);
        lock(&self.pull_srcs).insert(
            key,
            CachedSources {
                srcs: srcs.clone(),
                at: Instant::now(),
            },
        );
        srcs
    }

    /// m's origin as its only source.
    pub(super) fn origin_sources(&self, m: &Model) -> Sources {
        let mut s = Sources {
            holders_only: true,
            ..Sources::default()
        };
        if let Ok(src) = self.sources.for_model(m) {
            s.fetchers.push(Arc::new(WanFetcher {
                source: src,
                model: m.clone(),
                rate: self.origin_rate.clone(),
            }));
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
                    .fetch_claimed(ctx, m, mf, fi, rs, &guard.mine, srcs, workers)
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
        let held = rs.view(fm, |fs| fs.segments_done.clone());
        let mut all = lock(&self.claims);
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
            let (d, ctx, m, mf, rs, srcs) = (
                self.arc(),
                ctx.clone(),
                m.clone(),
                mf.clone(),
                rs.clone(),
                srcs.clone(),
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
                    if let Err(e) = d.pull_fetch(&ctx, &m, &mf, fi, &rs, need, &srcs).await {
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
        let _writing = self.writing(&m.name, &m.revision, fm);
        let opts = transfer::Options {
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
}
