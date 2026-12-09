//! Fetching a file's segments from sources into the store. Port of
//! `fetch.go`.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;

use super::limit::{Limiter, Slot};
use super::peerclient::PeerClient;
use super::rate::{Rate, limit_reader};
use super::stats::{SegmentHasher, Stats, add_since};
use super::whole::{Expecting, Reorder, WholeHash, WholeRun, take_whole, whole_for};
use super::{Ctx, Error, ErrorKind, blocking};
use crate::catalog::Model;
use crate::catalog::gofmt::{os_error, path_error};
use crate::source::{Body, BoxFuture, Source};
use crate::store::{
    ERR_CHECK_FAILED, FileManifest, FileState, RangeCheck, RevisionState, SHA256_SIZE, Store,
    TRUST_MANIFEST, TRUST_ORIGIN, TRUST_REQUESTER, check_range, uncache, verify_whole_file_from,
};
use crate::xxh64;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a source vouches for about the segments it reads: for each, in
/// order, the sha256 it holds for it and how it verified it (a store trust
/// constant); "" for one it does not vouch for. `origin` means this node
/// reads them from the model's origin itself, over TLS: they are
/// TRUST_ORIGIN with no sha256 to match. Go's `Claimer`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Claims {
    /// One sha256 per segment, in hex.
    pub sums: Vec<String>,
    /// One trust per segment.
    pub trusts: Vec<String>,
    /// Read from the model's origin by this node.
    pub origin: bool,
}

/// An opened byte range: its bytes and what the source claims for them.
pub struct Fetched {
    /// The bytes; dropping it closes it.
    pub body: Body,
    /// The source's claims (none by default).
    pub claims: Claims,
}

impl Fetched {
    /// `body` with no claims.
    pub fn new(body: Body) -> Fetched {
        Fetched {
            body,
            claims: Claims::default(),
        }
    }

    /// The same range, its reads held to `rate`'s pace; the claims are
    /// kept.
    pub fn limited(self, rate: Option<&Arc<Rate>>, ctx: &Ctx) -> Fetched {
        Fetched {
            body: limit_reader(rate, &ctx.cancel, self.body),
            claims: self.claims,
        }
    }
}

impl std::fmt::Debug for Fetched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fetched")
            .field("claims", &self.claims)
            .finish_non_exhaustive()
    }
}

/// Opens a byte range of one file; `length <= 0` means to EOF.
/// Implementations return [`ErrorKind::RangeUnavailable`] when they don't
/// have the requested range yet, so [`fetch_file`] can fall back to the
/// next source instead of failing outright.
pub trait Fetcher: Send + Sync {
    /// Opens `[offset, offset+length)` of `path`.
    fn open<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>>;

    /// Opens the range, passing a consumer's checksums for ranges inside
    /// it on to the source, so it checks them before it answers (Go's
    /// `CheckedFetcher`). A fetcher that takes no checks ignores them.
    fn open_checked<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
        checks: &'a [RangeCheck],
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        let _ = checks;
        self.open(ctx, path, offset, length)
    }
}

/// Adapts a WAN [`Source`], bound to one catalog model, to [`Fetcher`].
/// What it returns claims TRUST_ORIGIN.
#[derive(Clone)]
pub struct WanFetcher {
    /// The origin.
    pub source: Arc<dyn Source>,
    /// The model, at the commit to read.
    pub model: Model,
    /// If set, caps the bytes per second read from the origin, across every
    /// transfer that shares it.
    pub rate: Option<Arc<Rate>>,
}

impl Fetcher for WanFetcher {
    fn open<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        Box::pin(async move {
            let body = self
                .source
                .open(&ctx.cancel, &self.model, path, offset, length)
                .await
                .map_err(|e| Error::from_source(ctx, e))?;
            Ok(Fetched {
                body: limit_reader(self.rate.as_ref(), &ctx.cancel, body),
                claims: Claims {
                    origin: true,
                    ..Claims::default()
                },
            })
        })
    }
}

/// Adapts a [`PeerClient`] bound to one peer address and model/revision to
/// [`Fetcher`].
#[derive(Clone, Debug)]
pub struct PeerFetcher {
    /// The client.
    pub client: PeerClient,
    /// The peer, `host:port`.
    pub addr: String,
    /// The model.
    pub model: String,
    /// The revision.
    pub revision: String,
    /// If set, caps the bytes per second read from peers, across every
    /// transfer that shares it.
    pub rate: Option<Arc<Rate>>,
}

impl Fetcher for PeerFetcher {
    fn open<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        self.open_checked(ctx, path, offset, length, &[])
    }

    /// Asks the peer for the range, passing checks for it to verify first
    /// (a root fetching the range from its origin does).
    fn open_checked<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
        checks: &'a [RangeCheck],
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        Box::pin(async move {
            let f = self
                .client
                .open_blob(
                    ctx,
                    &self.addr,
                    &self.model,
                    &self.revision,
                    path,
                    offset,
                    length,
                    checks,
                )
                .await?;
            Ok(f.limited(self.rate.as_ref(), ctx))
        })
    }
}

/// Returns the indices into the fetchers to try for segment i, in order.
pub type OrderFn = Arc<dyn Fn(usize) -> Vec<usize> + Send + Sync>;

/// Tunes [`fetch_file`]. The default fetches every segment, trying every
/// fetcher in order, one segment at a time.
#[derive(Clone, Default)]
pub struct Options {
    /// Marks the segments to fetch. `None` means every segment.
    pub need: Option<Vec<bool>>,
    /// If set, returns the indices into the fetchers to try for segment i,
    /// in order. A fetcher it leaves out is not tried for that segment.
    pub order: Option<OrderFn>,
    /// If set, is shared with every other transfer on the node: each
    /// segment transfer holds one of its slots while it runs, asked for at
    /// `priority`. Its size is also how many segments of this file are
    /// fetched at once, so different segments can come from different
    /// sources in parallel.
    pub limit: Option<Arc<Limiter>>,
    /// The priority slots are asked for at.
    pub priority: i64,
    /// A consumer's checksums for ranges of the file. Each is checked once
    /// every segment it covers is held, unless all of them were verified
    /// against the manifest; one that fails drops the segments it covers.
    /// A source that takes checks is given those inside the segment it is
    /// asked for.
    pub checks: Vec<RangeCheck>,
    /// Saves the state at most once a second (`Store::save_state_soon`) as
    /// segments land; a file of small segments always does. At the end a
    /// file of small segments is saved soon too, unless a check dropped a
    /// segment; any other file is saved then. A root's pull-through sets
    /// it (#49). A local fetch does not: its consumer reads the state file
    /// once it is ready.
    pub save_soon: bool,
    /// If set, bounds waiting for a `limit` slot instead of the fetch's
    /// context: a root's pull-through waits for a slot only as long as the
    /// request for it does, but finishes a transfer once it has started.
    pub wait: Option<Ctx>,
    /// If not zero, bounds each transfer from when it has its `limit` slot
    /// until its bytes are in, not counting the wait for the slot.
    pub timeout: Duration,
    /// If set, bounds how many transfers sync what they wrote at once,
    /// across every transfer that shares it. A transfer gives its `limit`
    /// slot back once its bytes are written, and syncs them while another
    /// uses the slot; it takes a `flush` slot first, so a store slower than
    /// the sources holds the sources back.
    pub flush: Option<Arc<Limiter>>,
    /// If set, holds runs that land ahead of their file's in-order
    /// whole-file hash until it reaches them, so the whole-file check need
    /// not read them back from the store (see [`finish_file`]). Without
    /// it, only runs that land in order are hashed as they stream.
    pub reorder: Option<Arc<Reorder>>,
    /// If set, adds up where each segment transfer spends its time.
    pub stats: Option<Arc<Stats>>,
}

/// Bounds how many segments one transfer asks a source for at once (see
/// [`fetch_file`]), so a source's claims for them fit in a header.
const MAX_RUN_SEGMENTS: usize = 256;

/// A run of several segments of a file with no segment hashes, from a
/// source that vouched for none of them. A source too old to vouch for
/// several segments at once does so for one; the run is fetched again
/// segment by segment.
const ERR_UNCLAIMED: &str = "no segment hash in the manifest, and the source claims none";

/// Downloads the not-yet-done segments of fm that `opts.need` marks into
/// the store. Consecutive segments of one chunk (see
/// [`crate::store::chunk_size`]) with the same sources are fetched as one
/// range, at most 256; a run that fails is fetched again segment by
/// segment. For each segment (or run) it tries the fetchers `opts.order`
/// names, falling back to the next one when a fetcher doesn't have it yet
/// or fails. Each segment is verified as soon as it lands: against the
/// manifest when fm has segment hashes, else against the sha256 its source
/// claims for it (see [`Claims`]). Each run is also hashed in file order as
/// it lands, as far as it can be (see `Options::reorder`). Once every
/// segment of the file is done, needed or not, the whole file is verified
/// once more and marked complete; until then the file is partial, a sparse
/// file with every held segment at its own offset. rs is updated and
/// persisted to st as progress is made, so a restart resumes from the last
/// saved segment rather than from scratch. rs may be shared with other
/// fetches into the same revision.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_file(
    ctx: &Ctx,
    st: &Store,
    model: &str,
    revision: &str,
    fm: &FileManifest,
    rs: &Arc<RevisionState>,
    fetchers: &[Arc<dyn Fetcher>],
    opts: &Options,
) -> Result<(), Error> {
    let file_state = rs.file_state(fm);
    if file_state.complete {
        return Ok(());
    }
    let n = fm.num_segments();
    let mut done = vec![false; n];
    // State from other segments: keep what lines up.
    for (d, s) in done.iter_mut().zip(&file_state.segments_done) {
        *d = *s;
    }
    if let Some(need) = &opts.need
        && need.len() != n
    {
        return Err(Error::other(format!(
            "fetch {}: need has {} segments, manifest {n}",
            fm.path,
            need.len()
        )));
    }
    let todo: Vec<usize> = (0..n)
        .filter(|&i| !done[i] && opts.need.as_ref().is_none_or(|need| need[i]))
        .collect();
    if !todo.is_empty() && fetchers.is_empty() {
        return Err(Error::other(format!(
            "fetch {}: no sources available",
            fm.path
        )));
    }

    let fm = Arc::new(fm.clone());
    let path = Arc::new(st.file_path(model, revision, &fm.path));
    let all: Vec<usize> = (0..fetchers.len()).collect();
    let mut workers = 1;
    if let Some(l) = &opts.limit {
        // Twice the slots: a transfer gives its slot back once its bytes
        // are in, and flushes them to the store while another one uses the
        // slot (see Job::flush).
        workers = 2 * l.cap();
    }
    let job = Job {
        ctx,
        st,
        model,
        revision,
        fm: Arc::clone(&fm),
        path: Arc::clone(&path),
        rs,
        fetchers,
        opts,
        all,
        runs: Vec::new(),
        next: AtomicUsize::new(0),
        dead: Mutex::new(vec![false; fetchers.len()]),
        first_err: Mutex::new(None),
        marked: Arc::new(AtomicBool::new(false)),
        whole: whole_for(&path, &fm),
        stats: opts.stats.clone().unwrap_or_default(),
    };
    let runs = group_runs(&fm, &todo, &|i| job.order(i));
    let job = Job { runs, ..job };
    workers = workers.min(job.runs.len().max(1));
    let expecting = match &job.whole {
        Some(w) => w.expect(&job.runs, &file_state.segments_done),
        None => Expecting::none(),
    };

    futures_util::future::join_all((0..workers).map(|_| job.worker())).await;
    drop(expecting);

    let first_err = lock(&job.first_err).take();
    if let Some(fe) = &first_err
        && (ctx.err().is_some() || pending_checks(&fm, rs, &opts.checks).is_empty())
    {
        if job.marked.load(Ordering::SeqCst) && (fm.small() || opts.save_soon) {
            // What landed, before giving up.
            let (st, rs, soon) = (st.clone(), Arc::clone(rs), opts.save_soon);
            let _ = blocking(move || {
                let _ = if soon {
                    st.save_state_soon(&rs)
                } else {
                    st.save_state(&rs)
                };
            })
            .await;
        }
        return Err(fe.clone()); // nothing that landed is left to judge.
    }

    let (st, rs) = (st.clone(), Arc::clone(rs));
    let (model, revision) = (model.to_string(), revision.to_string());
    let (checks, save_soon) = (opts.checks.clone(), opts.save_soon);
    blocking(move || {
        let f = match st.ensure_file(&model, &revision, &fm) {
            Ok(f) => f,
            Err(e) => {
                let e = Error::other(format!("fetch {}: {e}", fm.path));
                return Err(match first_err {
                    Some(fe) => fe.and(e),
                    None => e,
                });
            }
        };
        // Every transfer synced and uncached what it wrote (see flush).
        // Checks run even when a segment failed: a check over segments
        // that did land (another request's range, say) is judged now, not
        // held back by the one that failed.
        let mut err = apply_checks(&f, &fm, &rs, &checks).err();
        let saved = if save_soon && fm.small() && err.is_none() {
            st.save_state_soon(&rs) // nothing dropped: disk may lag.
        } else {
            st.save_state(&rs)
        };
        if let (None, Err(e)) = (&err, saved) {
            err = Some(Error::other(e.to_string()));
        }
        let err = err.map(|e| e.wrap(format!("fetch {}", fm.path)));
        if let Some(e) = Error::join2(first_err, err) {
            return Err(e);
        }
        finish_file(&st, &f, &fm, &rs)
    })
    .await?
}

/// One fetch_file call's shared state.
struct Job<'a> {
    ctx: &'a Ctx,
    st: &'a Store,
    model: &'a str,
    revision: &'a str,
    fm: Arc<FileManifest>,
    path: Arc<PathBuf>,
    rs: &'a Arc<RevisionState>,
    fetchers: &'a [Arc<dyn Fetcher>],
    opts: &'a Options,
    /// Every fetcher, in order: the order when opts has none.
    all: Vec<usize>,
    runs: Vec<[usize; 2]>,
    /// The next run a worker takes.
    next: AtomicUsize,
    dead: Mutex<Vec<bool>>,
    first_err: Mutex<Option<Error>>,
    marked: Arc<AtomicBool>,
    whole: Option<Arc<WholeHash>>,
    stats: Arc<Stats>,
}

/// A run of segments a transfer downloaded and verified, not yet synced or
/// marked held.
pub(crate) struct Landed {
    first: usize,
    n: usize,
    sums: Vec<[u8; SHA256_SIZE]>,
    trusts: Vec<String>,
}

impl Job<'_> {
    fn order(&self, i: usize) -> Vec<usize> {
        match &self.opts.order {
            Some(o) => o(i),
            None => self.all.clone(),
        }
    }

    fn fail(&self, e: Error) {
        let mut g = lock(&self.first_err);
        if g.is_none() {
            *g = Some(e);
        }
    }

    /// Takes runs until none is left, each holding a transfer slot while
    /// it downloads.
    async fn worker(&self) {
        let opts = self.opts;
        let wait = opts.wait.as_ref().unwrap_or(self.ctx);
        loop {
            let k = self.next.fetch_add(1, Ordering::SeqCst);
            let Some(&r) = self.runs.get(k) else {
                return;
            };
            let slot = match &opts.limit {
                Some(l) => {
                    let t = Instant::now();
                    let res = l.acquire(wait, opts.priority).await;
                    add_since(&self.stats.wait, t);
                    if let Err(e) = res {
                        self.fail(e);
                        continue;
                    }
                    Some(Slot(l))
                }
                None => None,
            };
            let (tctx, deadline) = if opts.timeout.is_zero() {
                (self.ctx.clone(), None)
            } else {
                let (c, g) = self.ctx.with_timeout(opts.timeout);
                (c, Some(g))
            };
            let f = self.open_writer().await;
            let (got, mut err) = match &f {
                Ok(f) => self.download(&tctx, f, r[0], r[1] - r[0]).await,
                Err(e) => (Vec::new(), Some(e.clone())),
            };
            drop(deadline);
            let flushing = match &opts.flush {
                // It cannot fail: the context does not end.
                Some(fl) if !got.is_empty() => fl
                    .acquire(&Ctx::default(), opts.priority)
                    .await
                    .ok()
                    .map(|()| Slot(fl)),
                _ => None,
            };
            drop(slot);
            if let Ok(f) = f
                && let Err(ferr) = self.flush(f, got).await
            {
                err = Error::join2(err, Some(ferr));
            }
            drop(flushing);
            if let Some(e) = err {
                self.fail(e.wrap(format!(
                    "fetch {} segments {}-{}",
                    self.fm.path,
                    r[0],
                    r[1] - 1
                )));
            }
        }
    }

    /// Opens the destination for a transfer: once it has a slot, so files
    /// waiting for the transfer limit hold no descriptors. It writes through
    /// a descriptor of its own, opened write-only: an NFS client reads back
    /// from the server each page a write covers only part of when the file
    /// is open for reading, and those reads wait behind the segments being
    /// flushed (#37). Nothing is read back: each segment is hashed as it
    /// streams in.
    async fn open_writer(&self) -> Result<Arc<File>, Error> {
        let (st, fm, path) = (
            self.st.clone(),
            Arc::clone(&self.fm),
            Arc::clone(&self.path),
        );
        let (model, revision) = (self.model.to_string(), self.revision.to_string());
        blocking(move || {
            st.ensure_file(&model, &revision, &fm)
                .map_err(|e| Error::other(format!("fetch {}: {e}", fm.path)))?;
            std::fs::OpenOptions::new()
                .write(true)
                .open(path.as_path())
                .map(Arc::new)
                .map_err(|e| {
                    Error::other(format!(
                        "fetch {}: {}",
                        fm.path,
                        path_error("open", &path, &e)
                    ))
                })
        })
        .await?
    }

    /// Fetches segments `first` to `first+n-1` into f, segment by segment
    /// if the run fails as a whole. It holds the transfer's slot.
    async fn download(
        &self,
        ctx: &Ctx,
        f: &Arc<File>,
        first: usize,
        n: usize,
    ) -> (Vec<Landed>, Option<Error>) {
        match self.fetch(ctx, f, first, n).await {
            Ok(l) => return (vec![l], None),
            Err(e) if n == 1 || ctx.err().is_some() => return (Vec::new(), Some(e)),
            Err(_) => {}
        }
        // One at a time: a source too old to vouch for a run, or one bad
        // segment, fails only that one.
        let mut got = Vec::new();
        let mut errs = Vec::new();
        for i in first..first + n {
            if !self.rs.segment_trust(&self.fm, i).is_empty() {
                continue;
            }
            match self.fetch(ctx, f, i, 1).await {
                Ok(l) => got.push(l),
                Err(e) => errs.push(e.wrap(format!("segment {i}"))),
            }
        }
        (got, Error::join(errs))
    }

    async fn fetch(
        &self,
        ctx: &Ctx,
        f: &Arc<File>,
        first: usize,
        n: usize,
    ) -> Result<Landed, Error> {
        let (start, _) = self.fm.segment_bounds(first);
        let (_, end) = self.fm.segment_bounds(first + n - 1);
        let checks = checks_overlapping(&self.opts.checks, start, end);
        let order = self.order(first);
        let run = Run {
            ctx,
            f,
            path: &self.path,
            fm: &self.fm,
            first,
            n,
            fetchers: self.fetchers,
            order: &order,
            checks: &checks,
            dead: &self.dead,
            stats: &self.stats,
            whole: self.whole.as_ref(),
            reorder: self.opts.reorder.as_ref(),
        };
        let (sums, trusts) = run.fetch().await?;
        Ok(Landed {
            first,
            n,
            sums,
            trusts,
        })
    }

    /// Makes what download wrote durable, drops it from page cache and
    /// marks it held. It runs after the transfer has given its slot back:
    /// on a network store a sync takes long enough that the origin
    /// connection would otherwise sit idle each time (#36, #49).
    async fn flush(&self, f: Arc<File>, got: Vec<Landed>) -> Result<(), Error> {
        if got.is_empty() {
            return Ok(());
        }
        let (st, rs, fm, path) = (
            self.st.clone(),
            Arc::clone(self.rs),
            Arc::clone(&self.fm),
            Arc::clone(&self.path),
        );
        let (model, revision) = (self.model.to_string(), self.revision.to_string());
        let (stats, marked) = (Arc::clone(&self.stats), Arc::clone(&self.marked));
        // A file of small segments saves its state at most once a second
        // as segments land, and once at the end.
        let soon = fm.small() || self.opts.save_soon;
        blocking(move || {
            let t = Instant::now();
            sync_file(&f)
                .map_err(|e| Error::other(format!("sync: {}", path_error("sync", &path, &e))))?;
            for l in &got {
                let (start, _) = fm.segment_bounds(l.first);
                let (_, end) = fm.segment_bounds(l.first + l.n - 1);
                uncache(&f, start, end - start)
                    .map_err(|e| Error::other(format!("uncache: {e}")))?;
            }
            add_since(&stats.sync, t);
            let t = Instant::now();
            let res = (|| {
                for l in &got {
                    if fm.small() && !fm.hashed() {
                        // The sha256 of each is what a later copier or
                        // re-verify checks it against: on disk before the
                        // segment is held.
                        st.write_segment_hashes(&model, &revision, &fm, l.first, &l.sums)
                            .map_err(|e| Error::other(format!("save segment hashes: {e}")))?;
                    }
                    for k in 0..l.n {
                        rs.mark_segment(&fm, l.first + k, &hex::encode(l.sums[k]), &l.trusts[k]);
                    }
                }
                marked.store(true, Ordering::SeqCst);
                let saved = if soon {
                    st.save_state_soon(&rs)
                } else {
                    st.save_state(&rs)
                };
                saved.map_err(|e| Error::other(format!("save state: {e}")))
            })();
            add_since(&stats.save, t);
            res
        })
        .await?
    }
}

/// One attempt at a run: what fetch_run in Go takes as arguments.
struct Run<'a> {
    ctx: &'a Ctx,
    f: &'a Arc<File>,
    path: &'a Arc<PathBuf>,
    fm: &'a Arc<FileManifest>,
    first: usize,
    n: usize,
    fetchers: &'a [Arc<dyn Fetcher>],
    order: &'a [usize],
    checks: &'a [RangeCheck],
    /// Fetchers that failed outright, skipped for the rest of the file.
    dead: &'a Mutex<Vec<bool>>,
    stats: &'a Arc<Stats>,
    whole: Option<&'a Arc<WholeHash>>,
    reorder: Option<&'a Arc<Reorder>>,
}

impl Run<'_> {
    fn is_dead(&self, k: usize) -> bool {
        lock(self.dead)[k]
    }

    fn kill(&self, k: usize) {
        lock(self.dead)[k] = true;
    }

    /// Tries the fetchers the order names, in turn, for the run, returning
    /// at the first success each segment's sha256 and how it was verified.
    /// A fetcher reporting RangeUnavailable, or a consumer checksum that
    /// failed (CheckFailed), is skipped for this run only. One that fails
    /// outright (a peer that went away mid-copy, a dropped connection, data
    /// that fails verification) is marked dead and skipped for the rest of
    /// the file, so the copy fails over to the next peer or the root
    /// instead of failing, and doesn't wait on a dead address again for
    /// every segment.
    ///
    /// At most the run's own bytes are written, so a source that sends too
    /// much cannot overwrite a neighbouring segment another worker holds.
    /// Each segment is hashed as it streams in, and the run into the whole
    /// hash too; the caller syncs the run before it marks it held.
    async fn fetch(&self) -> Result<(Vec<[u8; SHA256_SIZE]>, Vec<String>), Error> {
        let (fm, first, n) = (self.fm, self.first, self.n);
        let (start, _) = fm.segment_bounds(first);
        let (_, end) = fm.segment_bounds(first + n - 1);
        let length = end - start;
        let mut last_err = None;
        for &k in self.order {
            if k >= self.fetchers.len() || self.is_dead(k) {
                continue;
            }
            let opened = if self.checks.is_empty() {
                self.fetchers[k]
                    .open(self.ctx, &fm.path, start, length)
                    .await
            } else {
                self.fetchers[k]
                    .open_checked(self.ctx, &fm.path, start, length, self.checks)
                    .await
            };
            let Fetched { body, claims } = match opened {
                Ok(x) => x,
                Err(e) if e.is(ErrorKind::RangeUnavailable) || e.is(ErrorKind::CheckFailed) => {
                    // Not this source's fault: a checksum that failed is
                    // about that range, so the source stays usable for
                    // other segments.
                    last_err = Some(e);
                    continue;
                }
                Err(e) => {
                    self.kill(k);
                    last_err = Some(e);
                    continue;
                }
            };

            // Write at most the run's own bytes. Each segment is hashed as
            // it is written, not read back from the store: on NFS that read
            // is as slow as the write.
            let sink = Sink {
                file: Arc::clone(self.f),
                path: Arc::clone(self.path),
                off: start as u64,
                seg: SegmentHasher::new(fm, first, n, self.stats),
                run: self
                    .whole
                    .map(|w| w.begin(first, n, length, self.reorder, self.stats)),
                stats: Arc::clone(self.stats),
            };
            let out = copy_run(self.ctx, body, length, sink, self.stats).await;
            let Some(mut sink) = out.sink else {
                // The write task was lost: the runtime is going away.
                return Err(out.err.unwrap_or_else(|| Error::other("write task lost")));
            };
            let mut body = out.body;
            let mut extra = 0;
            if out.err.is_none() && out.copied == length {
                // Only a full, good copy is probed for more: a failed one
                // is dropped at once, not held open waiting on the source.
                let mut one = [0u8; 1];
                extra = body.read(&mut one).await.unwrap_or(0);
            }
            drop(body);
            let bad = if let Some(e) = out.err {
                Some(e)
            } else if out.copied != length {
                Some(Error::other(format!(
                    "short read: wanted {length} bytes, got {}",
                    out.copied
                )))
            } else if extra > 0 {
                Some(Error::other(format!(
                    "source sent more than the {length} bytes asked for"
                )))
            } else {
                None
            };
            let run = sink.run.take();
            if let Some(b) = bad {
                end_run(run, false).await;
                self.kill(k);
                last_err = Some(b);
                continue;
            }

            let sums = sink.seg.done().unwrap_or_default();
            if sums.len() != n {
                end_run(run, false).await;
                return Err(Error::other(format!(
                    "hash {} segments {first}-{}: {} of {n} segments written whole",
                    fm.path,
                    first + n - 1,
                    sums.len()
                )));
            }
            let mut trusts = vec![String::new(); n];
            let mut bad = None;
            for j in 0..n {
                let i = first + j;
                let sum = hex::encode(sums[j]);
                let (claim_sum, claim_trust) = if j < claims.sums.len() && j < claims.trusts.len() {
                    (claims.sums[j].as_str(), claims.trusts[j].as_str())
                } else {
                    ("", "")
                };
                if fm.hashed() {
                    if sum == fm.segment_sha256[i] {
                        trusts[j] = TRUST_MANIFEST.to_string();
                    } else {
                        bad = Some(format!("segment {i} failed hash verification"));
                    }
                } else if !claim_sum.is_empty() {
                    if sum != claim_sum {
                        bad = Some(format!(
                            "segment {i} does not match the sha256 its source claims"
                        ));
                    } else if claim_trust != TRUST_MANIFEST {
                        // A claimed manifest is only the source's word: it
                        // is held as origin until this node checks the
                        // whole file (see RevisionState::set_complete).
                        trusts[j] = claim_trust.to_string();
                    }
                } else if claims.origin {
                    trusts[j] = TRUST_ORIGIN.to_string(); // fetched from the origin by this node.
                } else if n > 1 {
                    // Not the source's fault yet: it may vouch for one
                    // segment at a time.
                    end_run(run, false).await;
                    return Err(Error::other(ERR_UNCLAIMED));
                } else {
                    bad = Some(ERR_UNCLAIMED.to_string());
                }
                if bad.is_some() {
                    break;
                }
                if trusts[j].is_empty() {
                    trusts[j] = TRUST_ORIGIN.to_string();
                }
            }
            if let Some(b) = bad {
                end_run(run, false).await;
                self.kill(k);
                last_err = Some(Error::other(b));
                continue;
            }
            end_run(run, true).await;
            return Ok((sums, trusts));
        }
        Err(last_err.unwrap_or_else(|| Error::other("no source left to try")))
    }
}

/// Ends a whole-hash run off the async threads: it may hash runs kept
/// ahead of it.
async fn end_run(run: Option<WholeRun>, ok: bool) {
    if let Some(run) = run {
        // A lost task drops the run, which ends it as failed.
        let _ = blocking(move || run.done(ok)).await;
    }
}

/// Where a transfer's bytes go: the file at their offset, the run's
/// segment hasher, and the whole-file hash.
struct Sink {
    file: Arc<File>,
    path: Arc<PathBuf>,
    off: u64,
    seg: SegmentHasher,
    run: Option<WholeRun>,
    stats: Arc<Stats>,
}

impl Sink {
    fn write(&mut self, p: &[u8]) -> Result<(), Error> {
        let t = Instant::now();
        let r = self.file.write_all_at(p, self.off);
        add_since(&self.stats.write, t);
        r.map_err(|e| Error::other(path_error("write", self.path.as_path(), &e)))?;
        self.off += p.len() as u64;
        self.seg.write(p);
        if let Some(run) = &mut self.run {
            run.write(p);
        }
        Ok(())
    }
}

struct CopyOut {
    copied: i64,
    err: Option<Error>,
    sink: Option<Sink>,
    body: Body,
}

/// The size of the buffers transfers copy through: larger than a 32 KiB
/// copy's, so a segment reaches the store in fewer writes.
const COPY_BUF: usize = 1 << 20;

/// Spare copy buffers.
static COPY_BUFS: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

fn get_copy_buf() -> Vec<u8> {
    lock(&COPY_BUFS)
        .pop()
        .unwrap_or_else(|| vec![0u8; COPY_BUF])
}

fn put_copy_buf(b: Vec<u8>) {
    if b.len() == COPY_BUF {
        let mut bufs = lock(&COPY_BUFS);
        if bufs.len() < 64 {
            bufs.push(b);
        }
    }
}

/// Copies at most `length` bytes of `body` into `sink`, a buffer at a time,
/// writing and hashing each off the async threads.
async fn copy_run(ctx: &Ctx, body: Body, length: i64, sink: Sink, stats: &Stats) -> CopyOut {
    let mut limited = body.take(length.max(0) as u64);
    let mut buf = get_copy_buf();
    let mut sink = Some(sink);
    let mut copied = 0i64;
    let mut err = None;
    loop {
        let mut filled = 0;
        let mut eof = false;
        let mut rerr = None;
        while filled < buf.len() {
            let t = Instant::now();
            let r = limited.read(&mut buf[filled..]).await;
            add_since(&stats.read, t);
            match r {
                Ok(0) => {
                    eof = true;
                    break;
                }
                Ok(k) => filled += k,
                Err(e) => {
                    rerr = Some(e);
                    break;
                }
            }
        }
        if filled > 0 {
            let Some(mut s) = sink.take() else {
                break;
            };
            let b = std::mem::take(&mut buf);
            match blocking(move || {
                let r = s.write(&b[..filled]);
                (s, b, r)
            })
            .await
            {
                Ok((s, b, r)) => {
                    sink = Some(s);
                    buf = b;
                    if let Err(e) = r {
                        err = Some(e);
                        break;
                    }
                    copied += filled as i64;
                }
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        if let Some(e) = rerr {
            err = Some(Error::from_read(ctx, &e));
            break;
        }
        if eof {
            break;
        }
    }
    put_copy_buf(buf);
    stats.bytes.fetch_add(copied, Ordering::Relaxed);
    CopyOut {
        copied,
        err,
        sink,
        body: limited.into_inner(),
    }
}

/// Groups `todo`, ascending segment indices, into half-open runs of
/// consecutive segments in one chunk with the same sources, at most
/// MAX_RUN_SEGMENTS each. A file of 64 MiB segments has one segment a
/// chunk, so one segment a run.
pub(crate) fn group_runs(
    fm: &FileManifest,
    todo: &[usize],
    order: &dyn Fn(usize) -> Vec<usize>,
) -> Vec<[usize; 2]> {
    let mut runs: Vec<[usize; 2]> = Vec::new();
    let mut cur: Vec<usize> = Vec::new(); // the order of the last run
    for &i in todo {
        if let Some(r) = runs.last_mut() {
            let o = order(i);
            if r[1] == i
                && fm.chunk_of(i) == fm.chunk_of(r[0])
                && i - r[0] < MAX_RUN_SEGMENTS
                && cur == o
            {
                r[1] = i + 1;
            } else {
                runs.push([i, i + 1]);
                cur = o;
            }
            continue;
        }
        runs.push([i, i + 1]);
        cur = order(i);
    }
    runs
}

/// Verifies fm whole and marks it complete once every segment is held.
/// What fetch_file hashed in order as it landed is not read back from the
/// store; the rest is. A file with segments still missing is left
/// partial. If the whole file fails its check, every segment not verified
/// against manifest segment hashes is dropped, so it is fetched again
/// rather than served. If segments the manifest verified are left,
/// fetching them again cannot change them; the file is marked whole_failed
/// and nothing of it is served. `f` is the file at
/// `st.file_path(rs.model, rs.revision, fm.path)`. Blocking.
pub fn finish_file(
    st: &Store,
    f: &File,
    fm: &FileManifest,
    rs: &RevisionState,
) -> Result<(), Error> {
    let _unlock = rs.lock_file(&fm.path);
    let fs = rs.file_state(fm);
    if fs.complete
        || fs.segments_done.len() != fm.num_segments()
        || !fs.segments_done.iter().all(|d| *d)
    {
        return Ok(());
    }
    let failed = || {
        Error::other(format!(
            "fetch {}: whole-file verification failed after every segment passed",
            fm.path
        ))
    };
    if fs.whole_failed {
        return Err(failed()); // checked before; the bytes have not changed since.
    }
    let (h, from) = take_whole(&st.file_path(&rs.model, &rs.revision, &fm.path), fm);
    let ok = verify_whole_file_from(f, fm, h, from)
        .map_err(|e| Error::other(format!("fetch {}: verify whole file: {e}", fm.path)))?;
    if !ok {
        for i in 0..fs.segments_done.len() {
            if fs.trust_of(i) != TRUST_MANIFEST || !fm.hashed() {
                rs.drop_segment(fm, i);
            }
        }
        rs.set_whole_failed(fm);
        let _ = st.save_state(rs);
        return Err(failed());
    }
    if !rs.set_complete(fm) {
        return Ok(()); // a segment was dropped meanwhile; it is fetched again.
    }
    st.save_state(rs).map_err(|e| Error::other(e.to_string()))
}

/// Whether apply_checks would check c now, given fs: every segment it
/// covers is held, not every one of those was verified against the
/// manifest, and it has not matched these bytes before.
fn pending(fm: &FileManifest, fs: &FileState, c: &RangeCheck) -> bool {
    if fs.has_checked(c) {
        return false;
    }
    let (first, last) = c.segments(fm);
    let mut manifest = true;
    for i in first..=last {
        let t = fs.trust_of(i);
        if t.is_empty() {
            return false;
        }
        manifest = manifest && t == TRUST_MANIFEST;
    }
    !manifest
}

/// Those of `checks` that [`apply_checks`] would check now.
pub fn pending_checks(
    fm: &FileManifest,
    rs: &RevisionState,
    checks: &[RangeCheck],
) -> Vec<RangeCheck> {
    if checks.is_empty() {
        return Vec::new();
    }
    rs.view(fm, |fs| {
        checks
            .iter()
            .filter(|c| pending(fm, fs, c))
            .copied()
            .collect()
    })
}

/// Checks each of `checks` that is pending against the held bytes. When
/// every segment a check covers was verified against the manifest, the
/// bytes are the origin's and a mismatch is the consumer's mistake, so it
/// is not checked. A range that matches is recorded, and its segments'
/// trust goes up to TRUST_REQUESTER. One that does not (or cannot be read,
/// as in a file cut short) drops its segments that were not verified
/// against the manifest, so they are fetched again, and apply_checks
/// returns a [`ErrorKind::CheckFailed`] error naming it. Each check is
/// judged against the state as it is then, so one check's drop is seen by
/// the next. rs is not saved. Blocking.
pub fn apply_checks(
    f: &File,
    fm: &FileManifest,
    rs: &RevisionState,
    checks: &[RangeCheck],
) -> Result<(), Error> {
    let _unlock = rs.lock_file(&fm.path);
    let mut errs = Vec::new();
    for c in checks {
        if !rs.view(fm, |fs| pending(fm, fs, c)) {
            continue;
        }
        let (ok, err) = match check_range(f, c) {
            Ok(ok) => (ok, None),
            Err(e) => (false, Some(e)),
        };
        let (first, last) = c.segments(fm);
        let trusts: Vec<&'static str> =
            rs.view(fm, |fs| (first..=last).map(|i| fs.trust_of(i)).collect());
        for (i, t) in (first..=last).zip(trusts) {
            if t == TRUST_MANIFEST {
                continue;
            }
            if ok {
                rs.set_trust(fm, i, TRUST_REQUESTER);
            } else {
                rs.drop_segment(fm, i);
            }
        }
        if ok {
            rs.add_checked(fm, c);
        } else if let Some(e) = err {
            errs.push(Error::new(
                ErrorKind::CheckFailed,
                format!(
                    "range offset {} length {}: {ERR_CHECK_FAILED}: {}",
                    c.offset,
                    c.length,
                    os_error(&e)
                ),
            ));
        } else {
            errs.push(Error::new(
                ErrorKind::CheckFailed,
                format!(
                    "range offset {} length {}: {ERR_CHECK_FAILED}: xxh64 {}",
                    c.offset,
                    c.length,
                    xxh64::format(c.xxh64)
                ),
            ));
        }
    }
    Error::join(errs).map_or(Ok(()), Err)
}

/// The checks that share a byte with `[start, end)`. A source that takes
/// checks fetches every segment they span and checks them before it
/// answers, so a check spanning segments is verified at the root too.
fn checks_overlapping(checks: &[RangeCheck], start: i64, end: i64) -> Vec<RangeCheck> {
    checks
        .iter()
        .filter(|c| c.overlaps(start, end))
        .copied()
        .collect()
}

/// A sync hook for tests: called instead of syncing.
#[cfg(test)]
pub(crate) type SyncHook = Arc<dyn Fn(&File) -> std::io::Result<()> + Send + Sync>;

#[cfg(test)]
pub(crate) static SYNC_HOOK: Mutex<Option<SyncHook>> = Mutex::new(None);

/// `f.sync_all()`; tests replace it to see when a transfer syncs.
fn sync_file(f: &File) -> std::io::Result<()> {
    #[cfg(test)]
    {
        let hook = lock(&SYNC_HOOK).clone();
        if let Some(h) = hook {
            return h(f);
        }
    }
    f.sync_all()
}
