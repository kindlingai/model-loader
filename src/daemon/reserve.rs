//! Disk-budget space reservations and chunk in-use tracking.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex};

use tokio::sync::Notify;

use super::evict::Victim;
use super::{Daemon, Error, blocking, lock};
use crate::catalog::gofmt::os_error;
use crate::server::{self, DoneFn};
use crate::store::{FileManifest, Manifest, RevisionRef, RevisionState};
use crate::transfer::Ctx;
use crate::want;

/// The room still to fetch for a reservation.
pub(super) type RemainingFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Room held for some segments of one chunk that fetches still have to fetch.
pub(super) struct Reservation {
    refs: i64,
    remaining: RemainingFn,
    chunk: Option<Arc<Mutex<ChunkNeed>>>,
}

/// Active reservations, by chunk key; shared with the [`Room`] guards that release them.
pub(super) type Reserved = Arc<Mutex<HashMap<String, Reservation>>>;

/// One item a fetch needs disk budget for, keyed so fetches of the same chunk
/// share a single reservation.
pub(super) struct SpaceNeed {
    pub(super) key: String,
    pub(super) remaining: RemainingFn,
    pub(super) chunk: Option<Arc<Mutex<ChunkNeed>>>,
}

/// The segments of one chunk of a file that active fetches need, held or not.
/// Tracks per-segment reference counts so dropping a failed or cancelled
/// reservation un-charges only the segments it added.
pub(super) struct ChunkNeed {
    rs: Arc<RevisionState>,
    mf: Arc<Manifest>,
    fi: usize,
    bs: i64,
    first: usize,   // the chunk's first segment
    segs: Vec<u32>, // segs[k]: number of active reservations needing segment first+k

    // Cached remaining byte count at `rs` generation `generation`.
    counted: bool,
    generation: u64,
    left: u64,
}

impl ChunkNeed {
    /// Bytes still needed by unheld reserved segments, rounded to filesystem blocks.
    fn remaining(&mut self) -> i64 {
        let generation = self.rs.generation();
        if self.counted && self.generation == generation {
            return self.left as i64;
        }
        let fm = &self.mf.files[self.fi];
        let (first, bs) = (self.first, self.bs);
        let n: i64 = self.rs.view(fm, |fs| {
            let mut n = 0;
            for (k, &count) in self.segs.iter().enumerate() {
                let i = first + k;
                if count == 0 || fs.segments_done.get(i).copied().unwrap_or(false) {
                    continue;
                }
                let (start, end) = fm.segment_bounds(i);
                n += round_up(end, bs) - start / bs * bs;
            }
            n
        });
        self.counted = true;
        self.generation = generation;
        self.left = n as u64;
        n
    }
}

/// Computes per-chunk space reservations for the unheld segments marked by `segs`.
pub(super) fn segment_needs(
    mf: &Arc<Manifest>,
    rs: &Arc<RevisionState>,
    fi: usize,
    segs: &[bool],
    bs: i64,
) -> Vec<SpaceNeed> {
    let fm = &mf.files[fi];
    let mut chunks: Vec<(usize, ChunkNeed)> = Vec::new();
    rs.view(fm, |fs| {
        for (i, &want) in segs.iter().enumerate() {
            if !want || fs.segments_done.get(i).copied().unwrap_or(false) {
                continue;
            }
            let c = fm.chunk_of(i);
            if chunks.last().is_none_or(|(cur, _)| *cur != c) {
                let (first, end) = fm.chunk_bounds(c);
                chunks.push((
                    c,
                    ChunkNeed {
                        rs: rs.clone(),
                        mf: mf.clone(),
                        fi,
                        bs,
                        first,
                        segs: vec![0; end - first],
                        counted: false,
                        generation: 0,
                        left: 0,
                    },
                ));
            }
            let cur = &mut chunks.last_mut().expect("pushed above").1;
            cur.segs[i - cur.first] = 1;
        }
    });
    chunks
        .into_iter()
        .map(|(c, cn)| {
            let chunk = Arc::new(Mutex::new(cn));
            let ch = chunk.clone();
            SpaceNeed {
                key: use_key(&mf.model, &mf.revision, &fm.path, c as i64),
                remaining: Arc::new(move || lock(&ch).remaining()),
                chunk: Some(chunk),
            }
        })
        .collect()
}

/// Store use, room still to be written by reservations, and the filesystem's
/// available bytes (measured only with a free-space floor).
pub(super) struct Space {
    pub(super) used: i64,
    pub(super) need: i64,
    pub(super) avail: Option<i64>,
}

/// Rounds `n` up to a multiple of `bs`.
pub(super) fn round_up(n: i64, bs: i64) -> i64 {
    (n + bs - 1) / bs * bs
}

/// Room reserved by [`Daemon::make_room`], released (including per-segment
/// refcounts) when dropped.
pub(super) struct Room {
    reserved: Option<Reserved>,
    /// `(reservation_key, incremented_segment_offsets)` recorded by this `Room`.
    entries: Vec<(String, Vec<usize>)>,
}

impl Room {
    fn none() -> Room {
        Room {
            reserved: None,
            entries: Vec::new(),
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        let Some(reserved) = &self.reserved else {
            return;
        };
        let mut res = lock(reserved);
        for (k, segs) in &self.entries {
            if let Some(r) = res.get_mut(k) {
                r.refs -= 1;
                if r.refs <= 0 {
                    res.remove(k);
                } else if !segs.is_empty()
                    && let Some(rc) = &r.chunk
                {
                    let mut rc = lock(rc);
                    for &idx in segs {
                        if let Some(cnt) = rc.segs.get_mut(idx) {
                            *cnt = cnt.saturating_sub(1);
                        }
                    }
                    rc.counted = false;
                }
            }
        }
    }
}

/// Chunk and file use counts plus active file-level reclaim/unlink markers.
/// The mutex is only ever held for in-memory map updates, never across file
/// locks or filesystem syscalls.
#[derive(Default)]
pub(super) struct Serving {
    pub(super) state: Mutex<ServingState>,
    reclaim_notify: Notify,
    reclaim_cv: Condvar,
}

#[derive(Default)]
pub(super) struct ServingState {
    pub(super) counts: HashMap<String, i64>,
    /// File keys (`use_key(..., FILE_USE)`) currently undergoing hole-punching
    /// or unlinking, and revision keys (`want::key`) being removed; new
    /// writers wait until the operation finishes.
    pub(super) reclaiming: HashSet<String>,
}

impl Serving {
    /// Releases `file_key` from `reclaiming` and wakes any writers waiting on it.
    pub(super) fn finish_reclaim(&self, file_key: &str) {
        lock(&self.state).reclaiming.remove(file_key);
        self.reclaim_notify.notify_waiters();
        self.reclaim_cv.notify_all();
    }
}

/// Marks a file key in `ServingState::reclaiming` until dropped.
pub(super) struct ReclaimGuard {
    serving: Arc<Serving>,
    key: String,
}

impl ReclaimGuard {
    pub(super) fn new(serving: Arc<Serving>, key: String) -> ReclaimGuard {
        ReclaimGuard { serving, key }
    }
}

impl Drop for ReclaimGuard {
    fn drop(&mut self) {
        self.serving.finish_reclaim(&self.key);
    }
}

/// Marks chunks of a file in use (served or written) until dropped; see
/// [`Daemon::begin_use`].
pub struct InUse {
    pub(super) serving: Arc<Serving>,
    pub(super) keys: Vec<String>,
}

impl Drop for InUse {
    fn drop(&mut self) {
        let mut s = lock(&self.serving.state);
        for k in &self.keys {
            if let Some(n) = s.counts.get_mut(k) {
                *n -= 1;
                if *n <= 0 {
                    s.counts.remove(k);
                }
            }
        }
    }
}

impl Daemon {
    /// The store's filesystem block size, looked up once.
    pub(super) fn block_size(&self) -> i64 {
        *self.bs.get_or_init(|| self.store.block_size())
    }

    /// Reserves room for `needs`, freeing space as necessary so that current
    /// disk use plus all active reservations fits the budget and the
    /// filesystem keeps its free-space floor. Returns a
    /// [`Room`] guard to drop once the fetch finishes, or an error if the
    /// needs cannot fit even after evicting everything eligible.
    pub(super) async fn make_room(&self, ctx: &Ctx, needs: Vec<SpaceNeed>) -> Result<Room, Error> {
        if !self.limited() || needs.is_empty() {
            return Ok(Room::none());
        }
        let _disk = self.disk_mu.lock().await;
        let mut joined = true;
        let mut entries = Vec::with_capacity(needs.len());
        {
            let mut res = lock(&self.reserved);
            for n in &needs {
                let seg_indices: Vec<usize> = n
                    .chunk
                    .as_ref()
                    .map(|nc| {
                        lock(nc)
                            .segs
                            .iter()
                            .enumerate()
                            .filter_map(|(k, &c)| (c > 0).then_some(k))
                            .collect()
                    })
                    .unwrap_or_default();
                match res.get_mut(&n.key) {
                    None => {
                        res.insert(
                            n.key.clone(),
                            Reservation {
                                refs: 0,
                                remaining: n.remaining.clone(),
                                chunk: n.chunk.clone(),
                            },
                        );
                        joined = false;
                    }
                    Some(r) => {
                        if let (Some(rc), Some(nc)) = (&r.chunk, &n.chunk)
                            && !Arc::ptr_eq(rc, nc)
                        {
                            let mut rc = lock(rc);
                            for &k in &seg_indices {
                                if k < rc.segs.len() {
                                    if rc.segs[k] == 0 {
                                        rc.counted = false;
                                        joined = false;
                                    }
                                    rc.segs[k] += 1;
                                }
                            }
                        }
                    }
                }
                if let Some(r) = res.get_mut(&n.key) {
                    r.refs += 1;
                }
                entries.push((n.key.clone(), seg_indices));
            }
        }
        let room = Room {
            reserved: Some(self.reserved.clone()),
            entries,
        };
        if joined {
            // Every segment is already reserved by an in-flight fetch: bytes
            // already written are in store use while the whole chunk remains
            // reserved, so re-checking would double-count them.
            return Ok(room);
        }
        let mut m = self.space().await;
        if let Ok(s) = &m
            && self.over(s) > 0
        {
            self.free_locked(ctx, None).await;
            m = self.space().await;
        }
        let s = match m {
            Ok(s) => s,
            Err(e) => return Err(Error::other(format!("disk budget: {}", os_error(&e)))),
        };
        self.set_disk_used(s.used);
        if self.disk_budget > 0 && s.used + s.need > self.disk_budget {
            return Err(Error::other(format!(
                "disk budget: {} bytes on disk and {} to fetch, over the budget of {} bytes; nothing more may be evicted",
                s.used, s.need, self.disk_budget
            )));
        }
        if self.over(&s) > 0 {
            return Err(Error::other(format!(
                "min free: {} bytes available and {} to fetch, under the minimum of {} bytes free; nothing more may be evicted",
                s.avail.unwrap_or_default(),
                s.need,
                self.min_free
            )));
        }
        Ok(room)
    }

    /// Holds a reservation for each of `needs`, as a fetch would (tests).
    #[cfg(test)]
    pub(super) fn reserve(&self, needs: Vec<SpaceNeed>) {
        let mut res = lock(&self.reserved);
        for n in needs {
            res.insert(
                n.key,
                Reservation {
                    refs: 1,
                    remaining: n.remaining,
                    chunk: n.chunk,
                },
            );
        }
    }

    /// Runs [`Daemon::measure_locked`] off the async threads. `disk_mu` is held.
    pub(super) async fn measure(&self) -> std::io::Result<(i64, i64)> {
        let d = self.arc();
        blocking(move || d.measure_locked())
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())))
    }

    /// Returns `(used, reserved_remaining)`. Reserved bytes are measured first
    /// so a segment landing in between is counted twice rather than missed.
    /// `disk_mu` is held.
    pub(super) fn measure_locked(&self) -> std::io::Result<(i64, i64)> {
        let fns: Vec<RemainingFn> = lock(&self.reserved)
            .values()
            .map(|r| r.remaining.clone())
            .collect();
        let need: i64 = fns.iter().map(|f| f().max(0)).sum();
        let used = self.store.allocated()?;
        Ok((used, need))
    }

    /// Whether a disk budget or a free-space floor limits the store.
    pub(super) fn limited(&self) -> bool {
        self.disk_budget > 0 || self.min_free > 0
    }

    /// Runs [`Daemon::space_locked`] off the async threads. `disk_mu` is held.
    async fn space(&self) -> std::io::Result<Space> {
        let d = self.arc();
        blocking(move || d.space_locked())
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())))
    }

    /// Measures use and reservations, then (with a floor) the filesystem's
    /// available bytes, in that order so a segment landing in between is
    /// charged twice rather than missed. `disk_mu` is held.
    pub(super) fn space_locked(&self) -> std::io::Result<Space> {
        let (used, need) = self.measure_locked()?;
        let avail = if self.min_free > 0 {
            #[cfg(test)]
            let fake = lock(&self.avail).clone();
            #[cfg(not(test))]
            let fake: Option<Arc<dyn Fn() -> i64>> = None;
            Some(match fake {
                Some(f) => f(),
                None => self.store.available()?,
            })
        } else {
            None
        };
        Ok(Space { used, need, avail })
    }

    /// Bytes still to free so that use plus reservations fits the budget and
    /// available space less reservations stays above the floor; 0 when both hold.
    pub(super) fn over(&self, s: &Space) -> i64 {
        let mut over = 0;
        if self.disk_budget > 0 {
            over = s.used + s.need - self.disk_budget;
        }
        if let Some(avail) = s.avail {
            over = over.max(self.min_free + s.need - avail);
        }
        over.max(0)
    }

    /// Whether the budget and the floor both hold. `disk_mu` is held.
    pub(super) fn fits_locked(&self) -> bool {
        self.space_locked().is_ok_and(|s| self.over(&s) == 0)
    }

    /// Whether `v` is currently being served or its file is being written.
    pub(super) fn in_use(&self, v: &Victim) -> bool {
        let s = lock(&self.serving.state);
        in_use_locked(&s.counts, v)
    }

    /// Marks `keys` in use until the returned guard is dropped.
    pub(super) fn use_keys(&self, keys: Vec<String>) -> InUse {
        let mut s = lock(&self.serving.state);
        for k in &keys {
            *s.counts.entry(k.clone()).or_insert(0) += 1;
        }
        InUse {
            serving: self.serving.clone(),
            keys,
        }
    }

    /// Marks `fm`'s file as being written, waiting asynchronously if a reclaim
    /// or unlink is currently operating on that file.
    pub(super) async fn writing_async(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
    ) -> InUse {
        let fk = use_key(model, revision, &fm.path, FILE_USE);
        let rk = want::key(model, revision);
        loop {
            let notified = {
                let mut s = lock(&self.serving.state);
                if !s.reclaiming.contains(&fk) && !s.reclaiming.contains(&rk) {
                    *s.counts.entry(fk.clone()).or_insert(0) += 1;
                    return InUse {
                        serving: self.serving.clone(),
                        keys: vec![fk],
                    };
                }
                self.serving.reclaim_notify.notified()
            };
            notified.await;
        }
    }

    /// Marks `fm`'s file as being written from a blocking thread, waiting if a
    /// reclaim or unlink is currently operating on that file.
    pub(super) fn writing_blocking(&self, model: &str, revision: &str, fm: &FileManifest) -> InUse {
        let fk = use_key(model, revision, &fm.path, FILE_USE);
        let rk = want::key(model, revision);
        let mut s = lock(&self.serving.state);
        while s.reclaiming.contains(&fk) || s.reclaiming.contains(&rk) {
            s = self
                .serving
                .reclaim_cv
                .wait(s)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        *s.counts.entry(fk.clone()).or_insert(0) += 1;
        InUse {
            serving: self.serving.clone(),
            keys: vec![fk],
        }
    }

    /// Marks `fm`'s file as being read for dedup reuse from a blocking thread,
    /// waiting if a reclaim or unlink is currently operating on that file.
    pub(super) fn dedup_blocking(&self, model: &str, revision: &str, fm: &FileManifest) -> InUse {
        let fk = use_key(model, revision, &fm.path, FILE_USE);
        let dk = use_key(model, revision, &fm.path, DEDUP_USE);
        let rk = want::key(model, revision);
        let mut s = lock(&self.serving.state);
        while s.reclaiming.contains(&fk) || s.reclaiming.contains(&rk) {
            s = self
                .serving
                .reclaim_cv
                .wait(s)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        *s.counts.entry(dk.clone()).or_insert(0) += 1;
        InUse {
            serving: self.serving.clone(),
            keys: vec![dk],
        }
    }

    /// Claims exclusive reclaim+dedup ownership of `fm` in `model@revision`
    /// for an instant rename when no reader, writer, or reconcile pass holds it.
    pub(super) fn try_take_for_move(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
    ) -> Option<(ReclaimGuard, InUse)> {
        let fk = use_key(model, revision, &fm.path, FILE_USE);
        let dk = use_key(model, revision, &fm.path, DEDUP_USE);
        let rk = want::key(model, revision);
        let file_prefix = format!("{rk}\x00{}\x00", fm.path);
        let reconcile_key = use_key(model, revision, "", RECONCILE_USE);
        let mut s = lock(&self.serving.state);
        if s.reclaiming.contains(&fk) || s.reclaiming.contains(&rk) {
            return None;
        }
        if s.counts.get(&reconcile_key).copied().unwrap_or(0) > 0
            || s.counts
                .iter()
                .any(|(k, n)| *n > 0 && k.starts_with(&file_prefix))
        {
            return None;
        }
        s.reclaiming.insert(fk.clone());
        *s.counts.entry(dk.clone()).or_insert(0) += 1;
        Some((
            ReclaimGuard::new(self.serving.clone(), fk),
            InUse {
                serving: self.serving.clone(),
                keys: vec![dk],
            },
        ))
    }

    /// Marks the chunks of the segments `segs` marks of `fm` in use.
    pub(super) fn use_segments(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        segs: &[bool],
    ) -> InUse {
        let mut keys = Vec::new();
        let mut last = None;
        for (i, &s) in segs.iter().enumerate() {
            let c = fm.chunk_of(i);
            if s && last != Some(c) {
                keys.push(use_key(model, revision, &fm.path, c as i64));
                last = Some(c);
            }
        }
        self.use_keys(keys)
    }

    /// Marks `[start, end)` of `fm` in use for serving and updates its LRU
    /// timestamp; segments being served are never evicted.
    pub fn begin_use(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        start: i64,
        end: i64,
    ) -> InUse {
        let (first, last) = (fm.segment_index(start), fm.segment_index(end - 1));
        let keys = (fm.chunk_of(first)..=fm.chunk_of(last))
            .map(|c| use_key(model, revision, &fm.path, c as i64))
            .collect();
        let done = self.use_keys(keys);
        let rs = lock(&self.states).get(&want::key(model, revision)).cloned();
        if let Some(rs) = rs {
            rs.touch(fm, first, last);
        }
        done
    }
}

/// Chunk index passed to [`use_key`] to mark a whole file as being written.
pub(super) const FILE_USE: i64 = -1;
/// Chunk index passed to [`use_key`] to mark a revision's reconcile pass.
pub(super) const RECONCILE_USE: i64 = -2;
/// Chunk index passed to [`use_key`] to mark a file being copied/moved by dedup.
pub(super) const DEDUP_USE: i64 = -3;

pub(super) fn use_key(model: &str, revision: &str, path: &str, chunk: i64) -> String {
    format!("{}\x00{path}\x00{chunk}", want::key(model, revision))
}

pub(super) fn in_use_locked(counts: &HashMap<String, i64>, v: &Victim) -> bool {
    let fm = v.fm();
    let n = |c: i64| {
        counts
            .get(&use_key(&v.mf.model, &v.mf.revision, &fm.path, c))
            .copied()
            .unwrap_or(0)
    };
    n(v.chunk as i64) > 0 || n(FILE_USE) > 0 || n(DEDUP_USE) > 0
}

/// The chunks of `fm` currently being served or fetched.
pub(super) fn chunks_in_use_locked(
    counts: &HashMap<String, i64>,
    mf: &Manifest,
    fm: &FileManifest,
) -> HashSet<usize> {
    let prefix = format!("{}\x00{}\x00", want::key(&mf.model, &mf.revision), fm.path);
    counts
        .iter()
        .filter(|(_, n)| **n > 0)
        .filter_map(|(k, _)| k.strip_prefix(&prefix)?.parse::<usize>().ok())
        .collect()
}

/// Why `r` is currently in use, if any reader, dedup copy, or reconcile pass holds it.
pub(super) fn revision_block_reason_locked(
    counts: &HashMap<String, i64>,
    r: &RevisionRef,
) -> Option<&'static str> {
    let prefix = format!("{}\x00", want::key(&r.model, &r.revision));
    let (mut serve, mut dedup, mut reconcile) = (false, false, false);
    for (k, n) in counts {
        if *n <= 0 || !k.starts_with(&prefix) {
            continue;
        }
        match k
            .rsplit_once('\x00')
            .and_then(|(_, c)| c.parse::<i64>().ok())
        {
            Some(DEDUP_USE) => dedup = true,
            Some(RECONCILE_USE | FILE_USE) => reconcile = true,
            _ => serve = true,
        }
    }
    if serve {
        Some(server::BLOCK_SERVING_PEER)
    } else if dedup {
        Some(server::BLOCK_DEDUP_COPY)
    } else if reconcile {
        Some(server::BLOCK_RECONCILING)
    } else {
        None
    }
}

impl server::UseTracker for Daemon {
    fn begin_use(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        start: i64,
        end: i64,
    ) -> DoneFn {
        let g = Daemon::begin_use(self, model, revision, fm, start, end);
        Box::new(move || drop(g))
    }
}
