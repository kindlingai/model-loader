//! The in-order whole-file sha256 taken as runs stream in, and the memory
//! bound on runs that land ahead of it.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;

use sha2::{Digest, Sha256};

use super::lock;
use super::stats::{Stats, add_since};
use crate::store::FileManifest;

/// Bounds the memory runs that land ahead of their file's in-order
/// whole-file hash wait in until it reaches them. Every transfer given the
/// same Reorder (behind an `Arc`) shares it. A buffer is made for one run
/// and freed when the run ends, not kept for the next.
#[derive(Debug)]
pub struct Reorder {
    pub(crate) free: Mutex<i64>,
}

impl Reorder {
    /// A Reorder of `n` bytes.
    pub fn new(n: i64) -> Reorder {
        Reorder {
            free: Mutex::new(n),
        }
    }

    /// An empty buffer for `n` bytes, or `None` if there is no room.
    fn get(self: &Arc<Self>, n: i64) -> Option<ReorderBuf> {
        {
            let mut free = lock(&self.free);
            if *free < n {
                return None;
            }
            *free -= n;
        }
        Some(ReorderBuf {
            buf: Vec::with_capacity(usize::try_from(n).unwrap_or(0)),
            n,
            reorder: Arc::clone(self),
        })
    }
}

/// A run's buffer, its room in a Reorder given back when it is dropped.
pub(crate) struct ReorderBuf {
    pub(crate) buf: Vec<u8>,
    pub(crate) n: i64,
    reorder: Arc<Reorder>,
}

impl Drop for ReorderBuf {
    fn drop(&mut self) {
        *lock(&self.reorder.free) += self.n;
    }
}

const NO_HOLE: usize = usize::MAX;

/// The sha256 of a file's first segments, taken from the bytes as they
/// stream in rather than read back from the store (avoiding redundant reads
/// over network storage). It advances in file order. A run that starts where
/// it stands is hashed as it streams; one that lands ahead waits in memory
/// (Reorder) until it gets there. `finish_file` reads from the store only
/// what it did not reach.
///
/// Every byte it hashed is a byte the store holds: a run that lands over
/// segments it already hashed (fetched again after a drop, or twice at
/// once) starts it over.
pub(crate) struct WholeHash {
    path: PathBuf,
    size: i64,
    segment_size: i64,
    sha256: String,
    inner: Mutex<Inner>,
}

/// A run kept ahead of the hash, by its first segment.
struct Kept {
    end: usize,
    buf: ReorderBuf,
}

struct Inner {
    /// sha256 of the segments before `next`.
    h: Sha256,
    next: usize,
    /// Counts resets; a run streaming into a clone of `h` taken in an
    /// earlier one cannot extend `h`.
    epoch: u64,
    /// Half-open segment range of the active speculative run streaming into a
    /// clone of `h`, if any.
    spec_range: Option<(usize, usize)>,
    /// Runs streaming now.
    writing: usize,
    /// The first segment at or after `next` that was written without
    /// being hashed or kept, so the hash cannot pass it until it is
    /// written again; NO_HOLE if none is known. Nothing past it is kept.
    hole: usize,
    /// Runs landed ahead of `next`, by first segment.
    pending: BTreeMap<usize, Kept>,
    /// The runs of each fetch_file fetching the file now.
    calls: HashMap<u64, Vec<[usize; 2]>>,
    seq: u64,
}

/// A WholeHash for each file being fetched, by its path in the store.
///
/// shortcut: a file fetched in part and never finished keeps its entry (a
/// few hundred bytes, no buffers) until the process ends; sweep idle ones
/// if roots ever touch millions of files.
static WHOLES: LazyLock<Mutex<HashMap<PathBuf, Arc<WholeHash>>>> = LazyLock::new(Mutex::default);

/// The WholeHash for fm at `path`, `None` if fm has no whole-file sha256 to
/// check.
pub(crate) fn whole_for(path: &Path, fm: &FileManifest) -> Option<Arc<WholeHash>> {
    if fm.sha256.is_empty() || fm.num_segments() == 0 {
        return None;
    }
    let mut m = lock(&WHOLES);
    if let Some(w) = m.get(path)
        && w.same(fm)
    {
        return Some(Arc::clone(w));
    }
    let w = Arc::new(WholeHash {
        path: path.to_path_buf(),
        size: fm.size,
        segment_size: fm.segment_size,
        sha256: fm.sha256.clone(),
        inner: Mutex::new(Inner {
            h: Sha256::new(),
            next: 0,
            epoch: 0,
            spec_range: None,
            writing: 0,
            hole: NO_HOLE,
            pending: BTreeMap::new(),
            calls: HashMap::new(),
            seq: 0,
        }),
    });
    m.insert(path.to_path_buf(), Arc::clone(&w));
    Some(w)
}

/// Removes `path`'s WholeHash and returns a sha256 of fm's first `from`
/// bytes, as they streamed in; `from` is 0 if none were hashed, or if a
/// run is writing to the file now.
pub(crate) fn take_whole(path: &Path, fm: &FileManifest) -> (Sha256, i64) {
    let w = lock(&WHOLES).remove(path);
    let Some(w) = w.filter(|w| w.same(fm)) else {
        return (Sha256::new(), 0);
    };
    let mut g = lock(&w.inner);
    let out = if g.writing > 0 {
        (Sha256::new(), 0) // a held segment is being written again.
    } else {
        let from = if g.next < fm.num_segments() {
            fm.segment_bounds(g.next).0
        } else {
            fm.size
        };
        (g.h.clone(), from)
    };
    // Gives back what it holds; runs still in flight end on it harmlessly.
    g.reset();
    out
}

impl WholeHash {
    fn same(&self, fm: &FileManifest) -> bool {
        self.size == fm.size && self.segment_size == fm.segment_size && self.sha256 == fm.sha256
    }

    /// Records that a fetch_file is fetching `runs` of the file, of which
    /// `done` marks those held when it started, until the returned guard is
    /// dropped. Runs that land ahead are kept only while the hash's next
    /// segment is among those some fetch_file is fetching.
    pub(crate) fn expect(self: &Arc<Self>, runs: &[[usize; 2]], done: &[bool]) -> Expecting {
        let mut g = lock(&self.inner);
        if g.next < done.len() && done[g.next] {
            // Held, and not hashed: from before a restart, say.
            g.hole = g.hole.min(g.next);
        }
        let id = g.seq;
        g.seq += 1;
        g.calls.insert(id, runs.to_vec());
        Expecting {
            w: Some((Arc::clone(self), id)),
        }
    }

    /// Starts a run of `n` segments from `first`, `length` bytes.
    pub(crate) fn begin(
        self: &Arc<Self>,
        first: usize,
        n: usize,
        length: i64,
        reorder: Option<&Arc<Reorder>>,
        stats: &Arc<Stats>,
    ) -> WholeRun {
        let mut g = lock(&self.inner);
        g.writing += 1;
        let mut r = WholeRun {
            w: Arc::clone(self),
            first,
            end: first + n,
            length,
            spec: false,
            epoch: 0,
            h: None,
            buf: None,
            stats: Arc::clone(stats),
            finished: false,
        };
        if first == g.next && g.spec_range.is_none() {
            g.spec_range = Some((first, first + n));
            r.spec = true;
            r.epoch = g.epoch;
            r.h = Some(g.h.clone());
        } else if first > g.next && first < g.hole {
            r.buf = reorder.and_then(|ro| ro.get(length));
        }
        r
    }
}

/// Ends a fetch_file's expectation of its runs (see [`WholeHash::expect`])
/// when dropped.
pub(crate) struct Expecting {
    w: Option<(Arc<WholeHash>, u64)>,
}

impl Expecting {
    /// Nothing to expect: a file with no whole-file hash.
    pub(crate) fn none() -> Expecting {
        Expecting { w: None }
    }
}

impl Drop for Expecting {
    fn drop(&mut self) {
        let Some((w, id)) = self.w.take() else {
            return;
        };
        let mut g = lock(&w.inner);
        g.calls.remove(&id);
        g.settle();
        if g.calls.is_empty() && g.writing == 0 && g.next == 0 && g.pending.is_empty() {
            let mut m = lock(&WHOLES);
            if m.get(&w.path).is_some_and(|x| Arc::ptr_eq(x, &w)) {
                m.remove(&w.path);
            }
        }
    }
}

impl Inner {
    /// Whether a fetch_file is fetching the hash's next segment.
    fn coming(&self) -> bool {
        self.calls.values().any(|runs| {
            let i = runs.partition_point(|r| r[1] <= self.next);
            i < runs.len() && runs[i][0] <= self.next
        })
    }

    fn overlaps_pending(&self, first: usize, end: usize) -> bool {
        self.pending
            .iter()
            .any(|(&qf, q)| qf < end && first < q.end)
    }

    /// Hashes the pending runs the hash has reached, then gives back those
    /// it cannot reach: past a hole, or all of them once nothing is
    /// fetching its next segment.
    fn settle(&mut self) {
        while let Some(q) = self.pending.remove(&self.next) {
            self.h.update(&q.buf.buf);
            self.next = q.end;
        }
        if self.next > self.hole {
            self.hole = NO_HOLE; // written again and hashed.
        }
        let coming = self.coming();
        let keys: Vec<usize> = self.pending.keys().copied().collect();
        for k in keys {
            if k < self.next {
                self.reset(); // a run it holds overlaps one it hashed.
                return;
            }
            if !coming || k > self.hole {
                self.pending.remove(&k);
                self.hole = self.hole.min(k);
            }
        }
    }

    /// Starts the hash over from the first byte.
    fn reset(&mut self) {
        self.pending.clear();
        self.h = Sha256::new();
        self.next = 0;
        self.hole = NO_HOLE;
        self.epoch += 1;
    }
}

/// One attempt at writing segments `first` to `end-1` to the file: it
/// streams into a clone of the hash when it starts where the hash stands,
/// else into a buffer while the Reorder has room, else nowhere. Dropping it
/// unfinished ends it as failed.
pub(crate) struct WholeRun {
    w: Arc<WholeHash>,
    first: usize,
    end: usize,
    length: i64,
    spec: bool,
    epoch: u64,
    h: Option<Sha256>,
    pub(crate) buf: Option<ReorderBuf>,
    stats: Arc<Stats>,
    finished: bool,
}

impl WholeRun {
    /// Takes bytes the run writes to the file, in order.
    pub(crate) fn write(&mut self, p: &[u8]) {
        if self.h.is_none() && self.buf.is_none() {
            return;
        }
        let t = Instant::now();
        if let Some(h) = &mut self.h {
            h.update(p);
        } else if let Some(b) = &mut self.buf
            && (b.buf.len() + p.len()) as i64 <= b.n
        {
            b.buf.extend_from_slice(p);
        }
        add_since(&self.stats.hash, t);
    }

    /// Ends the run: `ok` means every byte of it was written and its
    /// segments verified.
    pub(crate) fn done(mut self, ok: bool) {
        self.finish(ok);
    }

    fn finish(&mut self, ok: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        let t = Instant::now();
        let w = Arc::clone(&self.w);
        {
            let mut g = lock(&w.inner);
            g.writing -= 1;
            if self.spec {
                g.spec_range = None;
            }
            if self
                .buf
                .as_ref()
                .is_some_and(|b| b.buf.len() as i64 != self.length)
            {
                self.buf = None;
            }
            // Any run (even a failed one) may have written bytes to disk over
            // segments already hashed, buffered ahead, or currently being
            // hashed speculatively. Reset before branching on `ok` so
            // `finish_file` re-reads from disk rather than trusting stale hash
            // state.
            let overlaps_spec = g
                .spec_range
                .is_some_and(|(sf, se)| self.first < se && sf < self.end);
            if self.first < g.next || g.overlaps_pending(self.first, self.end) || overlaps_spec {
                g.reset();
            }
            if !ok {
                self.buf = None;
                g.settle();
            } else {
                if self.h.is_some() && self.epoch == g.epoch && self.first == g.next {
                    if let Some(h) = self.h.take() {
                        g.h = h;
                    }
                    g.next = self.end;
                } else if self.buf.is_some() && self.first == g.next {
                    if let Some(b) = self.buf.take() {
                        g.h.update(&b.buf);
                    }
                    g.next = self.end;
                } else if self.buf.is_some() && self.first < g.hole && g.coming() {
                    if let Some(buf) = self.buf.take() {
                        g.pending.insert(self.first, Kept { end: self.end, buf });
                    }
                } else {
                    self.buf = None;
                    g.hole = g.hole.min(self.first);
                }
                g.settle();
            }
        }
        add_since(&self.stats.hash, t);
    }
}

impl Drop for WholeRun {
    fn drop(&mut self) {
        self.finish(false);
    }
}
