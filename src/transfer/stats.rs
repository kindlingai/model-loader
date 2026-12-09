//! Where segment transfers spend their time, and the per-segment hasher.
//! Port of `stats.go`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::store::{FileManifest, SHA256_SIZE};

/// Adds up where segment transfers spend their time, so an operator can
/// see which stage holds a slot (kindlingai/model-loader#49). Its default
/// is ready to use, and it is safe for concurrent use.
#[derive(Debug, Default)]
pub struct Stats {
    pub(crate) transfers: AtomicI64,
    pub(crate) bytes: AtomicI64,
    // Nanoseconds.
    pub(crate) wait: AtomicI64,
    pub(crate) read: AtomicI64,
    pub(crate) write: AtomicI64,
    pub(crate) hash: AtomicI64,
    pub(crate) sync: AtomicI64,
    pub(crate) save: AtomicI64,
}

/// What a [`Stats`] added up since the last [`Stats::take`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatsSnapshot {
    /// How many segment transfers (runs) were made.
    pub transfers: i64,
    /// How many bytes they read from their sources.
    pub bytes: i64,
    /// Time spent waiting for a transfer slot.
    pub wait: Duration,
    /// Time spent reading from sources.
    pub read: Duration,
    /// Time spent writing to the store.
    pub write: Duration,
    /// Time spent hashing.
    pub hash: Duration,
    /// Time spent syncing and dropping from page cache, after the slot
    /// was given back.
    pub sync: Duration,
    /// Time spent marking segments held and saving state.
    pub save: Duration,
}

/// Adds the time since `t` to `v`, in nanoseconds.
pub(crate) fn add_since(v: &AtomicI64, t: Instant) {
    let ns = i64::try_from(t.elapsed().as_nanos()).unwrap_or(i64::MAX);
    v.fetch_add(ns, Ordering::Relaxed);
}

impl Stats {
    /// Returns what `self` added up and starts it from zero.
    pub fn take(&self) -> StatsSnapshot {
        let d = |v: &AtomicI64| Duration::from_nanos(v.swap(0, Ordering::Relaxed).max(0) as u64);
        StatsSnapshot {
            transfers: self.transfers.swap(0, Ordering::Relaxed),
            bytes: self.bytes.swap(0, Ordering::Relaxed),
            wait: d(&self.wait),
            read: d(&self.read),
            write: d(&self.write),
            hash: d(&self.hash),
            sync: d(&self.sync),
            save: d(&self.save),
        }
    }
}

/// A file manifest with only what segment bounds need, cheap to clone.
pub(crate) fn shape(fm: &FileManifest) -> FileManifest {
    FileManifest {
        size: fm.size,
        segment_size: fm.segment_size,
        ..FileManifest::default()
    }
}

/// Hashes the bytes written to it as segments `first` to `first+n-1` of a
/// file, in order: one sha256 per segment in `sums` once each is written
/// whole.
pub(crate) struct SegmentHasher {
    fm: FileManifest,
    /// Offset in the file of the next byte.
    pos: i64,
    /// The segment being hashed.
    next: usize,
    last: usize,
    h: Sha256,
    sums: Vec<[u8; SHA256_SIZE]>,
    stats: Arc<Stats>,
}

impl SegmentHasher {
    pub(crate) fn new(fm: &FileManifest, first: usize, n: usize, stats: &Arc<Stats>) -> Self {
        let (start, _) = fm.segment_bounds(first);
        stats.transfers.fetch_add(1, Ordering::Relaxed);
        SegmentHasher {
            fm: shape(fm),
            pos: start,
            next: first,
            last: first + n - 1,
            h: Sha256::new(),
            sums: Vec::new(),
            stats: Arc::clone(stats),
        }
    }

    /// Hashes `p`. Bytes past the last segment are taken without hashing:
    /// the caller's limit keeps that from happening.
    pub(crate) fn write(&mut self, mut p: &[u8]) {
        let t = Instant::now();
        while !p.is_empty() && self.next <= self.last {
            let (_, end) = self.fm.segment_bounds(self.next);
            let k = (p.len() as i64).min(end - self.pos) as usize;
            self.h.update(&p[..k]);
            self.pos += k as i64;
            p = &p[k..];
            if self.pos == end {
                self.sums.push(self.h.finalize_reset().into());
                self.next += 1;
            }
        }
        add_since(&self.stats.hash, t);
    }

    /// The sha256 of every segment, once all were written whole; `None` if
    /// one was not. A segment of no bytes is whole with none written.
    pub(crate) fn done(&mut self) -> Option<Vec<[u8; SHA256_SIZE]>> {
        while self.next <= self.last {
            let (_, end) = self.fm.segment_bounds(self.next);
            if self.pos != end {
                return None;
            }
            self.sums.push(self.h.finalize_reset().into());
            self.next += 1;
        }
        Some(std::mem::take(&mut self.sums))
    }
}
