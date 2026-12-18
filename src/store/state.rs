//! Per-file download state of a revision: which segments are held and how
//! each was verified.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

use time::OffsetDateTime;

use super::checks::RangeCheck;
use super::json::{RevisionStateJson, go_zero_time};
use super::manifest::{FileManifest, Manifest};
use super::osx::lock;

/// Trust mode: the segment's SHA-256 matched the manifest.
pub const TRUST_MANIFEST: &str = "manifest";
/// Trust mode: a root fetched the segment from the model's origin over TLS for
/// a file with no manifest segment hashes, and recorded its SHA-256.
pub const TRUST_ORIGIN: &str = "origin";
/// Trust mode: as [`TRUST_ORIGIN`], and every consumer checksum covering the
/// segment matched.
pub const TRUST_REQUESTER: &str = "requester";
/// Trust mode: a root fetched and verified the segment over peer-to-peer
/// against the pinned info-hash and Merkle root.
pub const TRUST_P2P: &str = "p2p";

// Compact in-memory trust codes (one byte per segment).
pub(super) const T_MANIFEST: u8 = 0;
pub(super) const T_ORIGIN: u8 = 1;
pub(super) const T_REQUESTER: u8 = 2;
pub(super) const T_P2P: u8 = 3;

pub(super) fn trust_code(t: &str) -> u8 {
    match t {
        "" | TRUST_MANIFEST => T_MANIFEST,
        TRUST_REQUESTER => T_REQUESTER,
        TRUST_P2P => T_P2P,
        // TRUST_ORIGIN, or an unrecognized future mode: weakest trust level.
        _ => T_ORIGIN,
    }
}

pub(super) fn trust_name(c: u8) -> &'static str {
    match c {
        T_ORIGIN => TRUST_ORIGIN,
        T_REQUESTER => TRUST_REQUESTER,
        T_P2P => TRUST_P2P,
        _ => TRUST_MANIFEST,
    }
}

/// Download progress for one file within a revision: which segments have been
/// verified so far, and how.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileState {
    /// Manifest-relative path of the file.
    pub path: String,
    /// Held whole and verified against its whole-file SHA-256.
    pub complete: bool,
    /// `segments_done[i]` is true once segment `i` has been written and verified.
    pub segments_done: Vec<bool>,
    /// Per-segment SHA-256 for 64 MiB-segment files whose manifest lacks segment hashes.
    pub segment_sha256: Vec<String>,
    /// Compact per-segment trust codes; empty means every segment is `TRUST_MANIFEST`.
    pub(super) trust: Vec<u8>,
    /// Consumer checksum keys ([`RangeCheck::key`]) that matched the held bytes.
    pub checked: Vec<String>,
    /// Last fetched/served Unix timestamp per chunk; 0 if never recorded.
    pub used: Vec<i64>,
    /// True when every segment is held yet the whole-file check failed. Nothing
    /// of the file is served while set.
    pub whole_failed: bool,
    /// True for files whose segment size is smaller than a chunk; selects compact on-disk encoding.
    pub(super) small: bool,
}

/// Packs `done` into half-open index ranges of held segments.
pub fn runs(done: &[bool]) -> Vec<[usize; 2]> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < done.len() {
        if !done[i] {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < done.len() && done[j] {
            j += 1;
        }
        out.push([i, j]);
        i = j + 1;
    }
    out
}

fn all_done(done: &[bool]) -> bool {
    done.iter().all(|d| *d)
}

impl FileState {
    /// State for the file at `path` holding the segments marked in `segments_done`.
    pub fn new(path: impl Into<String>, segments_done: Vec<bool>) -> FileState {
        FileState {
            path: path.into(),
            segments_done,
            ..FileState::default()
        }
    }

    /// Whether `c` previously matched the held bytes.
    pub fn has_checked(&self, c: &RangeCheck) -> bool {
        let k = c.key();
        self.checked.contains(&k)
    }

    /// Trust mode for held segment `i`, or `""` if not held.
    pub fn trust_of(&self, i: usize) -> &'static str {
        if !self.segments_done.get(i).copied().unwrap_or(false) {
            return "";
        }
        match self.trust.get(i) {
            Some(&c) => trust_name(c),
            None => TRUST_MANIFEST,
        }
    }

    /// SHA-256 segment `i` must match: the manifest's when present, otherwise
    /// the hash recorded in state. Small-segment files store hashes in a side file.
    pub fn segment_hash<'a>(&'a self, fm: &'a FileManifest, i: usize) -> &'a str {
        let list = if fm.hashed() {
            &fm.segment_sha256
        } else {
            &self.segment_sha256
        };
        list.get(i).map(String::as_str).unwrap_or("")
    }

    /// Resizes per-segment lists to `fm`'s segment count and use times to its chunk count.
    fn fit(&mut self, fm: &FileManifest) {
        let n = fm.num_segments();
        self.small = fm.small();
        if self.segments_done.len() != n {
            self.segments_done.resize(n, false);
        }
        if !self.segment_sha256.is_empty() && self.segment_sha256.len() != n {
            self.segment_sha256.resize(n, String::new());
        }
        if !self.trust.is_empty() && self.trust.len() != n {
            self.trust.resize(n, T_MANIFEST);
        }
        let c = fm.num_chunks();
        if !self.used.is_empty() && self.used.len() != c {
            self.used.resize(c, 0);
        }
    }

    /// Last fetched or served Unix timestamp for chunk `c`, or 0 if unset.
    pub fn last_used(&self, c: usize) -> i64 {
        self.used.get(c).copied().unwrap_or(0)
    }

    /// Completed bytes across held segments.
    pub fn bytes_done(&self, fm: &FileManifest) -> i64 {
        runs(&self.segments_done)
            .iter()
            .map(|r| fm.segment_bounds(r[1] - 1).1 - fm.segment_bounds(r[0]).0)
            .sum()
    }

    /// Contiguous byte ranges safe to serve to peers.
    pub fn ready_ranges(&self, fm: &FileManifest) -> Vec<Range> {
        if self.whole_failed {
            return Vec::new();
        }
        runs(&self.segments_done)
            .iter()
            .map(|r| Range {
                start: fm.segment_bounds(r[0]).0,
                end: fm.segment_bounds(r[1] - 1).1,
            })
            .collect()
    }

    fn set_trust(&mut self, i: usize, c: u8) {
        if c == T_MANIFEST && self.trust.is_empty() {
            return;
        }
        if self.trust.is_empty() {
            self.trust = vec![T_MANIFEST; self.segments_done.len()];
        }
        if let Some(t) = self.trust.get_mut(i) {
            *t = c;
        }
    }

    fn touch(&mut self, fm: &FileManifest, c: usize, now: i64) {
        if self.used.is_empty() {
            self.used = vec![0; fm.num_chunks()];
        }
        if let Some(u) = self.used.get_mut(c) {
            *u = now;
        }
    }

    /// Marks segment `i` not held and clears its recorded hash and trust.
    fn unhold(&mut self, i: usize) {
        if let Some(d) = self.segments_done.get_mut(i) {
            *d = false;
        }
        if let Some(h) = self.segment_sha256.get_mut(i) {
            h.clear();
        }
        if let Some(t) = self.trust.get_mut(i) {
            *t = T_MANIFEST;
        }
    }
}

/// Half-open byte range `[start, end)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Range {
    /// First byte.
    pub start: i64,
    /// One past the last byte.
    pub end: i64,
}

impl Range {
    /// Whether `[start, end)` lies entirely within this range.
    pub fn contains(&self, start: i64, end: i64) -> bool {
        start >= self.start && end <= self.end
    }
}

/// Per-path lock for [`RevisionState::lock_file`].
#[derive(Default)]
struct PathLock {
    held: Mutex<bool>,
    cv: Condvar,
}

/// Guard holding a per-file verification lock until dropped.
pub struct FileLockGuard {
    lock: Arc<PathLock>,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        *lock(&self.lock.held) = false;
        self.lock.cv.notify_one();
    }
}

#[derive(Default)]
struct Inner {
    files: Vec<FileState>,
    index: HashMap<String, usize>,
    locks: HashMap<String, Arc<PathLock>>,
    generation: u64,
    lost: HashMap<String, u64>,
    updated_at: Option<OffsetDateTime>,
    last_source: String,
}

impl Inner {
    fn find(&mut self, path: &str) -> Option<usize> {
        if let Some(&i) = self.index.get(path) {
            if self.files.get(i).is_some_and(|f| f.path == path) {
                return Some(i);
            }
        } else if self.index.len() == self.files.len() {
            return None;
        }
        self.index = self
            .files
            .iter()
            .enumerate()
            .map(|(i, f)| (f.path.clone(), i))
            .collect();
        self.index.get(path).copied()
    }

    fn set(&mut self, fs: FileState) {
        match self.find(&fs.path) {
            Some(i) => self.files[i] = fs,
            None => {
                self.files.push(fs);
                self.index.clear();
            }
        }
    }
}

/// Coordinates debounced and synchronous state saves for one revision.
#[derive(Default)]
pub(crate) struct SaveCtl {
    /// When the last save succeeded.
    pub(crate) last_save: Option<Instant>,
    /// Whether a deferred `save_state_soon` flush is pending.
    pub(crate) flush: bool,
    /// Set by [`RevisionState::close`] before removing the revision.
    pub(crate) closed: bool,
}

/// Thread-safe download state for one model revision.
pub struct RevisionState {
    /// Model name.
    pub model: String,
    /// Revision name.
    pub revision: String,
    inner: Mutex<Inner>,
    /// Serializes on-disk saves so newer snapshots win.
    pub(crate) save: Mutex<SaveCtl>,
}

impl std::fmt::Debug for RevisionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RevisionState")
            .field("model", &self.model)
            .field("revision", &self.revision)
            .field("files", &lock(&self.inner).files)
            .finish()
    }
}

impl RevisionState {
    /// Creates empty state for every file in `m`.
    pub fn new(m: &Manifest) -> RevisionState {
        let files = m
            .files
            .iter()
            .map(|f| FileState {
                path: f.path.clone(),
                segments_done: vec![false; f.num_segments()],
                small: f.small(),
                ..FileState::default()
            })
            .collect();
        RevisionState::from_parts(
            m.model.clone(),
            m.revision.clone(),
            files,
            None,
            String::new(),
        )
    }

    fn from_parts(
        model: String,
        revision: String,
        files: Vec<FileState>,
        updated_at: Option<OffsetDateTime>,
        last_source: String,
    ) -> RevisionState {
        RevisionState {
            model,
            revision,
            inner: Mutex::new(Inner {
                files,
                updated_at,
                last_source,
                ..Inner::default()
            }),
            save: Mutex::new(SaveCtl::default()),
        }
    }

    pub(crate) fn from_json(j: RevisionStateJson) -> RevisionState {
        RevisionState::from_parts(
            j.model,
            j.revision,
            j.files,
            Some(j.updated_at),
            j.last_source,
        )
    }

    /// Snapshot copy of every file's state.
    pub fn files(&self) -> Vec<FileState> {
        lock(&self.inner).files.clone()
    }

    /// Mutable access to the file state list when uniquely owned.
    pub fn files_mut(&mut self) -> &mut Vec<FileState> {
        let inner = self
            .inner
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        &mut inner.files
    }

    /// Timestamp of the last save (zero time if never saved).
    pub fn updated_at(&self) -> OffsetDateTime {
        lock(&self.inner).updated_at.unwrap_or_else(go_zero_time)
    }

    /// Last source recorded for this revision.
    pub fn last_source(&self) -> String {
        lock(&self.inner).last_source.clone()
    }

    /// Updates the last source recorded for this revision.
    pub fn set_last_source(&self, s: impl Into<String>) {
        lock(&self.inner).last_source = s.into();
    }

    /// Whether every file in the revision is complete.
    pub fn complete(&self) -> bool {
        let inner = lock(&self.inner);
        !inner.files.is_empty() && inner.files.iter().all(|f| f.complete)
    }

    /// Sums completed bytes across every file in `m`.
    pub fn bytes_done(&self, m: &Manifest) -> i64 {
        let inner = lock(&self.inner);
        inner
            .files
            .iter()
            .filter_map(|fs| m.find(&fs.path).map(|fm| fs.bytes_done(fm)))
            .sum()
    }

    /// Copy of one file's state, or empty state if absent.
    pub fn file_state(&self, fm: &FileManifest) -> FileState {
        let mut inner = lock(&self.inner);
        match inner.find(&fm.path) {
            Some(i) => inner.files[i].clone(),
            None => FileState {
                path: fm.path.clone(),
                segments_done: vec![false; fm.num_segments()],
                small: fm.small(),
                ..FileState::default()
            },
        }
    }

    /// Invokes `f` with a shared reference to `fm`'s state without cloning it.
    /// `f` must not call methods on this [`RevisionState`].
    pub fn view<R>(&self, fm: &FileManifest, f: impl FnOnce(&FileState) -> R) -> R {
        let mut inner = lock(&self.inner);
        match inner.find(&fm.path) {
            Some(i) => f(&inner.files[i]),
            None => f(&FileState {
                path: fm.path.clone(),
                small: fm.small(),
                ..FileState::default()
            }),
        }
    }

    /// Whether `[start, end)` of `fm` is verified and safe to serve.
    pub fn range_ready(&self, fm: &FileManifest, start: i64, end: i64) -> bool {
        if start < 0 || end > fm.size || start >= end {
            return false;
        }
        self.view(fm, |fs| {
            !fs.whole_failed
                && (fm.segment_index(start)..=fm.segment_index(end - 1))
                    .all(|i| fs.segments_done.get(i).copied().unwrap_or(false))
        })
    }

    /// Replaces or inserts the state for a file, incrementing `lost` if a
    /// previously complete file transitions to incomplete.
    pub fn set_file_state(&self, fs: FileState) {
        let mut inner = lock(&self.inner);
        inner.generation += 1;
        let path = fs.path.clone();
        let was = inner.find(&path).is_some_and(|i| inner.files[i].complete);
        let now = fs.complete;
        inner.set(fs);
        if was && !now {
            *inner.lost.entry(path).or_insert(0) += 1;
        }
    }

    /// Monotonic counter incremented on every state mutation.
    pub fn generation(&self) -> u64 {
        lock(&self.inner).generation
    }

    /// Atomically updates `fm`'s state after fitting it to `fm`.
    pub(crate) fn update(&self, fm: &FileManifest, f: impl FnOnce(&mut FileState)) {
        let mut inner = lock(&self.inner);
        inner.generation += 1;
        let i = match inner.find(&fm.path) {
            Some(i) => i,
            None => {
                inner.files.push(FileState {
                    path: fm.path.clone(),
                    ..FileState::default()
                });
                inner.index.clear();
                inner.files.len() - 1
            }
        };
        let (was, now) = {
            let fs = &mut inner.files[i];
            fs.fit(fm);
            let was = fs.complete;
            f(fs);
            (was, fs.complete)
        };
        if was && !now {
            *inner.lost.entry(fm.path.clone()).or_insert(0) += 1;
        }
    }

    /// Returns whether `fm` is complete (and not `whole_failed`) together with
    /// the count of times it has transitioned from complete to incomplete.
    pub fn whole(&self, fm: &FileManifest) -> (bool, u64) {
        let mut inner = lock(&self.inner);
        let ok = inner
            .find(&fm.path)
            .is_some_and(|i| inner.files[i].complete && !inner.files[i].whole_failed);
        (ok, inner.lost.get(&fm.path).copied().unwrap_or(0))
    }

    /// Trust mode for segment `i` of `fm`, or `""` if not held.
    pub fn segment_trust(&self, fm: &FileManifest, i: usize) -> &'static str {
        let mut inner = lock(&self.inner);
        match inner.find(&fm.path) {
            Some(k) => inner.files[k].trust_of(i),
            None => "",
        }
    }

    /// Marks `fm` as having failed its whole-file check while every segment is held.
    pub fn set_whole_failed(&self, fm: &FileManifest) {
        self.update(fm, |fs| fs.whole_failed = all_done(&fs.segments_done));
    }

    /// Marks segment `i` of `fm` as held and verified with `trust` and optional `sum`.
    pub fn mark_segment(&self, fm: &FileManifest, i: usize, sum: &str, trust: &str) {
        let now = unix_now();
        self.update(fm, |fs| {
            let Some(d) = fs.segments_done.get_mut(i) else {
                return;
            };
            *d = true;
            fs.touch(fm, fm.chunk_of(i), now);
            if !fm.hashed() && !fm.small() {
                if fs.segment_sha256.is_empty() {
                    fs.segment_sha256 = vec![String::new(); fs.segments_done.len()];
                }
                fs.segment_sha256[i] = sum.to_string();
            }
            fs.set_trust(i, trust_code(trust));
        });
    }

    /// Records segments `first..=last` of `fm` as recently used.
    pub fn touch(&self, fm: &FileManifest, first: usize, last: usize) {
        let now = unix_now();
        let n = fm.num_segments();
        if n == 0 {
            return;
        }
        let last = last.min(n - 1);
        if first > last {
            return;
        }
        self.update(fm, |fs| {
            for c in fm.chunk_of(first)..=fm.chunk_of(last) {
                fs.touch(fm, c, now);
            }
        });
    }

    /// Acquires a blocking per-file lock serializing whole-file and consumer
    /// checksum verifications on `path`.
    pub fn lock_file(&self, path: &str) -> FileLockGuard {
        let l = {
            let mut inner = lock(&self.inner);
            Arc::clone(inner.locks.entry(path.to_string()).or_default())
        };
        {
            let mut held = lock(&l.held);
            while *held {
                held =
                    l.cv.wait(held)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            *held = true;
        }
        FileLockGuard { lock: l }
    }

    /// Records that consumer checksum `c` matched the held bytes of `fm`.
    pub fn add_checked(&self, fm: &FileManifest, c: &RangeCheck) {
        self.update(fm, |fs| {
            if !fs.has_checked(c) {
                fs.checked.push(c.key());
            }
        });
    }

    /// Drops segment `i` of `fm` due to verification failure and clears all
    /// cached consumer checks for the file.
    pub fn drop_segment(&self, fm: &FileManifest, i: usize) {
        self.update(fm, |fs| {
            fs.complete = false;
            fs.whole_failed = false;
            fs.checked = Vec::new();
            fs.unhold(i);
        });
    }

    /// Evicts segment `i` of `fm`, dropping only consumer checks overlapping it.
    pub fn evict_segment(&self, fm: &FileManifest, i: usize) {
        self.evict_segments(fm, &[[i, i + 1]]);
    }

    /// Evicts every segment in `runs`, dropping overlapping consumer checks.
    pub fn evict_segments(&self, fm: &FileManifest, runs: &[[usize; 2]]) {
        self.update(fm, |fs| {
            let mut gone = Vec::new();
            for r in runs {
                let (first, end) = (r[0], r[1].min(fs.segments_done.len()));
                if first >= end {
                    continue;
                }
                for i in first..end {
                    fs.complete = false;
                    fs.unhold(i);
                }
                gone.push(Range {
                    start: fm.segment_bounds(first).0,
                    end: fm.segment_bounds(end - 1).1,
                });
            }
            fs.checked.retain(|k| match parse_check_key(k) {
                Some(c) => !gone.iter().any(|r| c.overlaps(r.start, r.end)),
                None => true,
            });
        });
    }

    /// Updates the trust mode of held segment `i` of `fm`.
    pub fn set_trust(&self, fm: &FileManifest, i: usize, trust: &str) {
        self.update(fm, |fs| {
            if fs.segments_done.get(i).copied().unwrap_or(false) {
                fs.set_trust(i, trust_code(trust));
            }
        });
    }

    /// Marks `fm` complete if every segment is still held; returns false otherwise.
    pub fn set_complete(&self, fm: &FileManifest) -> bool {
        let mut ok = false;
        self.update(fm, |fs| {
            if !all_done(&fs.segments_done) {
                return;
            }
            ok = true;
            fs.complete = true;
            if !fm.hashed() && (!fm.sha256.is_empty() || !fm.pieces_root.is_empty()) {
                fs.trust = Vec::new();
            }
        });
        ok
    }

    /// Stamps `updated_at` with now and returns an on-disk snapshot.
    pub(crate) fn snapshot(&self) -> (RevisionStateJson, bool) {
        lock(&self.inner).updated_at = Some(OffsetDateTime::now_utc());
        self.json_copy()
    }

    /// Returns an on-disk snapshot without modifying `updated_at`.
    pub(crate) fn json_copy(&self) -> (RevisionStateJson, bool) {
        let inner = lock(&self.inner);
        let small = inner.files.iter().any(|f| f.small);
        let snap = RevisionStateJson {
            model: self.model.clone(),
            revision: self.revision.clone(),
            files: inner.files.clone(),
            updated_at: inner.updated_at.unwrap_or_else(go_zero_time),
            last_source: inner.last_source.clone(),
        };
        (snap, small)
    }

    /// Fits each file's state to its corresponding manifest entry.
    pub(crate) fn fit_to(&mut self, m: &Manifest) {
        for fs in self.files_mut() {
            if let Some(fm) = m.find(&fs.path) {
                fs.fit(fm);
            }
        }
    }

    /// Cancels any pending deferred save and disables future saves for this
    /// revision prior to removal.
    pub fn close(&self) {
        let mut ctl = lock(&self.save);
        ctl.closed = true;
        ctl.flush = false;
    }
}

/// Parses and validates the byte range of a check key `"offset+length=..."`.
fn parse_check_key(k: &str) -> Option<RangeCheck> {
    let (off, rest) = k.split_once('+')?;
    let (n, _) = rest.split_once('=')?;
    let offset: i64 = off.parse().ok()?;
    let length: i64 = n.parse().ok()?;
    if offset < 0 || length <= 0 || offset.checked_add(length).is_none() {
        return None;
    }
    Some(RangeCheck {
        offset,
        length,
        xxh64: 0,
    })
}

fn unix_now() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}
