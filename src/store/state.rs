//! Per-file download state of a revision: which segments are held and how
//! each was verified. Port of `state.go`.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Instant;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;

use super::checks::RangeCheck;
use super::json::{Pair, go_time, go_zero_time, nil_if_empty, null_default};
use super::manifest::{FileManifest, MAX_SEGMENTS_PER_FILE, Manifest};
use super::osx::lock;

/// Trust mode: the segment's sha256 matched the manifest. A segment of a
/// file whose manifest entry has segment hashes is always verified this
/// way.
pub const TRUST_MANIFEST: &str = "manifest";
/// Trust mode: a root fetched the segment from the model's origin (over
/// TLS) for a file it had no segment hashes for, and recorded its sha256.
pub const TRUST_ORIGIN: &str = "origin";
/// Trust mode: as [`TRUST_ORIGIN`], and every range a consumer supplied a
/// checksum for in the segment matched it.
pub const TRUST_REQUESTER: &str = "requester";

// Trust modes in memory, one byte per segment. The zero value is
// TRUST_MANIFEST, so a file verified whole needs none.
const T_MANIFEST: u8 = 0;
const T_ORIGIN: u8 = 1;
const T_REQUESTER: u8 = 2;

fn trust_code(t: &str) -> u8 {
    match t {
        "" | TRUST_MANIFEST => T_MANIFEST,
        TRUST_REQUESTER => T_REQUESTER,
        // TRUST_ORIGIN, or a mode this version does not know: the weakest
        // a held segment can have, never a stronger one than it was.
        _ => T_ORIGIN,
    }
}

fn trust_name(c: u8) -> &'static str {
    match c {
        T_ORIGIN => TRUST_ORIGIN,
        T_REQUESTER => TRUST_REQUESTER,
        _ => TRUST_MANIFEST,
    }
}

/// Download progress for one file within a revision: which segments have
/// been verified so far, and how.
///
/// On disk a file has `held`, the held segments as half-open index ranges.
/// A file of 64 MiB segments also has `segments_done`, one bool per
/// segment. A file of smaller segments ([`FileManifest::small`]) has only
/// `held`, keeps its segments' sha256 in a side file and its trust as
/// ranges, so a state file stays small however many segments a file has.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileState {
    /// The file's manifest path.
    pub path: String,
    /// Held whole and checked whole.
    pub complete: bool,
    /// `segments_done[i]` is true once segment i has been written and
    /// verified.
    pub segments_done: Vec<bool>,
    /// `segment_sha256[i]` is segment i's sha256, for a file of 64 MiB
    /// segments whose manifest entry has no segment hashes. Empty
    /// otherwise.
    pub segment_sha256: Vec<String>,
    /// `trust[i]` is how segment i was verified, a trust code. Empty, or a
    /// zero entry, means TRUST_MANIFEST.
    trust: Vec<u8>,
    /// The consumer checksums ([`RangeCheck::key`]) that matched the bytes
    /// held, so each is checked once.
    pub checked: Vec<String>,
    /// `used[c]` is when chunk c was last fetched or served, in Unix
    /// seconds; 0 if never recorded.
    pub used: Vec<i64>,
    /// Every segment was held and the whole file did not match its sha256,
    /// yet the segments matched the manifest's segment hashes. Nothing of
    /// the file is served while it is set.
    pub whole_failed: bool,
    /// Set for a file of segments smaller than a chunk; picks the encoding
    /// on disk.
    small: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// A FileState on disk.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct FileStateJson {
    #[serde(deserialize_with = "null_default")]
    path: String,
    #[serde(deserialize_with = "null_default")]
    complete: bool,
    /// Written for a file of 64 MiB segments only; `null` when it has no
    /// segments, as Go writes a nil slice. Read as absent when `null`.
    #[serde(skip_serializing_if = "Option::is_none")]
    segments_done: Option<Option<Vec<bool>>>,
    /// Every held segment, as half-open index ranges.
    #[serde(deserialize_with = "null_default")]
    held: Vec<Pair>,
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    segment_sha256: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trust: Option<Vec<String>>,
    #[serde(
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "null_default"
    )]
    trust_runs: BTreeMap<String, Vec<Pair>>,
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    checked: Vec<String>,
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    used: Vec<i64>,
    #[serde(skip_serializing_if = "is_false", deserialize_with = "null_default")]
    whole_failed: bool,
}

fn pairs(runs: &[[usize; 2]]) -> Vec<Pair> {
    runs.iter()
        .map(|r| Pair([r[0] as i64, r[1] as i64]))
        .collect()
}

impl Serialize for FileState {
    /// Writes the file as the store contract in docs/design.md has it.
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut j = FileStateJson {
            path: self.path.clone(),
            complete: self.complete,
            held: pairs(&runs(&self.segments_done)),
            segment_sha256: self.segment_sha256.clone(),
            checked: self.checked.clone(),
            used: self.used.clone(),
            whole_failed: self.whole_failed,
            ..FileStateJson::default()
        };
        if self.small {
            if !self.trust.is_empty() {
                for c in T_ORIGIN..=T_REQUESTER {
                    let mut out: Vec<[usize; 2]> = Vec::new();
                    for r in runs(&self.segments_done) {
                        for i in r[0]..r[1] {
                            if self.trust.get(i) == Some(&c) {
                                match out.last_mut() {
                                    Some(last) if last[1] == i => last[1] = i + 1,
                                    _ => out.push([i, i + 1]),
                                }
                            }
                        }
                    }
                    if !out.is_empty() {
                        j.trust_runs.insert(trust_name(c).to_string(), pairs(&out));
                    }
                }
            }
        } else {
            // Go saves a copy whose empty list is nil, which it writes as
            // null.
            j.segments_done =
                Some((!self.segments_done.is_empty()).then(|| self.segments_done.clone()));
            if !self.trust.is_empty() {
                j.trust = Some(
                    self.trust
                        .iter()
                        .map(|&c| {
                            if c == T_MANIFEST {
                                String::new()
                            } else {
                                trust_name(c).to_string()
                            }
                        })
                        .collect(),
                );
            }
        }
        j.serialize(s)
    }
}

impl<'de> Deserialize<'de> for FileState {
    /// Reads what [`Serialize`], or an older version, wrote.
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let j = FileStateJson::deserialize(d)?;
        let mut fs = FileState {
            path: j.path,
            complete: j.complete,
            segment_sha256: j.segment_sha256,
            checked: j.checked,
            used: j.used,
            whole_failed: j.whole_failed,
            ..FileState::default()
        };
        match j.segments_done.flatten() {
            Some(done) => fs.segments_done = done,
            None => {
                fs.small = true;
                fs.segments_done = from_runs(&j.held, 0);
            }
        }
        let n = fs.segments_done.len();
        if let Some(trust) = j.trust {
            fs.trust = vec![T_MANIFEST; n];
            for (i, t) in trust.iter().enumerate().take(n) {
                fs.trust[i] = trust_code(t);
            }
        }
        for (name, runs) in &j.trust_runs {
            let c = trust_code(name);
            if c == T_MANIFEST {
                continue;
            }
            if fs.trust.is_empty() {
                fs.trust = vec![T_MANIFEST; n];
            }
            for r in runs {
                let first = r.0[0].max(0);
                let end = r.0[1].min(n as i64);
                for i in first..end {
                    fs.trust[i as usize] = c;
                }
            }
        }
        Ok(fs)
    }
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

/// Unpacks half-open index ranges into one bool per segment, at least `n`
/// of them. Ranges that are not well formed, or past the most segments a
/// file may have, are left out.
fn from_runs(runs: &[Pair], n: usize) -> Vec<bool> {
    let ok = |r: &Pair| r.0[0] >= 0 && r.0[0] < r.0[1] && r.0[1] <= MAX_SEGMENTS_PER_FILE as i64;
    let n = runs
        .iter()
        .filter(|r| ok(r))
        .map(|r| r.0[1] as usize)
        .fold(n, usize::max);
    let mut done = vec![false; n];
    for r in runs.iter().filter(|r| ok(r)) {
        for d in &mut done[r.0[0] as usize..r.0[1] as usize] {
            *d = true;
        }
    }
    done
}

fn all_done(done: &[bool]) -> bool {
    done.iter().all(|d| *d)
}

impl FileState {
    /// State for the file at `path` holding the segments `segments_done`
    /// marks, every one verified against the manifest.
    pub fn new(path: impl Into<String>, segments_done: Vec<bool>) -> FileState {
        FileState {
            path: path.into(),
            segments_done,
            ..FileState::default()
        }
    }

    /// Whether `c` matched the held bytes before.
    pub fn has_checked(&self, c: &RangeCheck) -> bool {
        let k = c.key();
        self.checked.contains(&k)
    }

    /// How segment `i` was verified, or "" if it is not held.
    pub fn trust_of(&self, i: usize) -> &'static str {
        if !self.segments_done.get(i).copied().unwrap_or(false) {
            return "";
        }
        match self.trust.get(i) {
            Some(&c) => trust_name(c),
            None => TRUST_MANIFEST,
        }
    }

    /// The sha256 segment `i` must match: the manifest's when it has one,
    /// else the one recorded in the state when the segment was fetched. ""
    /// when there is neither; a file of small segments keeps what it
    /// recorded in a side file (see [`super::Store::segment_sums`]).
    pub fn segment_hash<'a>(&'a self, fm: &'a FileManifest, i: usize) -> &'a str {
        let list = if fm.hashed() {
            &fm.segment_sha256
        } else {
            &self.segment_sha256
        };
        list.get(i).map(String::as_str).unwrap_or("")
    }

    /// Resizes the per-segment lists to fm's segments, and the use times to
    /// fm's chunks, keeping what lines up.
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

    /// When chunk `c` was last fetched or served, in Unix seconds, or 0 if
    /// never recorded.
    pub fn last_used(&self, c: usize) -> i64 {
        self.used.get(c).copied().unwrap_or(0)
    }

    /// Completed bytes, for progress reporting.
    pub fn bytes_done(&self, fm: &FileManifest) -> i64 {
        runs(&self.segments_done)
            .iter()
            .map(|r| fm.segment_bounds(r[1] - 1).1 - fm.segment_bounds(r[0]).0)
            .sum()
    }

    /// The contiguous byte ranges that are safe to serve to a peer: runs
    /// of consecutive verified segments, one range each.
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

    /// Records segment `i`'s trust code, keeping state small for files
    /// whose every segment is TRUST_MANIFEST.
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

    /// Marks segment `i` not held, with its recorded hash and trust.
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

/// A half-open byte range `[start, end)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Range {
    /// First byte.
    pub start: i64,
    /// One past the last byte.
    pub end: i64,
}

impl Range {
    /// Whether `[start, end)` is fully inside the range.
    pub fn contains(&self, start: i64, end: i64) -> bool {
        start >= self.start && end <= self.end
    }
}

/// A per-path lock (see [`RevisionState::lock_file`]).
#[derive(Default)]
struct PathLock {
    held: Mutex<bool>,
    cv: Condvar,
}

/// Holds a file locked against other checks of its held bytes until it
/// is dropped.
pub struct FileLockGuard {
    lock: Arc<PathLock>,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        *lock(&self.lock.held) = false;
        self.lock.cv.notify_one();
    }
}

/// The fields a RevisionState's mutex guards.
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
    /// The state of the file at `path`, if any.
    fn find(&mut self, path: &str) -> Option<usize> {
        if let Some(&i) = self.index.get(path) {
            if self.files.get(i).is_some_and(|f| f.path == path) {
                return Some(i);
            }
        } else if self.index.len() == self.files.len() {
            return None;
        }
        // Files was changed directly: index it again.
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

/// What a RevisionState's save lock guards (see [`super::Store::save_state`]).
#[derive(Default)]
pub(crate) struct SaveCtl {
    /// When the last save succeeded.
    pub(crate) last_save: Option<Instant>,
    /// A save_state_soon save is to come.
    pub(crate) flush: bool,
    /// See [`RevisionState::close`].
    pub(crate) closed: bool,
}

/// The per-file download state for one model revision. Its methods are
/// safe for concurrent use; a node shares one RevisionState per revision
/// (behind an `Arc`) between everything that fetches into it.
pub struct RevisionState {
    /// The model.
    pub model: String,
    /// The revision.
    pub revision: String,
    inner: Mutex<Inner>,
    /// Serializes saves, so the newest wins.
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

/// A RevisionState on disk.
#[derive(Serialize, Deserialize)]
pub(crate) struct RevisionStateJson {
    #[serde(default, deserialize_with = "null_default")]
    pub(crate) model: String,
    #[serde(default, deserialize_with = "null_default")]
    pub(crate) revision: String,
    #[serde(
        default,
        serialize_with = "nil_if_empty",
        deserialize_with = "null_default"
    )]
    pub(crate) files: Vec<FileState>,
    #[serde(with = "go_time", default = "go_zero_time")]
    pub(crate) updated_at: OffsetDateTime,
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub(crate) last_source: String,
}

impl RevisionState {
    /// Empty state for every file in a manifest.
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

    /// A copy of every file's state.
    pub fn files(&self) -> Vec<FileState> {
        lock(&self.inner).files.clone()
    }

    /// The files' state, to change directly while no one else can see
    /// this RevisionState.
    pub fn files_mut(&mut self) -> &mut Vec<FileState> {
        let inner = self
            .inner
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        &mut inner.files
    }

    /// When the state was last saved (Go's zero time if never).
    pub fn updated_at(&self) -> OffsetDateTime {
        lock(&self.inner).updated_at.unwrap_or_else(go_zero_time)
    }

    /// The last source recorded, if any.
    pub fn last_source(&self) -> String {
        lock(&self.inner).last_source.clone()
    }

    /// Records the last source.
    pub fn set_last_source(&self, s: impl Into<String>) {
        lock(&self.inner).last_source = s.into();
    }

    /// Whether every file in the revision is complete.
    pub fn complete(&self) -> bool {
        let inner = lock(&self.inner);
        !inner.files.is_empty() && inner.files.iter().all(|f| f.complete)
    }

    /// Sums completed bytes across every file.
    pub fn bytes_done(&self, m: &Manifest) -> i64 {
        let inner = lock(&self.inner);
        inner
            .files
            .iter()
            .filter_map(|fs| m.find(&fs.path).map(|fm| fs.bytes_done(fm)))
            .sum()
    }

    /// A copy of the state of one file, or empty state if there is none
    /// yet.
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

    /// Calls `f` with the state of one file, or empty state if there is
    /// none yet, without copying it. `f` must not call this
    /// RevisionState's methods.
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

    /// Whether `[start, end)` of fm may be served: every segment it touches
    /// is held, and the file has not failed its whole-file check.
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

    /// Replaces (or inserts) the state for a file.
    pub fn set_file_state(&self, fs: FileState) {
        let mut inner = lock(&self.inner);
        inner.generation += 1;
        inner.set(fs);
    }

    /// A number that changes whenever what this holds may have: a caller
    /// can keep what it worked out from it until it does.
    /// Go's `Gen`.
    pub fn generation(&self) -> u64 {
        lock(&self.inner).generation
    }

    /// Applies `f` to fm's state, created and fitted to fm's segments,
    /// atomically.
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

    /// Whether fm is complete and not whole_failed, and how many times it
    /// has stopped being complete: the same count before and after a read
    /// of its bytes means none was found bad, and fetched again, meanwhile.
    pub fn whole(&self, fm: &FileManifest) -> (bool, u64) {
        let mut inner = lock(&self.inner);
        let ok = inner
            .find(&fm.path)
            .is_some_and(|i| inner.files[i].complete && !inner.files[i].whole_failed);
        (ok, inner.lost.get(&fm.path).copied().unwrap_or(0))
    }

    /// How held segment `i` of fm was verified, or "" if it is not held,
    /// without copying the file's state.
    pub fn segment_trust(&self, fm: &FileManifest, i: usize) -> &'static str {
        let mut inner = lock(&self.inner);
        match inner.find(&fm.path) {
            Some(k) => inner.files[k].trust_of(i),
            None => "",
        }
    }

    /// Records that fm failed its whole-file check with every segment
    /// still held.
    pub fn set_whole_failed(&self, fm: &FileManifest) {
        self.update(fm, |fs| fs.whole_failed = all_done(&fs.segments_done));
    }

    /// Records segment `i` of fm as held, verified by `trust`. `sum` is its
    /// sha256; it is kept in the state only for a file of 64 MiB segments
    /// whose manifest entry has no segment hashes. A file of smaller
    /// segments keeps it in a side file, which the caller writes first.
    pub fn mark_segment(&self, fm: &FileManifest, i: usize, sum: &str, trust: &str) {
        let now = unix_now();
        self.update(fm, |fs| {
            let Some(d) = fs.segments_done.get_mut(i) else {
                return;
            };
            *d = true;
            fs.touch(fm, fm.chunk_of(i), now);
            if !fm.hashed() && !fm.small() {
                // Kept whatever the trust: it is all a later copier or a
                // re-verify has to check this segment against.
                if fs.segment_sha256.is_empty() {
                    fs.segment_sha256 = vec![String::new(); fs.segments_done.len()];
                }
                fs.segment_sha256[i] = sum.to_string();
            }
            fs.set_trust(i, trust_code(trust));
        });
    }

    /// Records segments `first` to `last` of fm as used now, as when they
    /// are served. The time is kept in memory until the state is next
    /// saved.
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

    /// Locks the file at `path` against other checks of its held bytes: a
    /// whole-file check and a consumer checksum check of the same file must
    /// not interleave. It stays locked until the guard is dropped. Blocks;
    /// not for async code.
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

    /// Records that `c` matched the held bytes of fm.
    pub fn add_checked(&self, fm: &FileManifest, c: &RangeCheck) {
        self.update(fm, |fs| {
            if !fs.has_checked(c) {
                fs.checked.push(c.key());
            }
        });
    }

    /// Records segment `i` of fm as not held, and the file as not complete.
    /// Checks that matched are forgotten, as the bytes will change.
    pub fn drop_segment(&self, fm: &FileManifest, i: usize) {
        self.update(fm, |fs| {
            fs.complete = false;
            fs.whole_failed = false;
            fs.checked = Vec::new();
            fs.unhold(i);
        });
    }

    /// Records segment `i` of fm as not held because eviction removed it,
    /// not because it was bad: only the checks that cover it are forgotten.
    pub fn evict_segment(&self, fm: &FileManifest, i: usize) {
        self.evict_segments(fm, &[[i, i + 1]]);
    }

    /// [`RevisionState::evict_segment`] for each segment of `runs`,
    /// half-open index ranges, at once.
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

    /// Records how held segment `i` of fm was verified.
    pub fn set_trust(&self, fm: &FileManifest, i: usize, trust: &str) {
        self.update(fm, |fs| {
            if fs.segments_done.get(i).copied().unwrap_or(false) {
                fs.set_trust(i, trust_code(trust));
            }
        });
    }

    /// Marks fm complete: every segment held, and the whole file checked.
    ///
    /// A file whose manifest entry has no segment hashes was verified
    /// against the origin's whole-file sha256 by then, so its segments'
    /// trust becomes TRUST_MANIFEST. Returns false, changing nothing, if a
    /// segment was dropped since the caller looked.
    pub fn set_complete(&self, fm: &FileManifest) -> bool {
        let mut ok = false;
        self.update(fm, |fs| {
            if !all_done(&fs.segments_done) {
                return;
            }
            ok = true;
            fs.complete = true;
            if !fm.hashed() && !fm.sha256.is_empty() {
                fs.trust = Vec::new(); // every entry TRUST_MANIFEST
            }
        });
        ok
    }

    /// A copy to save, stamped now, and whether any file has small
    /// segments.
    pub(crate) fn snapshot(&self) -> (RevisionStateJson, bool) {
        lock(&self.inner).updated_at = Some(OffsetDateTime::now_utc());
        self.json_copy()
    }

    /// A copy as it is saved, and whether any file has small segments.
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

    /// Fits each file's state to its manifest entry (see `fit`), as when
    /// loaded.
    pub(crate) fn fit_to(&mut self, m: &Manifest) {
        for fs in self.files_mut() {
            if let Some(fm) = m.find(&fs.path) {
                fs.fit(fm);
            }
        }
    }

    /// Stops the state being saved again: a save `save_state_soon` has put
    /// off is dropped, and later saves do nothing. Its revision is about
    /// to be removed from the store.
    pub fn close(&self) {
        let mut ctl = lock(&self.save);
        ctl.closed = true;
        ctl.flush = false;
    }
}

/// Reads the offset and length of a check key, `"offset+length=..."`, as
/// Go's `fmt.Sscanf(k, "%d+%d=", ...)`.
fn parse_check_key(k: &str) -> Option<RangeCheck> {
    let (off, rest) = k.split_once('+')?;
    let (n, _) = rest.split_once('=')?;
    Some(RangeCheck {
        offset: off.parse().ok()?,
        length: n.parse().ok()?,
        xxh64: 0,
    })
}

fn unix_now() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}
