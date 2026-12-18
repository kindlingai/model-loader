//! Local on-disk content store: materialized model files, manifests, per-file
//! download state, and side-file segment hashes.
//!
//! Layout under `<root>`:
//!
//! ```text
//! <root>/manifests/<model>/<revision>.json
//! <root>/models/<model>/<revision>/<relative-path>
//! <root>/state/<model>/<revision>.json
//! <root>/hashes/<model>/<revision>.d/<relative-path>.sha256
//! ```

mod checks;
mod disk;
mod json;
mod manifest;
mod merkle;
mod osx;
mod punch;
mod state;
mod uncache;

#[cfg(test)]
mod disk_test;
#[cfg(test)]
mod interop_test;
#[cfg(test)]
mod small_test;
#[cfg(test)]
mod store_test;
#[cfg(test)]
pub(crate) mod testutil;
#[cfg(all(test, target_os = "linux"))]
mod uncache_linux_test;

pub use checks::{
    CheckFailed, ERR_CHECK_FAILED, RangeCheck, check_range, format_checks, parse_checks,
};
pub use disk::{RevisionRef, parse_budget, parse_bytes, parse_min_free};
pub use json::{format_rfc3339_nano, to_go_json};
pub use manifest::{
    DEFAULT_SEGMENT_SIZE, FileManifest, HashInput, MAX_SEGMENT_SIZE, MIN_SEGMENT_SIZE, Manifest,
    chunk_size, hash_file, set_chunk_size,
};
pub use merkle::{MERKLE_BLOCK_SIZE, fold_merkle_tree, merkle_root_bytes, merkle_root_file};
pub use osx::PathError;
pub use state::{
    FileLockGuard, FileState, Range, RevisionState, TRUST_MANIFEST, TRUST_ORIGIN, TRUST_P2P,
    TRUST_REQUESTER, runs,
};
pub use uncache::uncache;

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use json::RevisionStateJson;
use manifest::{hash_buf, marshal_json_atomic, unmarshal_json_file, write_json_atomic};
pub(crate) use osx::FileAt;
use osx::{Flags, lock};
use state::SaveCtl;

/// Size of a SHA-256 digest in bytes.
pub const SHA256_SIZE: usize = 32;

/// Local content store rooted at a directory. Cloning is cheap and shares
/// failed-save tracking across handles.
#[derive(Clone, Debug)]
pub struct Store {
    root: Arc<str>,
    /// State paths whose last save failed.
    unsaved: Arc<Mutex<HashSet<String>>>,
    #[cfg(test)]
    fail_state_write: Arc<std::sync::atomic::AtomicBool>,
}

/// Coalescing interval for [`Store::save_state_soon`].
pub const STATE_SAVE_EVERY: Duration = Duration::from_secs(1);

struct FlushEntry {
    due: Instant,
    seq: u64,
    store: Store,
    rs: Arc<RevisionState>,
}

struct PendingFlush(FlushEntry);

impl PartialEq for PendingFlush {
    fn eq(&self, other: &Self) -> bool {
        (self.0.due, self.0.seq) == (other.0.due, other.0.seq)
    }
}

impl Eq for PendingFlush {}

impl PartialOrd for PendingFlush {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PendingFlush {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order so BinaryHeap pops the earliest deadline first.
        (other.0.due, other.0.seq).cmp(&(self.0.due, self.0.seq))
    }
}

/// Single shared background flusher thread for deferred [`Store::save_state_soon`]
/// writes across all revisions.
struct StateFlusher {
    queue: Mutex<(BinaryHeap<PendingFlush>, u64)>,
    cv: Condvar,
}

impl StateFlusher {
    fn global() -> &'static StateFlusher {
        static FLUSHER: OnceLock<StateFlusher> = OnceLock::new();
        FLUSHER.get_or_init(|| StateFlusher {
            queue: Mutex::new((BinaryHeap::new(), 0)),
            cv: Condvar::new(),
        })
    }

    fn ensure_started(&'static self) -> bool {
        static STARTED: OnceLock<bool> = OnceLock::new();
        *STARTED.get_or_init(|| {
            std::thread::Builder::new()
                .name("store-flush".into())
                .spawn(move || self.run())
                .is_ok()
        })
    }

    fn schedule(&'static self, due: Instant, store: Store, rs: Arc<RevisionState>) -> bool {
        if !self.ensure_started() {
            return false;
        }
        let mut q = lock(&self.queue);
        let seq = q.1;
        q.1 = seq.wrapping_add(1);
        q.0.push(PendingFlush(FlushEntry {
            due,
            seq,
            store,
            rs,
        }));
        self.cv.notify_one();
        true
    }

    fn run(&self) {
        let mut q = lock(&self.queue);
        loop {
            let Some(next) = q.0.peek() else {
                q = self
                    .cv
                    .wait(q)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                continue;
            };
            let now = Instant::now();
            if now < next.0.due {
                let wait = next.0.due - now;
                let (guard, _) = self
                    .cv
                    .wait_timeout(q, wait)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                q = guard;
                continue;
            }
            let Some(PendingFlush(entry)) = q.0.pop() else {
                continue;
            };
            drop(q);
            let mut ctl = lock(&entry.rs.save);
            if ctl.flush && !ctl.closed {
                ctl.flush = false;
                let _ = entry.store.save_locked(&entry.rs, &mut ctl);
            }
            drop(ctl);
            q = lock(&self.queue);
        }
    }
}

fn valid_rel_segments(p: &str) -> bool {
    !p.is_empty()
        && !p.starts_with('/')
        && !p.ends_with('/')
        && !p.contains(['\\', '\0'])
        && p.split('/')
            .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
        && osx::clean(p) == p
}

impl Store {
    /// Reports whether `model` is a safe single path segment for a model name.
    pub fn valid_model(model: &str) -> bool {
        !model.is_empty() && model != "." && model != ".." && !model.contains(['/', '\\', '\0'])
    }

    /// Reports whether `revision` is a clean relative slash-separated revision
    /// identifier (allowing nested refs like `refs/pr/1`).
    pub fn valid_revision(revision: &str) -> bool {
        valid_rel_segments(revision)
    }

    /// Reports whether `rel_path` is a clean relative file path inside a revision.
    pub fn valid_rel_path(rel_path: &str) -> bool {
        valid_rel_segments(rel_path)
    }

    /// Prepares a store rooted at `dir`, creating required subdirectories if needed.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Store> {
        let root = osx::clean(&dir.as_ref().to_string_lossy());
        for sub in ["manifests", "models", "state"] {
            osx::mkdir_all(&osx::join(&[&root, sub])).map_err(|e| osx::wrap("open store", e))?;
        }
        Ok(Self::at(root))
    }

    pub(crate) fn seed(dir: &Path) -> Self {
        Self::at(osx::clean(&dir.to_string_lossy()))
    }

    fn at(root: String) -> Self {
        Store {
            root: root.into(),
            unsaved: Arc::default(),
            #[cfg(test)]
            fail_state_write: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub(crate) fn read_file(&self, m: &Manifest, path: &str) -> io::Result<File> {
        osx::open_read(&self.checked_file_path(&m.model, &m.revision, path)?)
    }

    pub(crate) fn root(&self) -> &str {
        &self.root
    }

    fn checked_subpath(&self, sub: &str, parts: &[&str]) -> io::Result<String> {
        let sub_root = osx::join(&[&self.root, sub]);
        let mut elems = Vec::with_capacity(parts.len() + 2);
        elems.push(self.root.as_ref());
        elems.push(sub);
        elems.extend_from_slice(parts);
        let joined = osx::join(&elems);
        let prefix = if sub_root == "/" {
            "/".to_string()
        } else {
            format!("{sub_root}/")
        };
        if !joined.starts_with(&prefix) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("store path escapes {sub_root}: {}", osx::quote(&joined)),
            ));
        }
        Ok(joined)
    }

    fn check_model_rev(model: &str, revision: &str) -> io::Result<()> {
        if !Self::valid_model(model) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid model name {}", osx::quote(model)),
            ));
        }
        if !Self::valid_revision(revision) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid revision {}", osx::quote(revision)),
            ));
        }
        Ok(())
    }

    pub(crate) fn checked_manifest_path(&self, model: &str, revision: &str) -> io::Result<String> {
        Self::check_model_rev(model, revision)?;
        let rev_file = format!("{revision}.json");
        self.checked_subpath("manifests", &[model, &rev_file])
    }

    pub(crate) fn checked_state_path(&self, model: &str, revision: &str) -> io::Result<String> {
        Self::check_model_rev(model, revision)?;
        let rev_file = format!("{revision}.json");
        self.checked_subpath("state", &[model, &rev_file])
    }

    #[cfg(test)]
    pub(crate) fn state_path(&self, model: &str, revision: &str) -> String {
        self.checked_state_path(model, revision).unwrap_or_default()
    }

    pub(crate) fn checked_hashes_path(
        &self,
        model: &str,
        revision: &str,
        rel_path: &str,
    ) -> io::Result<String> {
        Self::check_model_rev(model, revision)?;
        if !Self::valid_rel_path(rel_path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid file path {}", osx::quote(rel_path)),
            ));
        }
        let rev_dir = format!("{revision}.d");
        let hash_file = format!("{rel_path}.sha256");
        self.checked_subpath("hashes", &[model, &rev_dir, &hash_file])
    }

    fn checked_model_dir(&self, model: &str, revision: &str) -> io::Result<String> {
        Self::check_model_rev(model, revision)?;
        self.checked_subpath("models", &[model, revision])
    }

    pub(crate) fn checked_file_path(
        &self,
        model: &str,
        revision: &str,
        rel_path: &str,
    ) -> io::Result<String> {
        Self::check_model_rev(model, revision)?;
        if !Self::valid_rel_path(rel_path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid file path {}", osx::quote(rel_path)),
            ));
        }
        self.checked_subpath("models", &[model, revision, rel_path])
    }

    /// Root directory of the store.
    pub fn dir(&self) -> &Path {
        Path::new(&*self.root)
    }

    /// Directory where a revision's files are materialized. Returns an empty
    /// path if `model` or `revision` fails validation.
    pub fn model_dir(&self, model: &str, revision: &str) -> PathBuf {
        self.checked_model_dir(model, revision)
            .map(PathBuf::from)
            .unwrap_or_default()
    }

    /// On-disk path of one file within a revision. Returns an empty path if
    /// `model`, `revision`, or `rel_path` fails validation.
    pub fn file_path(&self, model: &str, revision: &str, rel_path: &str) -> PathBuf {
        self.checked_file_path(model, revision, rel_path)
            .map(PathBuf::from)
            .unwrap_or_default()
    }

    /// Durably writes a manifest, atomically replacing any previous version.
    pub fn save_manifest(&self, m: &Manifest) -> io::Result<()> {
        let path = self.checked_manifest_path(&m.model, &m.revision)?;
        osx::mkdir_all(&osx::dir_of(&path))?;
        marshal_json_atomic(&path, m)
    }

    /// Reads a previously saved manifest (`ErrorKind::NotFound` if absent).
    pub fn load_manifest(&self, model: &str, revision: &str) -> io::Result<Manifest> {
        let path = self.checked_manifest_path(model, revision)?;
        unmarshal_json_file(&path)
    }

    /// Whether a manifest exists on disk for this revision.
    pub fn has_manifest(&self, model: &str, revision: &str) -> bool {
        let Ok(path) = self.checked_manifest_path(model, revision) else {
            return false;
        };
        std::fs::metadata(path).is_ok()
    }

    /// Durably writes revision state, replacing any existing file atomically.
    ///
    /// On failure, [`Store::state_saved`] reports false until a later save
    /// succeeds, and any stale state file on disk is removed so consumers do
    /// not observe previously held bad segments.
    pub fn save_state(&self, rs: &RevisionState) -> io::Result<()> {
        let mut ctl = lock(&rs.save);
        self.save_locked(rs, &mut ctl)
    }

    /// Debounced variant of [`Store::save_state`] that coalesces saves within
    /// [`STATE_SAVE_EVERY`] onto a single shared flusher thread.
    pub fn save_state_soon(&self, rs: &Arc<RevisionState>) -> io::Result<()> {
        let mut ctl = lock(&rs.save);
        let since = ctl.last_save.map(|t| t.elapsed());
        if let Some(since) = since
            && since < STATE_SAVE_EVERY
            && self.state_saved(&rs.model, &rs.revision)
        {
            if !ctl.flush && !ctl.closed {
                let due = Instant::now() + (STATE_SAVE_EVERY - since);
                if StateFlusher::global().schedule(due, self.clone(), Arc::clone(rs)) {
                    ctl.flush = true;
                } else {
                    return self.save_locked(rs, &mut ctl);
                }
            }
            return Ok(());
        }
        self.save_locked(rs, &mut ctl)
    }

    fn save_locked(&self, rs: &RevisionState, ctl: &mut SaveCtl) -> io::Result<()> {
        if ctl.closed {
            return Ok(());
        }
        // An explicit or flushed save supersedes any previously scheduled flush.
        ctl.flush = false;
        let (snap, small): (RevisionStateJson, bool) = rs.snapshot();
        let path = self.checked_state_path(&snap.model, &snap.revision)?;
        #[cfg(test)]
        let mut res = if self
            .fail_state_write
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            Err(osx::other("injected state write failure"))
        } else {
            osx::mkdir_all(&osx::dir_of(&path))
                .and_then(|()| write_json_atomic(&path, &snap, !small))
        };
        #[cfg(not(test))]
        let mut res = osx::mkdir_all(&osx::dir_of(&path))
            .and_then(|()| write_json_atomic(&path, &snap, !small));
        match &res {
            Ok(()) => ctl.last_save = Some(Instant::now()),
            Err(e) => {
                if let Err(rm) = osx::remove_if_exists(&path) {
                    res = Err(io::Error::new(
                        e.kind(),
                        format!("{e}\nremove stale state: {rm}"),
                    ));
                }
            }
        }
        let mut unsaved = lock(&self.unsaved);
        if res.is_err() {
            unsaved.insert(path);
        } else {
            unsaved.remove(&path);
        }
        res
    }

    /// Whether the most recent save of the revision's state succeeded.
    pub fn state_saved(&self, model: &str, revision: &str) -> bool {
        let Ok(path) = self.checked_state_path(model, revision) else {
            return false;
        };
        !lock(&self.unsaved).contains(&path)
    }

    /// Reads previously saved revision state, or returns fresh empty state if
    /// none has been saved yet.
    pub fn load_state(&self, m: &Manifest) -> io::Result<RevisionState> {
        let path = self.checked_state_path(&m.model, &m.revision)?;
        let j: RevisionStateJson = match unmarshal_json_file(&path) {
            Ok(j) => j,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(RevisionState::new(m)),
            Err(e) => return Err(e),
        };
        let mut rs = RevisionState::from_json(j);
        rs.fit_to(m);
        Ok(rs)
    }

    /// Records SHA-256 digests for segments `first..first+sums.len()` of a
    /// small-segment file in its side file and syncs both file data and, on
    /// creation, its parent directory.
    pub fn write_segment_hashes(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        first: usize,
        sums: &[[u8; SHA256_SIZE]],
    ) -> io::Result<()> {
        if sums.is_empty() {
            return Ok(());
        }
        let path = self.checked_hashes_path(model, revision, &fm.path)?;
        let dir = osx::dir_of(&path);
        osx::mkdir_all(&dir)?;
        let mut created = false;
        let f = match osx::open_file(
            &path,
            Flags {
                read: true,
                write: true,
                nofollow: true,
                ..Flags::default()
            },
        ) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                created = true;
                osx::open_file(
                    &path,
                    Flags {
                        read: true,
                        write: true,
                        create: true,
                        nofollow: true,
                        ..Flags::default()
                    },
                )?
            }
            Err(e) => return Err(e),
        };
        let md = f.metadata().map_err(|e| osx::path_err("stat", &path, e))?;
        if !md.file_type().is_file() {
            return Err(osx::other(format!("{path}: not a regular file")));
        }
        let off = first
            .checked_mul(SHA256_SIZE)
            .ok_or_else(|| osx::other(format!("{path}: segment index overflow")))?;
        let buf: Vec<u8> = sums.concat();
        f.write_all_at(&buf, off as u64)
            .map_err(|e| osx::path_err("write", &path, e))?;
        f.sync_all().map_err(|e| osx::path_err("sync", &path, e))?;
        if created {
            osx::sync_dir(&dir)?;
        }
        Ok(())
    }

    /// Reads side-file SHA-256 hashes for segments `first..first+n` in hex;
    /// returns `""` for unrecorded entries.
    pub fn segment_sums(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        first: usize,
        n: usize,
    ) -> Vec<String> {
        let mut out = vec![String::new(); n];
        let Ok(path) = self.checked_hashes_path(model, revision, &fm.path) else {
            return out;
        };
        let Ok(f) = osx::open_read(&path) else {
            return out;
        };
        let Some(off) = first.checked_mul(SHA256_SIZE) else {
            return out;
        };
        let Some(len) = n.checked_mul(SHA256_SIZE) else {
            return out;
        };
        let mut buf = vec![0u8; len];
        let (got, _) = osx::read_full_at(&f, &mut buf, off as u64);
        for (i, o) in out.iter_mut().enumerate() {
            if (i + 1) * SHA256_SIZE > got {
                break;
            }
            let h = &buf[i * SHA256_SIZE..(i + 1) * SHA256_SIZE];
            if h.iter().any(|b| *b != 0) {
                *o = hex::encode(h);
            }
        }
        out
    }

    /// Returns the SHA-256 that segment `i` of `fm` must match, checking
    /// manifest, state, and side file in order.
    pub fn segment_hash_of(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        fs: &FileState,
        i: usize,
    ) -> String {
        let h = fs.segment_hash(fm, i);
        if !h.is_empty() || fm.hashed() {
            return h.to_string();
        }
        if fm.small() {
            return self.segment_sums(model, revision, fm, i, 1).swap_remove(0);
        }
        String::new()
    }

    /// Ensures the destination file for `fm` exists as a regular file (refusing
    /// symlinks) and is extended to at least `fm.size`.
    pub fn ensure_file(&self, model: &str, revision: &str, fm: &FileManifest) -> io::Result<File> {
        let path = self.checked_file_path(model, revision, &fm.path)?;
        osx::mkdir_all(&osx::dir_of(&path))?;
        let fl = Flags {
            read: true,
            write: true,
            create: true,
            nofollow: true,
            ..Flags::default()
        };
        let f = osx::open_file(&path, fl)?;
        let md = f.metadata().map_err(|e| osx::path_err("stat", &path, e))?;
        if !md.file_type().is_file() {
            return Err(osx::other(format!("{path}: not a regular file")));
        }
        if (md.len() as i64) < fm.size {
            // A sparse file costs only the bytes fetched, which the disk budget counts.
            #[cfg(windows)]
            punch::set_sparse(&f).map_err(|e| osx::path_err("sparse", &path, e))?;
            f.set_len(fm.size as u64)
                .map_err(|e| osx::path_err("truncate", &path, e))?;
        }
        Ok(f)
    }

    /// Copies `path` of `from` (`fm.size` bytes) into `fm`'s location in
    /// `model@revision`, syncing and dropping page cache per segment and
    /// syncing the final size.
    #[allow(clippy::too_many_arguments)]
    pub fn copy_file(
        &self,
        cancel: &CancellationToken,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        from: &RevisionRef,
        path: &str,
        progress: &mut dyn FnMut(i64),
    ) -> io::Result<()> {
        let src_path = self.checked_file_path(&from.model, &from.revision, path)?;
        let src = osx::open_file(
            &src_path,
            Flags {
                nofollow: true,
                ..Flags::default()
            },
        )?;
        match src.metadata() {
            Ok(md) if md.file_type().is_file() && md.len() as i64 == fm.size => {}
            _ => {
                return Err(osx::other(format!(
                    "{}@{} {path}: not a regular file of {} bytes",
                    from.model, from.revision, fm.size
                )));
            }
        }
        let dst_path = self.checked_file_path(model, revision, &fm.path)?;
        osx::mkdir_all(&osx::dir_of(&dst_path))?;
        let dst = osx::open_file(
            &dst_path,
            Flags {
                write: true,
                create: true,
                nofollow: true,
                ..Flags::default()
            },
        )?;
        let dst_md = dst
            .metadata()
            .map_err(|e| osx::path_err("stat", &dst_path, e))?;
        if !dst_md.file_type().is_file() {
            return Err(osx::other(format!("{dst_path}: not a regular file")));
        }
        let mut off = 0i64;
        while off < fm.size {
            if cancel.is_cancelled() {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "context canceled",
                ));
            }
            let want = DEFAULT_SEGMENT_SIZE.min(fm.size - off);
            let n = copy_n(&dst, &dst_path, &src, &src_path, want)?;
            if n < want {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
            }
            dst.sync_all()
                .map_err(|e| osx::wrap("sync", osx::path_err("sync", &dst_path, e)))?;
            let errs: Vec<io::Error> = [uncache(&dst, off, n), uncache(&src, off, n)]
                .into_iter()
                .filter_map(Result::err)
                .collect();
            osx::join_errors(errs).map_err(|e| osx::wrap("uncache", e))?;
            off += n;
            progress(off);
        }
        dst.set_len(fm.size as u64)
            .map_err(|e| osx::path_err("truncate", &dst_path, e))?;
        dst.sync_all()
            .map_err(|e| osx::wrap("sync", osx::path_err("sync", &dst_path, e)))
    }

    /// Moves `path` from revision `from` into `fm`'s place in `model@revision`
    /// via an atomic filesystem rename, syncing the destination parent directory.
    pub fn move_file(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        from: &RevisionRef,
        path: &str,
    ) -> io::Result<()> {
        let src_path = self.checked_file_path(&from.model, &from.revision, path)?;
        let md = std::fs::symlink_metadata(&src_path)
            .map_err(|e| osx::path_err("lstat", &src_path, e))?;
        if !md.file_type().is_file() || md.len() as i64 != fm.size {
            return Err(osx::other(format!(
                "{}@{} {path}: not a regular file of {} bytes",
                from.model, from.revision, fm.size
            )));
        }
        let dst_path = self.checked_file_path(model, revision, &fm.path)?;
        let dst_dir = osx::dir_of(&dst_path);
        osx::mkdir_all(&dst_dir)?;
        #[cfg(windows)]
        let _ = osx::remove_if_exists(&dst_path);
        osx::rename(&src_path, &dst_path)?;
        osx::sync_dir(&dst_dir)
    }

    /// Durably copies the side-file segment hashes of `path` in `from` to
    /// `fm`'s side file in `model@revision` via atomic temp+sync+rename+dir-sync.
    pub fn copy_segment_hashes(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        from: &RevisionRef,
        path: &str,
    ) -> io::Result<()> {
        let src_path = self.checked_hashes_path(&from.model, &from.revision, path)?;
        let mut src = osx::open_read(&src_path)?;
        let md = src
            .metadata()
            .map_err(|e| osx::path_err("stat", &src_path, e))?;
        if !md.file_type().is_file() {
            return Err(osx::other(format!("{src_path}: not a regular file")));
        }
        let dst_path = self.checked_hashes_path(model, revision, &fm.path)?;
        osx::mkdir_all(&osx::dir_of(&dst_path))?;
        osx::write_atomic_reader(&dst_path, &mut src)
    }

    /// Re-hashes every held segment of `m` recorded in `rs`, dropping any that
    /// no longer match or whose backing file is missing/corrupt, restores file
    /// sizes to manifest sizes, saves `rs`, and returns `(dropped, result)`.
    pub fn reverify(&self, m: &Manifest, rs: &RevisionState) -> (usize, io::Result<()>) {
        let mut dropped = 0;
        let mut errs = Vec::new();
        for fm in &m.files {
            let fs = rs.file_state(fm);
            let sums = (fm.small() && !fm.hashed())
                .then(|| self.segment_sums(&m.model, &m.revision, fm, 0, fm.num_segments()));
            let held = fs.complete || fs.segments_done.iter().any(|d| *d);
            if !held {
                continue;
            }
            let f = self
                .checked_file_path(&m.model, &m.revision, &fm.path)
                .and_then(|p| open_regular(&p))
                .ok();
            if let Some(f) = &f {
                match f.metadata() {
                    Ok(md) if md.len() as i64 == fm.size => {}
                    md => {
                        rs.update(fm, |fs| fs.complete = false);
                        if md.is_ok()
                            && let Err(e) = f.set_len(fm.size as u64)
                        {
                            errs.push(osx::other(format!(
                                "{}: restore size: {}",
                                fm.path,
                                osx::go_text(&e)
                            )));
                        }
                    }
                }
            }
            for (i, &done) in fs.segments_done.iter().enumerate() {
                if !done || i >= fm.num_segments() {
                    continue;
                }
                let want = match &sums {
                    Some(s) => s[i].as_str(),
                    None => fs.segment_hash(fm, i),
                };
                if want.is_empty() && fs.complete && !fm.sha256.is_empty() && f.is_some() {
                    continue;
                }
                let ok = match &f {
                    Some(f) if !want.is_empty() => {
                        hash_segment(f, fm, i).is_ok_and(|sum| sum == want)
                    }
                    _ => false,
                };
                if !ok {
                    rs.drop_segment(fm, i);
                    dropped += 1;
                }
            }
            let whole_bad = || match &f {
                None => true,
                Some(f) => {
                    (fm.num_segments() == 0
                        || sums
                            .as_ref()
                            .is_some_and(|s| s.iter().any(String::is_empty)))
                        && !whole_file_ok(f, fm)
                }
            };
            if fs.complete && whole_bad() {
                if sums.is_some() && f.is_some() {
                    let cur = rs.file_state(fm);
                    for i in 0..fm.num_segments() {
                        if cur.segments_done.get(i).copied().unwrap_or(false) {
                            rs.drop_segment(fm, i);
                            dropped += 1;
                        }
                    }
                }
                rs.update(fm, |fs| fs.complete = false);
            }
        }
        if let Err(e) = self.save_state(rs) {
            errs.push(e);
        }
        (dropped, osx::join_errors(errs))
    }
}

/// Copies up to `n` bytes from `src` to `dst`, preferring `copy_file_range` on Linux.
fn copy_n(dst: &File, dst_path: &str, src: &File, src_path: &str, n: i64) -> io::Result<i64> {
    let mut done = 0i64;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        while done < n {
            let want = (n - done).min(1 << 30) as usize;
            // SAFETY: null offsets advance both open file descriptors' offsets.
            let r = unsafe {
                libc::copy_file_range(
                    src.as_raw_fd(),
                    std::ptr::null_mut(),
                    dst.as_raw_fd(),
                    std::ptr::null_mut(),
                    want,
                    0,
                )
            };
            if r > 0 {
                done += r as i64;
                continue;
            }
            if r == 0 && done > 0 {
                return Ok(done);
            }
            let code = if r == 0 {
                0
            } else {
                io::Error::last_os_error()
                    .raw_os_error()
                    .unwrap_or(libc::EIO)
            };
            match code {
                libc::EINTR => continue,
                0
                | libc::ENOSYS
                | libc::EXDEV
                | libc::EINVAL
                | libc::EOPNOTSUPP
                | libc::EPERM
                | libc::EIO
                    if done == 0 =>
                {
                    break;
                }
                _ => {
                    let e = osx::wrap("copy_file_range", osx::errno(code));
                    return Err(osx::path_err("readfrom", dst_path, e));
                }
            }
        }
    }
    let mut buf = hash_buf(n - done);
    let (mut r, mut w) = (src, dst);
    while done < n {
        let want = (n - done).min(buf.len() as i64) as usize;
        let got = match r.read(&mut buf[..want]) {
            Ok(0) => break,
            Ok(got) => got,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(osx::path_err("read", src_path, e)),
        };
        w.write_all(&buf[..got])
            .map_err(|e| osx::path_err("write", dst_path, e))?;
        done += got as i64;
    }
    Ok(done)
}

/// Streams `[start, start+length)` of `f` into `w` in bounded chunks, dropping
/// each chunk from page cache immediately after reading.
pub(crate) fn hash_uncached(
    f: &File,
    start: i64,
    length: i64,
    w: &mut dyn Write,
) -> io::Result<()> {
    let mut buf = hash_buf(length.min(DEFAULT_SEGMENT_SIZE));
    let end = start + length;
    let mut off = start;
    while off < end {
        let n = DEFAULT_SEGMENT_SIZE.min(end - off);
        let mut copied = 0i64;
        while copied < n {
            let want = (n - copied).min(buf.len() as i64) as usize;
            let (got, err) = osx::read_full_at(f, &mut buf[..want], (off + copied) as u64);
            w.write_all(&buf[..got])?;
            copied += got as i64;
            if let Some(e) = err {
                return Err(osx::errno(e.raw_os_error().unwrap_or(libc::EIO)));
            }
            if got < want {
                break;
            }
        }
        if copied != n {
            return Err(osx::other(format!(
                "short read at offset {off}: wanted {n} bytes, got {copied}"
            )));
        }
        uncache(f, off, n).map_err(|e| osx::wrap("uncache", e))?;
        off += n;
    }
    Ok(())
}

/// Verifies segment `i` of `fm` on disk against its manifest hash.
pub fn verify_segment(f: &File, fm: &FileManifest, i: usize) -> io::Result<bool> {
    let Some(want) = fm.segment_sha256.get(i) else {
        return Err(osx::other(format!(
            "segment {i} out of range for {} ({} segments)",
            fm.path,
            fm.segment_sha256.len()
        )));
    };
    Ok(hash_segment(f, fm, i)? == *want)
}

/// Opens `path` read-write without following symlinks, verifying it is a regular file.
fn open_regular(path: &str) -> io::Result<File> {
    let fl = Flags {
        read: true,
        write: true,
        nofollow: true,
        ..Flags::default()
    };
    let f = osx::open_file(path, fl)?;
    match f.metadata() {
        Ok(md) if md.file_type().is_file() => Ok(f),
        _ => Err(osx::other(format!("{path}: not a regular file"))),
    }
}

fn whole_file_ok(f: &File, fm: &FileManifest) -> bool {
    verify_whole_file(f, fm).unwrap_or(false)
}

/// Computes the SHA-256 of segment `i` of `fm` on disk.
pub fn hash_segment(f: &File, fm: &FileManifest, i: usize) -> io::Result<String> {
    let (start, end) = fm.segment_bounds(i);
    let mut h = Sha256::new();
    hash_uncached(f, start, end - start, &mut h)
        .map_err(|e| osx::wrap(format!("{} segment {i}", fm.path), e))?;
    Ok(hex::encode(h.finalize()))
}

/// Computes SHA-256 digests for `n` consecutive segments starting at `first`.
pub fn hash_segments(
    f: &File,
    fm: &FileManifest,
    first: usize,
    n: usize,
) -> io::Result<Vec<[u8; SHA256_SIZE]>> {
    let mut out = Vec::with_capacity(n);
    for k in 0..n {
        let (start, end) = fm.segment_bounds(first + k);
        let mut h = Sha256::new();
        hash_uncached(f, start, end - start, &mut h)
            .map_err(|e| osx::wrap(format!("{} segment {}", fm.path, first + k), e))?;
        out.push(h.finalize().into());
    }
    Ok(out)
}

/// Verifies that `f` has exact size `fm.size` and matches `fm.sha256`.
pub fn verify_whole_file(f: &File, fm: &FileManifest) -> io::Result<bool> {
    verify_whole_file_from(f, fm, Sha256::new(), 0)
}

/// Continues whole-file SHA-256 verification from byte offset `from` using a
/// partially populated digest `h`.
pub fn verify_whole_file_from(
    f: &File,
    fm: &FileManifest,
    mut h: Sha256,
    from: i64,
) -> io::Result<bool> {
    let size = f
        .metadata()
        .map_err(|e| osx::errno(e.raw_os_error().unwrap_or(libc::EIO)))?
        .len() as i64;
    if size != fm.size {
        return Ok(false);
    }
    if !fm.pieces_root.is_empty() && fm.size > 0 {
        let got = merkle_root_file(f, fm.size).map_err(|e| osx::wrap(&fm.path, e))?;
        if !got.eq_ignore_ascii_case(&fm.pieces_root) {
            return Ok(false);
        }
    }
    if fm.sha256.is_empty() {
        return Ok(true);
    }
    hash_uncached(f, from, fm.size - from, &mut h).map_err(|e| osx::wrap(&fm.path, e))?;
    Ok(hex::encode(h.finalize()) == fm.sha256)
}
