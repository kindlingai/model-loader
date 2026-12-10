//! Port of the Go package `internal/store`: the local on-disk content
//! store. The materialized file tree a node holds, the manifests describing
//! what each model/revision should contain, and the per-file download state
//! needed to resume and to safely serve partially-downloaded files to
//! peers.
//!
//! ```text
//! <root>/manifests/<model>/<revision>.json
//! <root>/models/<model>/<revision>/<relative-path>
//! <root>/state/<model>/<revision>.json
//! <root>/hashes/<model>/<revision>.d/<relative-path>.sha256
//! ```
//!
//! The models tree holds the materialized files consumers read directly;
//! manifests and state are small JSON side files. What a consumer may rely
//! on in all three is the store contract in docs/design.md. This file is
//! the port of `store.go`.

mod checks;
mod disk;
mod json;
mod manifest;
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
pub use disk::{RevisionRef, parse_budget, parse_bytes};
pub use json::{format_rfc3339_nano, to_go_json};
pub use manifest::{
    DEFAULT_SEGMENT_SIZE, FileManifest, HashInput, MAX_SEGMENT_SIZE, MIN_SEGMENT_SIZE, Manifest,
    chunk_size, hash_file, set_chunk_size,
};
pub use osx::PathError;
pub use state::{
    FileLockGuard, FileState, Range, RevisionState, TRUST_MANIFEST, TRUST_ORIGIN, TRUST_REQUESTER,
    runs,
};
pub use uncache::uncache;

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use manifest::{hash_buf, marshal_json_atomic, unmarshal_json_file, write_json_atomic};
use osx::{Flags, lock};
use state::{RevisionStateJson, SaveCtl};

/// The size of a sha256, in bytes.
pub const SHA256_SIZE: usize = 32;

/// The local on-disk content store rooted at a directory. Cheap to clone:
/// clones share the record of failed state saves.
#[derive(Clone, Debug)]
pub struct Store {
    root: Arc<str>,
    /// State paths whose last save failed.
    unsaved: Arc<Mutex<HashSet<String>>>,
}

/// How often [`Store::save_state_soon`] writes a revision's state.
pub const STATE_SAVE_EVERY: Duration = Duration::from_secs(1);

impl Store {
    /// Prepares a store rooted at `dir`, creating it if necessary.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Store> {
        let root = dir.as_ref().to_string_lossy().into_owned();
        for sub in ["manifests", "models", "state"] {
            osx::mkdir_all(&osx::join(&[&root, sub])).map_err(|e| osx::wrap("open store", e))?;
        }
        Ok(Store {
            root: root.into(),
            unsaved: Arc::default(),
        })
    }

    pub(crate) fn root(&self) -> &str {
        &self.root
    }

    pub(crate) fn manifest_path(&self, model: &str, revision: &str) -> String {
        osx::join(&[&self.root, "manifests", model, &format!("{revision}.json")])
    }

    pub(crate) fn state_path(&self, model: &str, revision: &str) -> String {
        osx::join(&[&self.root, "state", model, &format!("{revision}.json")])
    }

    /// Where a revision's segment hash side files are (see
    /// [`Store::write_segment_hashes`]). The ".d" keeps a revision with a
    /// slash in its name ("refs/pr/1") apart from the files of another
    /// ("refs").
    pub(crate) fn hashes_dir(&self, model: &str, revision: &str) -> String {
        osx::join(&[&self.root, "hashes", model, &format!("{revision}.d")])
    }

    pub(crate) fn hashes_path(&self, model: &str, revision: &str, rel_path: &str) -> String {
        osx::join(&[
            &self.hashes_dir(model, revision),
            &format!("{rel_path}.sha256"),
        ])
    }

    fn model_dir_str(&self, model: &str, revision: &str) -> String {
        osx::join(&[&self.root, "models", model, revision])
    }

    pub(crate) fn file_path_str(&self, model: &str, revision: &str, rel_path: &str) -> String {
        osx::join(&[&self.model_dir_str(model, revision), rel_path])
    }

    /// The directory the store is rooted at.
    pub fn dir(&self) -> &Path {
        Path::new(&*self.root)
    }

    /// The directory a revision's files are materialized under.
    pub fn model_dir(&self, model: &str, revision: &str) -> PathBuf {
        self.model_dir_str(model, revision).into()
    }

    /// The on-disk path of one file within a revision.
    pub fn file_path(&self, model: &str, revision: &str, rel_path: &str) -> PathBuf {
        self.file_path_str(model, revision, rel_path).into()
    }

    /// Writes a manifest, replacing any existing one atomically.
    pub fn save_manifest(&self, m: &Manifest) -> io::Result<()> {
        let path = self.manifest_path(&m.model, &m.revision);
        osx::mkdir_all(&osx::dir_of(&path))?;
        marshal_json_atomic(&path, m)
    }

    /// Reads a previously saved manifest. An error of kind `NotFound` means
    /// there is none.
    pub fn load_manifest(&self, model: &str, revision: &str) -> io::Result<Manifest> {
        unmarshal_json_file(&self.manifest_path(model, revision))
    }

    /// Whether a manifest has been saved for this revision.
    pub fn has_manifest(&self, model: &str, revision: &str) -> bool {
        std::fs::metadata(self.manifest_path(model, revision)).is_ok()
    }

    /// Writes revision state, replacing any existing one atomically.
    ///
    /// If it fails, [`Store::state_saved`] reports false for the revision
    /// until a save succeeds: what is on disk may still mark held bytes
    /// this node found bad, and must not be served. The old file is removed
    /// then, so a consumer reading the store does not use those bytes
    /// either; a missing state file marks nothing held.
    pub fn save_state(&self, rs: &RevisionState) -> io::Result<()> {
        let mut ctl = lock(&rs.save);
        self.save_locked(rs, &mut ctl)
    }

    /// Saves `rs` as [`Store::save_state`] does, unless it was saved less
    /// than a second ago and the last save succeeded: then a save is put off
    /// until the second is up. Until the next save the state on disk holds
    /// less than `rs`, never more. The caller saves with `save_state` when
    /// it is done.
    pub fn save_state_soon(&self, rs: &Arc<RevisionState>) -> io::Result<()> {
        let mut ctl = lock(&rs.save);
        let since = ctl.last_save.map(|t| t.elapsed());
        if let Some(since) = since
            && since < STATE_SAVE_EVERY
            && self.state_saved(&rs.model, &rs.revision)
        {
            // Saved just now: save again once the second is up, so what was
            // marked held since reaches the disk without another caller.
            if !ctl.flush && !ctl.closed {
                let wait = STATE_SAVE_EVERY - since;
                let (st, rs2) = (self.clone(), Arc::clone(rs));
                let spawned = std::thread::Builder::new()
                    .name("store-flush".into())
                    .spawn(move || {
                        std::thread::sleep(wait);
                        let mut ctl = lock(&rs2.save);
                        if ctl.flush && !ctl.closed {
                            ctl.flush = false;
                            let _ = st.save_locked(&rs2, &mut ctl);
                        }
                    });
                if spawned.is_err() {
                    return self.save_locked(rs, &mut ctl);
                }
                ctl.flush = true;
            }
            return Ok(());
        }
        self.save_locked(rs, &mut ctl)
    }

    /// [`Store::save_state`], with rs's save lock held.
    fn save_locked(&self, rs: &RevisionState, ctl: &mut SaveCtl) -> io::Result<()> {
        if ctl.closed {
            return Ok(());
        }
        let (snap, small): (RevisionStateJson, bool) = rs.snapshot();
        let path = self.state_path(&snap.model, &snap.revision);
        // Compact when there may be many held ranges.
        let mut res = osx::mkdir_all(&osx::dir_of(&path))
            .and_then(|()| write_json_atomic(&path, &snap, !small));
        match &res {
            Ok(()) => ctl.last_save = Some(std::time::Instant::now()),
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

    /// Whether the last save of the revision's state, if any, succeeded.
    pub fn state_saved(&self, model: &str, revision: &str) -> bool {
        !lock(&self.unsaved).contains(&self.state_path(model, revision))
    }

    /// Reads previously saved revision state, or returns fresh empty state
    /// from the manifest if none has been saved yet.
    pub fn load_state(&self, m: &Manifest) -> io::Result<RevisionState> {
        let j: RevisionStateJson =
            match unmarshal_json_file(&self.state_path(&m.model, &m.revision)) {
                Ok(j) => j,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(RevisionState::new(m)),
                Err(e) => return Err(e),
            };
        let mut rs = RevisionState::from_json(j);
        // Each file's segments as m has them: a file of small segments lists
        // only what it holds.
        rs.fit_to(m);
        Ok(rs)
    }

    /// Records the sha256 of segments `first`, `first+1`, ... of fm, a file
    /// of small segments, in its side file
    /// `<store>/hashes/<model>/<revision>.d/<path>.sha256`: 32 bytes per
    /// segment at its index, zero for one not recorded. They are synced
    /// before it returns, so the segments may be marked held then.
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
        let path = self.hashes_path(model, revision, &fm.path);
        osx::mkdir_all(&osx::dir_of(&path))?;
        let fl = Flags {
            read: true,
            write: true,
            create: true,
            nofollow: true,
            ..Flags::default()
        };
        let f = osx::open_file(&path, fl)?;
        let buf: Vec<u8> = sums.concat();
        f.write_all_at(&buf, (first * SHA256_SIZE) as u64)
            .map_err(|e| osx::path_err("write", &path, e))?;
        f.sync_all().map_err(|e| osx::path_err("sync", &path, e))
    }

    /// The sha256 [`Store::write_segment_hashes`] recorded for segments
    /// `first` to `first+n-1` of fm, in hex; "" for one not recorded.
    pub fn segment_sums(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        first: usize,
        n: usize,
    ) -> Vec<String> {
        let mut out = vec![String::new(); n];
        let Ok(f) = osx::open_read(&self.hashes_path(model, revision, &fm.path)) else {
            return out;
        };
        let mut buf = vec![0u8; n * SHA256_SIZE];
        let (got, _) = osx::read_full_at(&f, &mut buf, (first * SHA256_SIZE) as u64);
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

    /// The sha256 segment `i` of fm must match: the manifest's, the one in
    /// its state, or, for a file of small segments, the one in its side
    /// file. "" if none is known.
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

    /// Makes sure the destination file for fm exists (creating parent
    /// directories and an empty file if needed) and is at least its final
    /// size, so writes at any offset (resuming a range fetch) are valid.
    pub fn ensure_file(&self, model: &str, revision: &str, fm: &FileManifest) -> io::Result<File> {
        let path = self.file_path_str(model, revision, &fm.path);
        osx::mkdir_all(&osx::dir_of(&path))?;
        let fl = Flags {
            read: true,
            write: true,
            create: true,
            ..Flags::default()
        };
        let f = osx::open_file(&path, fl)?;
        let size = f
            .metadata()
            .map_err(|e| osx::path_err("stat", &path, e))?
            .len();
        if (size as i64) < fm.size {
            f.set_len(fm.size as u64)
                .map_err(|e| osx::path_err("truncate", &path, e))?;
        }
        Ok(f)
    }

    /// Writes the file at `path` of `from`, `fm.size` bytes, into fm's place
    /// in model@revision, a segment at a time, syncing each and dropping it
    /// from page cache, and reports the bytes copied so far to `progress`.
    /// On Linux the copy is `copy_file_range`, so a filesystem that can
    /// clone blocks shares them copy-on-write. What the destination held
    /// before is written over, and it is cut to `fm.size`.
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
        let src_path = self.file_path_str(&from.model, &from.revision, path);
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
        let dst_path = self.file_path_str(model, revision, &fm.path);
        osx::mkdir_all(&osx::dir_of(&dst_path))?;
        // Write-only, as a download from the origin writes.
        let dst = osx::open_file(
            &dst_path,
            Flags {
                write: true,
                create: true,
                nofollow: true,
                ..Flags::default()
            },
        )?;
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
        // It may have been longer.
        dst.set_len(fm.size as u64)
            .map_err(|e| osx::path_err("truncate", &dst_path, e))
    }

    /// Writes the side file of the file at `path` of `from` (see
    /// [`Store::write_segment_hashes`]) as fm's in model@revision: the two
    /// files hold the same bytes in segments of the same size. It is synced
    /// before it returns.
    pub fn copy_segment_hashes(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        from: &RevisionRef,
        path: &str,
    ) -> io::Result<()> {
        let src_path = self.hashes_path(&from.model, &from.revision, path);
        let mut src = osx::open_read(&src_path)?;
        let dst_path = self.hashes_path(model, revision, &fm.path);
        osx::mkdir_all(&osx::dir_of(&dst_path))?;
        let fl = Flags {
            write: true,
            create: true,
            truncate: true,
            nofollow: true,
            ..Flags::default()
        };
        let mut dst = osx::open_file(&dst_path, fl)?;
        io::copy(&mut src, &mut dst).map_err(|e| osx::path_err("copy", &dst_path, e))?;
        dst.sync_all()
            .map_err(|e| osx::path_err("sync", &dst_path, e))
    }

    /// Hashes every segment `rs` records as done against the sha256 it must
    /// match (see [`FileState::segment_hash`]), and marks any that no longer
    /// match (or whose file is gone or cannot be opened) as not done, along
    /// with its file's completeness, so the next fetch gets it again. A
    /// file that is not exactly its manifest size is put back to that size
    /// and is no longer complete. It saves `rs`, even when it fails part
    /// way, so nothing it found bad stays marked held, and returns how many
    /// segments it dropped, with any error.
    pub fn reverify(&self, m: &Manifest, rs: &RevisionState) -> (usize, io::Result<()>) {
        let mut dropped = 0;
        let mut errs = Vec::new();
        for fm in &m.files {
            let fs = rs.file_state(fm);
            // A file of small segments: its side file, read once.
            let sums = (fm.small() && !fm.hashed())
                .then(|| self.segment_sums(&m.model, &m.revision, fm, 0, fm.num_segments()));
            let held = fs.complete || fs.segments_done.iter().any(|d| *d);
            if !held {
                continue;
            }
            // The file is opened without following a symlink, and its size
            // is put back through the same descriptor, so nothing outside
            // the store is read or truncated. Anything but a regular file is
            // gone.
            let f = open_regular(&self.file_path_str(&m.model, &m.revision, &fm.path)).ok();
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
                    // Verified whole, and no segment hash recorded (a root's
                    // whole download of a file of small segments): the
                    // whole-file check below speaks for it.
                    continue;
                }
                let ok = match &f {
                    // An error is a short file: the segment is gone.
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
            // complete first: only a complete file is hashed whole, as in
            // Go; a partial file of hundreds of GB is never hashed.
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
                    for i in 0..fm.num_segments() {
                        rs.drop_segment(fm, i);
                        dropped += 1;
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

/// Copies up to `n` bytes from `src` to `dst` at their file offsets, with
/// `copy_file_range` where the kernel can, and returns how many it copied:
/// fewer only at the end of `src`.
fn copy_n(dst: &File, dst_path: &str, src: &File, src_path: &str, n: i64) -> io::Result<i64> {
    let mut done = 0i64;
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        while done < n {
            let want = (n - done).min(1 << 30) as usize;
            // SAFETY: null offsets make the kernel use and advance both
            // descriptors' file offsets; both are open for this call.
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
                return Ok(done); // end of src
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
                // Nothing copied yet, and the kernel cannot do it for these
                // files (or reads nothing, as for some special files): copy
                // by hand, as Go does.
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

/// Writes bytes `[start, start+length)` of `f` to `w` in chunks of at most
/// [`DEFAULT_SEGMENT_SIZE`], dropping each chunk from page cache as soon as
/// it is read: at most one chunk stays resident however large the file is.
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

/// Reads segment `i` of fm from disk and reports whether it matches the
/// manifest's hash for that segment, dropping the segment's pages from
/// page cache afterwards.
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

/// Opens `path` read-write, failing if it is a symlink or not a regular
/// file.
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

/// The sha256 of segment `i` of fm as it is on disk, dropping its pages
/// from page cache afterwards.
pub fn hash_segment(f: &File, fm: &FileManifest, i: usize) -> io::Result<String> {
    let (start, end) = fm.segment_bounds(i);
    let mut h = Sha256::new();
    hash_uncached(f, start, end - start, &mut h)
        .map_err(|e| osx::wrap(format!("{} segment {i}", fm.path), e))?;
    Ok(hex::encode(h.finalize()))
}

/// The sha256 of segments `first` to `first+n-1` of fm as they are on
/// disk, streaming each through the hash and dropping its pages from page
/// cache afterwards.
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

/// Whether the file is exactly `fm.size` bytes and matches the manifest's
/// whole-file hash. It is the final authority on correctness. Pages are
/// dropped from page cache chunk by chunk as they are hashed.
pub fn verify_whole_file(f: &File, fm: &FileManifest) -> io::Result<bool> {
    verify_whole_file_from(f, fm, Sha256::new(), 0)
}

/// [`verify_whole_file`] for a caller whose `h` has the file's first
/// `from` bytes in it already: only the rest is read.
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
    if fm.sha256.is_empty() {
        // A file the origin gave no digest for: every segment was checked
        // as it landed, and there is nothing more to check it against.
        return Ok(size == fm.size);
    }
    if size != fm.size {
        return Ok(false);
    }
    hash_uncached(f, from, fm.size - from, &mut h).map_err(|e| osx::wrap(&fm.path, e))?;
    Ok(hex::encode(h.finalize()) == fm.sha256)
}
