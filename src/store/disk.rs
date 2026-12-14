//! Store disk accounting: listing and removing revisions, allocated block
//! tracking, hole punching for evicted segments, and disk budgets.

use std::collections::HashSet;
#[cfg(unix)]
use std::ffi::CString;
use std::fs::FileType;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use serde::Deserialize;

use super::Store;
use super::json::null_default;
use super::manifest::{FileManifest, unmarshal_json_file};
use super::osx::{self, Flags};
use super::punch::punch_hole;

/// Identifies one model revision in the store.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RevisionRef {
    /// Model name.
    pub model: String,
    /// Revision name.
    pub revision: String,
}

impl RevisionRef {
    /// Constructs a reference to `model@revision`.
    pub fn new(model: impl Into<String>, revision: impl Into<String>) -> RevisionRef {
        RevisionRef {
            model: model.into(),
            revision: revision.into(),
        }
    }
}

/// Walks the directory tree at `root` in lexical order without following symlinks.
fn walk_dir(
    root: &str,
    visit: &mut dyn FnMut(&str, &str, FileType) -> io::Result<()>,
    on_err: &mut dyn FnMut(io::Error) -> io::Result<()>,
) -> io::Result<()> {
    match std::fs::symlink_metadata(root) {
        Ok(md) => walk_entry(root, osx::base_of(root), md.file_type(), visit, on_err),
        Err(e) => on_err(osx::path_err("lstat", root, e)),
    }
}

fn walk_entry(
    path: &str,
    name: &str,
    ft: FileType,
    visit: &mut dyn FnMut(&str, &str, FileType) -> io::Result<()>,
    on_err: &mut dyn FnMut(io::Error) -> io::Result<()>,
) -> io::Result<()> {
    visit(path, name, ft)?;
    if !ft.is_dir() {
        return Ok(());
    }
    let entries = std::fs::read_dir(path).and_then(|rd| {
        rd.map(|e| {
            let e = e?;
            Ok((e.file_name().to_string_lossy().into_owned(), e.file_type()?))
        })
        .collect::<io::Result<Vec<(String, FileType)>>>()
    });
    let mut entries = match entries {
        Ok(entries) => entries,
        Err(e) => return on_err(osx::path_err("open", path, e)),
    };
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, ft) in entries {
        walk_entry(&osx::join(&[path, &name]), &name, ft, visit, on_err)?;
    }
    Ok(())
}

/// Minimal header fields of a manifest or state file identifying its revision.
#[derive(Deserialize, Default)]
#[serde(default)]
struct Id {
    #[serde(deserialize_with = "null_default")]
    model: String,
    #[serde(deserialize_with = "null_default")]
    revision: String,
}

#[cfg(unix)]
pub(super) fn allocated_path(path: &str) -> i64 {
    match std::fs::symlink_metadata(path) {
        Ok(md) => md.blocks() as i64 * 512,
        Err(_) => 0,
    }
}

/// NUL-terminated UTF-16 form of `path` for the Win32 wide-character APIs.
#[cfg(windows)]
fn wide(path: &str) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    std::ffi::OsStr::new(path)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

/// Bytes actually allocated on disk for `path` (sparse- and compression-aware), 0 on error.
#[cfg(windows)]
pub(super) fn allocated_path(path: &str) -> i64 {
    use windows_sys::Win32::Foundation::{NO_ERROR, SetLastError};
    use windows_sys::Win32::Storage::FileSystem::{GetCompressedFileSizeW, INVALID_FILE_SIZE};
    let w = wide(path);
    let mut high = 0u32;
    // SAFETY: `w` is NUL-terminated; `high` is valid writable storage. The last
    // error is cleared first because INVALID_FILE_SIZE is also a valid low word.
    let low = unsafe {
        SetLastError(NO_ERROR);
        GetCompressedFileSizeW(w.as_ptr(), &mut high)
    };
    if low == INVALID_FILE_SIZE && io::Error::last_os_error().raw_os_error() != Some(0) {
        return 0;
    }
    ((u64::from(high) << 32) | u64::from(low)) as i64
}

/// Queries filesystem block size, total blocks, and blocks available to this
/// process for `path` via `GetDiskFreeSpaceExW`.
#[cfg(windows)]
fn statfs(path: &str) -> io::Result<(i64, u64, u64)> {
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
    let w = wide(path);
    let (mut avail, mut total) = (0u64, 0u64);
    // SAFETY: `w` is NUL-terminated; the out-pointers are writable or null.
    let ok =
        unsafe { GetDiskFreeSpaceExW(w.as_ptr(), &mut avail, &mut total, std::ptr::null_mut()) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((4096, total / 4096, avail / 4096))
}

/// Queries filesystem block size, total blocks, and blocks available to
/// unprivileged processes for `path` via `statfs(2)`, retrying on `EINTR`.
#[cfg(unix)]
fn statfs(path: &str) -> io::Result<(i64, u64, u64)> {
    let c = CString::new(path).map_err(|_| osx::errno(libc::EINVAL))?;
    // SAFETY: zero-initialized `libc::statfs` populated by `libc::statfs`.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    loop {
        // SAFETY: `c` is NUL-terminated and `st` is valid writable storage.
        let rc = unsafe { libc::statfs(c.as_ptr(), &mut st) };
        if rc == 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(osx::errno(err.raw_os_error().unwrap_or(libc::EIO)));
    }
    #[allow(clippy::unnecessary_cast)] // field types differ across platforms
    Ok((st.f_bsize as i64, st.f_blocks as u64, st.f_bavail as u64))
}

/// Removes the file, symlink, or directory tree at `path` without following
/// symlinks, refusing when its parent directory is a symlink. Reports whether
/// anything was there.
fn purge_entry(path: &str) -> io::Result<bool> {
    let parent = osx::dir_of(path);
    match std::fs::symlink_metadata(&parent) {
        Ok(md) if md.file_type().is_symlink() => {
            return Err(osx::path_err(
                "remove",
                path,
                io::Error::new(io::ErrorKind::InvalidInput, "parent is a symlink"),
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(osx::path_err("lstat", &parent, e)),
        Ok(_) => {}
    }
    let r = match std::fs::symlink_metadata(path) {
        Ok(md) if md.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(osx::path_err("lstat", path, e)),
    };
    match r {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(osx::path_err("remove", path, e)),
    }
}

impl Store {
    /// Lists every model revision with a valid manifest or state file on disk.
    pub fn revisions(&self) -> io::Result<Vec<RevisionRef>> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for sub in ["manifests", "state"] {
            let dir = osx::join(&[self.root(), sub]);
            let mut visit = |path: &str, name: &str, ft: FileType| -> io::Result<()> {
                if ft.is_dir() || !path.ends_with(".json") || name.starts_with('.') {
                    return Ok(());
                }
                let Ok(id) = unmarshal_json_file::<Id>(path) else {
                    return Ok(());
                };
                if !Store::valid_model(&id.model) || !Store::valid_revision(&id.revision) {
                    return Ok(());
                }
                let r = RevisionRef::new(id.model, id.revision);
                if seen.insert(r.clone()) {
                    out.push(r);
                }
                Ok(())
            };
            walk_dir(&dir, &mut visit, &mut Err).map_err(|e| osx::wrap("list revisions", e))?;
        }
        Ok(out)
    }

    /// Total allocated disk bytes across materialized files under `<root>/models`.
    pub fn allocated(&self) -> io::Result<i64> {
        let mut total = 0i64;
        let mut visit = |path: &str, _: &str, ft: FileType| -> io::Result<()> {
            if ft.is_file() {
                total += allocated_path(path);
            }
            Ok(())
        };
        let mut on_err = |e: io::Error| match e.kind() {
            io::ErrorKind::NotFound => Ok(()),
            _ => Err(e),
        };
        walk_dir(
            &osx::join(&[self.root(), "models"]),
            &mut visit,
            &mut on_err,
        )?;
        Ok(total)
    }

    /// Allocated disk bytes for a single file within a revision (0 if missing or invalid).
    pub fn file_allocated(&self, model: &str, revision: &str, rel_path: &str) -> i64 {
        match self.checked_file_path(model, revision, rel_path) {
            Ok(p) => allocated_path(&p),
            Err(_) => 0,
        }
    }

    /// Deletes a revision's files (`paths`), side hashes, state, and manifest,
    /// then prunes any empty directories left behind. Validates all paths and
    /// containment under the store root before deleting anything.
    pub fn remove_revision<S: AsRef<str>>(
        &self,
        model: &str,
        revision: &str,
        paths: &[S],
    ) -> io::Result<()> {
        let state_path = self.checked_state_path(model, revision)?;
        let manifest_path = self.checked_manifest_path(model, revision)?;
        let mut file_paths = Vec::with_capacity(paths.len());
        let mut hash_paths = Vec::with_capacity(paths.len());
        for p in paths {
            file_paths.push(self.checked_file_path(model, revision, p.as_ref())?);
            hash_paths.push(self.checked_hashes_path(model, revision, p.as_ref())?);
        }

        let mut errs = Vec::new();
        for fp in &file_paths {
            if let Err(e) = osx::remove_if_exists(fp) {
                errs.push(e);
            }
            self.prune_dirs(&osx::dir_of(fp));
        }
        for hp in &hash_paths {
            if let Err(e) = osx::remove_if_exists(hp) {
                errs.push(e);
            }
            self.prune_dirs(&osx::dir_of(hp));
        }
        for p in [state_path, manifest_path] {
            if let Err(e) = osx::remove_if_exists(&p) {
                errs.push(e);
            }
            self.prune_dirs(&osx::dir_of(&p));
        }
        osx::join_errors(errs)
    }

    /// Deletes everything the store holds for `model@revision`: its files,
    /// side hashes, state, manifest, and any temporary files an interrupted
    /// write left. Works without a manifest, so it also clears orphans. Never
    /// follows symlinks, and refuses when a per-model directory is one.
    /// Reports whether anything was there.
    pub fn purge_revision(&self, model: &str, revision: &str) -> io::Result<bool> {
        let rev_dir = format!("{revision}.d");
        let files = self.checked_model_dir(model, revision)?;
        let hashes = self.checked_subpath("hashes", &[model, &rev_dir])?;
        let manifest = self.checked_manifest_path(model, revision)?;
        let state = self.checked_state_path(model, revision)?;
        let (mut found, mut errs) = (false, Vec::new());
        for p in [&files, &hashes, &manifest, &state] {
            match purge_entry(p) {
                Ok(f) => found |= f,
                Err(e) => errs.push(e),
            }
        }
        for p in [&manifest, &state] {
            let (dir, tmp) = (osx::dir_of(p), format!(".{}.", osx::base_of(p)));
            let Ok(rd) = std::fs::read_dir(&dir) else {
                continue;
            };
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if name.starts_with(&tmp) && name.ends_with(".tmp") {
                    match purge_entry(&osx::join(&[&dir, &name])) {
                        Ok(f) => found |= f,
                        Err(e) => errs.push(e),
                    }
                }
            }
        }
        for p in [&files, &hashes, &manifest, &state] {
            self.prune_dirs(&osx::dir_of(p));
        }
        osx::join_errors(errs).map(|()| found)
    }

    /// Removes `dir` and empty ancestor directories up to the store's top directories.
    fn prune_dirs(&self, dir: &str) {
        let root = self.root();
        let mut stop: Vec<String> = vec![root.to_string()];
        for sub in ["manifests", "models", "state", "hashes"] {
            stop.push(osx::join(&[root, sub]));
        }
        let prefix = if root == "/" {
            "/".to_string()
        } else {
            format!("{root}/")
        };
        let mut dir = dir.to_string();
        while !stop.contains(&dir) && dir.starts_with(&prefix) {
            if std::fs::remove_dir(&dir).is_err() {
                return;
            }
            dir = osx::dir_of(&dir);
        }
    }

    /// Filesystem block size of the store, falling back to 4096 bytes.
    pub fn block_size(&self) -> i64 {
        match statfs(self.root()) {
            Ok((bsize, ..)) if bsize > 0 => bsize,
            _ => 4096,
        }
    }

    /// Bytes the filesystem of the store has available to this process.
    pub fn available(&self) -> io::Result<i64> {
        let (bsize, _, avail) = statfs(self.root())?;
        Ok(avail as i64 * bsize)
    }

    /// Reclaims disk space for segment `i` of `fm` by punching a hole, or
    /// removes the file when `last_held` is true.
    pub fn free_segment(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        i: usize,
        last_held: bool,
    ) -> io::Result<()> {
        self.free_segments(model, revision, fm, &[[i, i + 1]], last_held)
    }

    /// Reclaims disk space for each half-open segment range in `runs`, or
    /// removes the file when `last_held` is true.
    pub fn free_segments(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        runs: &[[usize; 2]],
        last_held: bool,
    ) -> io::Result<()> {
        let path = self.checked_file_path(model, revision, &fm.path)?;
        if last_held {
            return osx::remove_if_exists(&path);
        }
        let f = match open_regular_rw(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let mut errs = Vec::new();
        for r in runs {
            if r[0] >= r[1] {
                continue;
            }
            let (start, _) = fm.segment_bounds(r[0]);
            let (_, end) = fm.segment_bounds(r[1] - 1);
            if let Err(e) = punch_hole(&f, start, end - start) {
                errs.push(e);
            }
        }
        osx::join_errors(errs)
    }
}

/// Opens `path` read-write without following symlinks and verifies it is a regular file.
fn open_regular_rw(path: &str) -> io::Result<std::fs::File> {
    let fl = Flags {
        read: true,
        write: true,
        nofollow: true,
        ..Flags::default()
    };
    let f = osx::open_file(path, fl)?;
    match f.metadata() {
        Ok(md) if md.file_type().is_file() => Ok(f),
        _ => Err(osx::other(format!("{path} is not a regular file"))),
    }
}

/// Parses a disk budget: a byte size with an optional K/M/G/T suffix (powers
/// of 1024, with optional B/iB) or a percentage of the filesystem containing
/// `dir`. Empty or `"0"` means no budget (0).
pub fn parse_budget(s: &str, dir: &Path) -> Result<i64, String> {
    parse_size("disk budget", s, dir)
}

/// Parses a free-space floor like [`parse_budget`]; a percentage is of the
/// filesystem's total size. Empty or `"0"` means no floor (0).
pub fn parse_min_free(s: &str, dir: &Path) -> Result<i64, String> {
    parse_size("min free", s, dir)
}

fn parse_size(what: &str, s: &str, dir: &Path) -> Result<i64, String> {
    let s = s.trim();
    if s.is_empty() || s == "0" {
        return Ok(0);
    }
    if let Some(pct) = s.strip_suffix('%') {
        let p = parse_float(pct);
        let Some(p) = p.filter(|p| *p > 0.0 && *p <= 100.0) else {
            return Err(format!(
                "{what} {}: want a percentage above 0 and at most 100",
                osx::quote(s)
            ));
        };
        let d = dir.to_string_lossy();
        let (bsize, blocks, _) =
            statfs(&d).map_err(|e| format!("{what}: size of the filesystem of {d}: {e}"))?;
        let total = blocks as f64 * bsize as f64;
        return Ok((total * p / 100.0) as i64);
    }
    parse_bytes(s).map_err(|_| {
        format!(
            "{what} {}: want bytes (such as 500G) or a percentage (such as 80%)",
            osx::quote(s)
        )
    })
}

fn parse_float(s: &str) -> Option<f64> {
    if s.is_empty() || s.contains('_') {
        return None;
    }
    s.parse::<f64>().ok().filter(|v| !v.is_nan())
}

/// Parses a byte count with an optional K/M/G/T suffix (powers of 1024,
/// with optional B/iB). An empty string parses as 0.
pub fn parse_bytes(s: &str) -> Result<i64, String> {
    let s = s.trim();
    if s.is_empty() {
        return Ok(0);
    }
    let upper = s.to_uppercase();
    let mut num = upper.strip_suffix('B').unwrap_or(&upper);
    num = num.strip_suffix('I').unwrap_or(num);
    let mut mult: i64 = 1;
    if let Some(last) = num.bytes().last()
        && let Some(i) = b"KMGT".iter().position(|c| *c == last)
    {
        mult = 1 << (10 * (i + 1));
        num = &num[..num.len() - 1];
    }
    match parse_float(num.trim()) {
        Some(v) if v >= 0.0 && v * (mult as f64) < i64::MAX as f64 => Ok((v * mult as f64) as i64),
        _ => Err(format!(
            "{} is not a byte count (such as 500G)",
            osx::quote(s)
        )),
    }
}
