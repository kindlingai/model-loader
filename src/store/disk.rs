//! Disk use of the store: listing and removing revisions, allocated
//! blocks, punching out evicted segments, and disk budgets. Port of
//! `disk.go`.

use std::collections::HashSet;
use std::ffi::CString;
use std::fs::FileType;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use serde::Deserialize;

use super::Store;
use super::json::null_default;
use super::manifest::{FileManifest, unmarshal_json_file};
use super::osx::{self, Flags};
use super::punch::punch_hole;

/// Names one model revision in the store.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RevisionRef {
    /// The model.
    pub model: String,
    /// The revision.
    pub revision: String,
}

impl RevisionRef {
    /// A reference to model@revision.
    pub fn new(model: impl Into<String>, revision: impl Into<String>) -> RevisionRef {
        RevisionRef {
            model: model.into(),
            revision: revision.into(),
        }
    }
}

/// Walks the tree at `root` as Go's `filepath.WalkDir`: lexical order,
/// symlinks not followed. `visit` sees every entry; `on_err` sees each
/// error, and skips what it could not read by returning Ok.
fn walk_dir(
    root: &str,
    visit: &mut dyn FnMut(&str, &str, FileType) -> io::Result<()>,
    on_err: &mut dyn FnMut(io::Error) -> io::Result<()>,
) -> io::Result<()> {
    match std::fs::symlink_metadata(root) {
        Ok(md) => walk_entry(root, &osx_base(root), md.file_type(), visit, on_err),
        Err(e) => on_err(osx::path_err("lstat", root, e)),
    }
}

fn osx_base(p: &str) -> String {
    p.rsplit('/').next().unwrap_or(p).to_string()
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

/// The fields of a manifest or state file that name its revision.
#[derive(Deserialize, Default)]
#[serde(default)]
struct Id {
    #[serde(deserialize_with = "null_default")]
    model: String,
    #[serde(deserialize_with = "null_default")]
    revision: String,
}

fn allocated_path(path: &str) -> i64 {
    match std::fs::symlink_metadata(path) {
        Ok(md) => md.blocks() as i64 * 512,
        Err(_) => 0,
    }
}

/// `statfs(2)` of `path`: block size and total blocks.
fn statfs(path: &str) -> io::Result<(i64, u64)> {
    let c = CString::new(path).map_err(|_| osx::errno(libc::EINVAL))?;
    // SAFETY: statfs writes a struct statfs we own, for a NUL-terminated
    // path that lives across the call.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    if unsafe { libc::statfs(c.as_ptr(), &mut st) } != 0 {
        return Err(osx::last_errno());
    }
    #[allow(clippy::unnecessary_cast)] // the field types differ by platform
    Ok((st.f_bsize as i64, st.f_blocks as u64))
}

impl Store {
    /// Every model revision the store has a manifest or state for. Each is
    /// named as its manifest or state file names it, not by its path: a
    /// revision may itself contain a slash.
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
                    return Ok(()); // not ours, or half written: leave it be.
                };
                if id.model.is_empty() || id.revision.is_empty() {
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

    /// The disk space the store's model files take: the blocks the
    /// filesystem has allocated to them, so sparse files count only what is
    /// written, and bytes written but never verified count too.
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

    /// The disk space one file of a revision takes.
    pub fn file_allocated(&self, model: &str, revision: &str, rel_path: &str) -> i64 {
        allocated_path(&self.file_path_str(model, revision, rel_path))
    }

    /// Deletes a revision: the files `paths` names, its state and its
    /// manifest, and then the directories that leaves empty. It deletes
    /// only those files, never a whole directory: the files of a revision
    /// with a slash in its name ("refs/pr/1") are under the directory of
    /// another ("refs").
    pub fn remove_revision<S: AsRef<str>>(
        &self,
        model: &str,
        revision: &str,
        paths: &[S],
    ) -> io::Result<()> {
        let mut errs = Vec::new();
        for p in paths {
            let fp = self.file_path_str(model, revision, p.as_ref());
            if let Err(e) = osx::remove_if_exists(&fp) {
                errs.push(e);
            }
            self.prune_dirs(&osx::dir_of(&fp));
        }
        for p in paths {
            let hp = self.hashes_path(model, revision, p.as_ref());
            if let Err(e) = osx::remove_if_exists(&hp) {
                errs.push(e);
            }
            self.prune_dirs(&osx::dir_of(&hp));
        }
        for p in [
            self.state_path(model, revision),
            self.manifest_path(model, revision),
        ] {
            if let Err(e) = osx::remove_if_exists(&p) {
                errs.push(e);
            }
            self.prune_dirs(&osx::dir_of(&p));
        }
        osx::join_errors(errs)
    }

    /// Removes `dir` and its parents while they are empty, up to the
    /// store's top directories.
    fn prune_dirs(&self, dir: &str) {
        let root = self.root();
        let mut stop: Vec<String> = vec![root.to_string()];
        for sub in ["manifests", "models", "state", "hashes"] {
            stop.push(osx::join(&[root, sub]));
        }
        let prefix = format!("{root}/");
        let mut dir = dir.to_string();
        while !stop.contains(&dir) && dir.starts_with(&prefix) {
            if std::fs::remove_dir(&dir).is_err() {
                return; // not empty, or gone
            }
            dir = osx::dir_of(&dir);
        }
    }

    /// The filesystem block size of the store, the unit the store's use is
    /// counted in; 4096 if it cannot tell.
    pub fn block_size(&self) -> i64 {
        match statfs(self.root()) {
            Ok((bsize, _)) if bsize > 0 => bsize,
            _ => 4096,
        }
    }

    /// Gives the disk space of segment `i` of fm back to the filesystem: it
    /// punches a hole over the segment, so the file keeps its size and its
    /// other segments, or removes the file if none is left held
    /// (`last_held`). The caller drops the segment from the state, and
    /// saves it, first, and makes sure nothing is writing the file.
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

    /// [`Store::free_segment`] for every segment in `runs`, half-open
    /// ranges of segment indices, punching one hole per range.
    pub fn free_segments(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        runs: &[[usize; 2]],
        last_held: bool,
    ) -> io::Result<()> {
        let path = self.file_path_str(model, revision, &fm.path);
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

/// Opens `path` for writing without following a symlink, and only if it is
/// a regular file.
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

/// Reads a disk budget: a byte count with an optional K, M, G or T suffix
/// (powers of 1024, with or without a trailing B or iB), or a percentage
/// of the size of the filesystem `dir` is on, such as "80%". An empty
/// string or "0" is no budget, and returns 0.
pub fn parse_budget(s: &str, dir: &Path) -> Result<i64, String> {
    let s = s.trim();
    if s.is_empty() || s == "0" {
        return Ok(0);
    }
    if let Some(pct) = s.strip_suffix('%') {
        let p = parse_float(pct);
        let Some(p) = p.filter(|p| *p > 0.0 && *p <= 100.0) else {
            return Err(format!(
                "disk budget {}: want a percentage above 0 and at most 100",
                osx::quote(s)
            ));
        };
        let d = dir.to_string_lossy();
        let (bsize, blocks) =
            statfs(&d).map_err(|e| format!("disk budget: size of the filesystem of {d}: {e}"))?;
        let total = blocks as f64 * bsize as f64;
        return Ok((total * p / 100.0) as i64);
    }
    parse_bytes(s).map_err(|_| {
        format!(
            "disk budget {}: want bytes (such as 500G) or a percentage (such as 80%)",
            osx::quote(s)
        )
    })
}

/// Go's `strconv.ParseFloat(s, 64)` for the forms a budget takes; `None`
/// for what it rejects (and for NaN, which no budget means).
fn parse_float(s: &str) -> Option<f64> {
    if s.is_empty() || s.contains('_') {
        return None;
    }
    s.parse::<f64>().ok().filter(|v| !v.is_nan())
}

/// Parses a byte count: a number with an optional K, M, G or T suffix
/// (powers of 1024, with or without a trailing B or iB), such as 500G or
/// 1.5M. An empty string is 0.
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
