//! Filesystem, path, and OS error helpers for the local content store.

use std::fmt;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::{FileExt as _, OpenOptionsExt};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Positional reads and writes that leave the file cursor alone on Unix.
#[cfg(unix)]
pub(crate) use std::os::unix::fs::FileExt as FileAt;

/// Positional reads and writes on Windows, whose `seek_read`/`seek_write`
/// move the cursor: never mix them with cursor I/O on the same handle.
#[cfg(windows)]
pub(crate) trait FileAt {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    // Only the tests read exactly; production reads loop over `read_at`.
    #[cfg(test)]
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;
}

#[cfg(windows)]
impl FileAt for File {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.seek_read(buf, offset)
    }

    #[cfg(test)]
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match self.seek_read(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn write_all_at(&self, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match self.seek_write(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    buf = &buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Locks `m`, recovering from poisoning.
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns the shortest lexically equivalent slash-separated path.
pub(crate) fn clean(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let rooted = p.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for c in p.split('/') {
        match c {
            "" | "." => {}
            ".." => {
                if parts.last().is_some_and(|l| *l != "..") {
                    parts.pop();
                } else if !rooted {
                    parts.push("..");
                }
            }
            _ => parts.push(c),
        }
    }
    let s = parts.join("/");
    if rooted {
        format!("/{s}")
    } else if s.is_empty() {
        ".".to_string()
    } else {
        s
    }
}

/// Joins non-empty slash-separated path elements and cleans the result.
pub(crate) fn join(elems: &[&str]) -> String {
    let parts: Vec<&str> = elems.iter().copied().filter(|e| !e.is_empty()).collect();
    if parts.is_empty() {
        return String::new();
    }
    clean(&parts.join("/"))
}

/// Returns all but the last element of a slash-separated path, cleaned.
pub(crate) fn dir_of(p: &str) -> String {
    match p.rfind('/') {
        Some(i) => clean(&p[..=i]),
        None => ".".to_string(),
    }
}

/// Returns the final element of a slash-separated path.
pub(crate) fn base_of(p: &str) -> &str {
    p.rsplit('/').next().unwrap_or(p)
}

/// Formats an OS error without Rust's `(os error N)` suffix, lower-cased.
pub(crate) fn go_text(e: &io::Error) -> String {
    crate::catalog::gofmt::os_error(e)
}

/// An OS error associated with an operation and path.
#[derive(Debug)]
pub struct PathError {
    op: &'static str,
    path: String,
    err: io::Error,
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.op, self.path, go_text(&self.err))
    }
}

impl std::error::Error for PathError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.err)
    }
}

/// Wraps `err` with `op` and `path`, preserving its [`io::ErrorKind`].
pub(crate) fn path_err(op: &'static str, path: &str, err: io::Error) -> io::Error {
    io::Error::new(
        err.kind(),
        PathError {
            op,
            path: path.to_string(),
            err,
        },
    )
}

/// A bare errno formatted consistently with [`PathError`].
#[derive(Debug)]
pub struct Errno(io::Error);

impl fmt::Display for Errno {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&go_text(&self.0))
    }
}

impl std::error::Error for Errno {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// Converts a raw errno code to an [`io::Error`].
pub(crate) fn errno(code: i32) -> io::Error {
    let e = io::Error::from_raw_os_error(code);
    io::Error::new(e.kind(), Errno(e))
}

/// Prefixes an [`io::Error`] message while keeping its [`io::ErrorKind`].
pub(crate) fn wrap(prefix: impl fmt::Display, e: io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{prefix}: {e}"))
}

/// Constructs an [`io::Error`] of kind `Other`.
pub(crate) fn other(msg: impl Into<String>) -> io::Error {
    io::Error::other(msg.into())
}

/// Combines multiple errors into one newline-separated error.
pub(crate) fn join_errors(errs: Vec<io::Error>) -> io::Result<()> {
    let Some(first) = errs.first() else {
        return Ok(());
    };
    if errs.len() == 1 {
        return Err(errs.into_iter().next().unwrap_or_else(|| other("")));
    }
    let kind = first.kind();
    let msg = errs
        .iter()
        .map(|e| e.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    Err(io::Error::new(kind, msg))
}

/// Double-quotes a string with escape sequences for diagnostic messages.
pub(crate) fn quote(s: &str) -> String {
    crate::catalog::gofmt::quote(s)
}

/// Creates `dir` and any missing parent directories with mode 0755.
pub(crate) fn mkdir_all(dir: &str) -> io::Result<()> {
    let mut b = DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    b.mode(0o755);
    b.create(dir).map_err(|e| path_err("mkdir", dir, e))
}

/// Makes `o` create files with mode 0644 where modes exist.
fn mode_644(o: &mut OpenOptions) {
    #[cfg(unix)]
    o.mode(0o644);
    #[cfg(windows)]
    let _ = o;
}

/// Makes `o` open a symlink itself rather than follow it: `O_NOFOLLOW`, or on
/// Windows `FILE_FLAG_OPEN_REPARSE_POINT`.
fn nofollow(o: &mut OpenOptions) {
    #[cfg(unix)]
    o.custom_flags(libc::O_NOFOLLOW);
    #[cfg(windows)]
    o.custom_flags(0x0020_0000);
}

/// Open flags for [`open_file`].
#[derive(Clone, Copy, Default)]
pub(crate) struct Flags {
    pub write: bool,
    pub read: bool,
    pub create: bool,
    pub truncate: bool,
    pub nofollow: bool,
}

/// Opens a file with mode 0644 on creation.
pub(crate) fn open_file(path: &str, fl: Flags) -> io::Result<File> {
    let mut o = OpenOptions::new();
    o.read(fl.read || !fl.write)
        .write(fl.write)
        .create(fl.create)
        .truncate(fl.truncate);
    mode_644(&mut o);
    if fl.nofollow {
        nofollow(&mut o);
    }
    o.open(path).map_err(|e| path_err("open", path, e))
}

/// Opens a file read-only without following symlinks.
pub(crate) fn open_read(path: &str) -> io::Result<File> {
    open_file(
        path,
        Flags {
            nofollow: true,
            ..Flags::default()
        },
    )
}

/// Reads into `buf` at `off` until full, EOF, or an error occurs.
pub(crate) fn read_full_at(f: &File, buf: &mut [u8], off: u64) -> (usize, Option<io::Error>) {
    let mut got = 0;
    while got < buf.len() {
        match f.read_at(&mut buf[got..], off + got as u64) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return (got, Some(e)),
        }
    }
    (got, None)
}

/// Removes a file or empty directory.
pub(crate) fn remove(path: &str) -> io::Result<()> {
    let r = match std::fs::symlink_metadata(path) {
        Ok(md) if md.is_dir() => std::fs::remove_dir(path),
        _ => std::fs::remove_file(path),
    };
    r.map_err(|e| path_err("remove", path, e))
}

/// Removes `path`, ignoring `NotFound`.
pub(crate) fn remove_if_exists(path: &str) -> io::Result<()> {
    match remove(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Atomically renames `from` to `to`.
pub(crate) fn rename(from: &str, to: &str) -> io::Result<()> {
    std::fs::rename(from, to)
        .map_err(|e| io::Error::new(e.kind(), format!("rename {from} {to}: {}", go_text(&e))))
}

/// Flushes directory metadata for `dir` so renames and new entries survive crashes.
pub(crate) fn sync_dir(dir: &str) -> io::Result<()> {
    // shortcut: Windows cannot fsync a directory handle through std, so renames are not flushed; add a FILE_FLAG_BACKUP_SEMANTICS open if crash-durable renames are needed there
    #[cfg(windows)]
    {
        let _ = dir;
        Ok(())
    }
    #[cfg(unix)]
    {
        sync_dir_unix(dir)
    }
}

#[cfg(unix)]
fn sync_dir_unix(dir: &str) -> io::Result<()> {
    let d = File::open(dir).map_err(|e| path_err("open", dir, e))?;
    d.sync_all().map_err(|e| path_err("sync", dir, e))
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Removes a temporary file on drop unless disarmed after rename.
struct RemoveOnDrop {
    path: String,
    active: bool,
}

impl RemoveOnDrop {
    fn new(path: String) -> Self {
        Self { path, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if self.active {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Creates a unique dot-prefixed temporary file in `dir` with `O_CREAT|O_EXCL|O_NOFOLLOW`.
fn create_unique_temp(dir: &str, base: &str) -> io::Result<(String, File)> {
    let pid = std::process::id();
    let mut last_err = None;
    for _ in 0..1024 {
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".{base}.{pid}.{seq}.tmp");
        let tmp_path = join(&[dir, &tmp_name]);
        let mut o = OpenOptions::new();
        o.write(true).create_new(true);
        mode_644(&mut o);
        nofollow(&mut o);
        match o.open(&tmp_path) {
            Ok(f) => return Ok((tmp_path, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => last_err = Some(e),
            Err(e) => return Err(path_err("open", &tmp_path, e)),
        }
    }
    let e = last_err.unwrap_or_else(|| io::Error::from(io::ErrorKind::AlreadyExists));
    Err(path_err("open", &join(&[dir, &format!(".{base}.tmp")]), e))
}

/// Durably writes `data` to `path` via a unique sibling temporary file,
/// `fsync`, atomic rename, and parent-directory `fsync`.
pub(crate) fn write_atomic(path: &str, data: &[u8]) -> io::Result<()> {
    write_atomic_with(path, |tmp_path, f| {
        f.write_all(data)
            .map_err(|e| path_err("write", tmp_path, e))
    })
}

/// Durably streams `src` to `path` via a unique sibling temporary file,
/// `fsync`, atomic rename, and parent-directory `fsync`.
pub(crate) fn write_atomic_reader(path: &str, src: &mut dyn Read) -> io::Result<()> {
    write_atomic_with(path, |tmp_path, f| {
        io::copy(src, f)
            .map(|_| ())
            .map_err(|e| path_err("copy", tmp_path, e))
    })
}

fn write_atomic_with(
    path: &str,
    write_fn: impl FnOnce(&str, &mut File) -> io::Result<()>,
) -> io::Result<()> {
    let dir = dir_of(path);
    let base = base_of(path);
    let (tmp_path, mut tmp) = create_unique_temp(&dir, base)?;
    let mut cleanup = RemoveOnDrop::new(tmp_path.clone());
    write_fn(&tmp_path, &mut tmp)?;
    tmp.sync_all().map_err(|e| path_err("sync", &tmp_path, e))?;
    drop(tmp);
    rename(&tmp_path, path)?;
    cleanup.disarm();
    sync_dir(&dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_paths() {
        for (input, want) in [
            ("", "."),
            ("a/b", "a/b"),
            ("a//b", "a/b"),
            ("a/./b/", "a/b"),
            ("a/../../b", "../b"),
            ("/../a", "/a"),
            ("/", "/"),
            ("..", ".."),
            ("a/..", "."),
        ] {
            assert_eq!(clean(input), want, "clean({input:?})");
        }
        assert_eq!(
            join(&["/s", "models", "m", "refs/pr/1", "a/b"]),
            "/s/models/m/refs/pr/1/a/b"
        );
        assert_eq!(join(&["/s", "", "/etc"]), "/s/etc");
        assert_eq!(dir_of("/s/a/b"), "/s/a");
        assert_eq!(dir_of("b"), ".");
        assert_eq!(dir_of("/b"), "/");
    }

    #[test]
    fn file_at_round_trip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("f");
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("open");
        let data: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        f.write_all_at(&data, 0).expect("write");
        let mut got = [0u8; 100];
        f.read_exact_at(&mut got, 1000).expect("read");
        assert_eq!(got[..], data[1000..1100]);
        f.write_all_at(b"hello", 10).expect("overwrite");
        let mut got = [0u8; 5];
        f.read_exact_at(&mut got, 10).expect("read back");
        assert_eq!(&got, b"hello");
        let mut past = [0u8; 8];
        let err = f.read_exact_at(&mut past, 4092).expect_err("past EOF");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn error_formatting() {
        let e = path_err("open", "/x", io::Error::from_raw_os_error(libc::ENOENT));
        assert_eq!(
            e.to_string(),
            format!("open /x: {}", crate::catalog::gofmt::NOT_FOUND)
        );
        assert_eq!(e.kind(), io::ErrorKind::NotFound);
        assert_eq!(quote("a\"b\n\u{1}"), r#""a\"b\n\x01""#);
        let joined = join_errors(vec![other("a"), other("b")]).unwrap_err();
        assert_eq!(joined.to_string(), "a\nb");
    }
}
