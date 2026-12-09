//! Go-flavoured helpers the store needs to behave as the Go package does:
//! lexical paths as Go's `path.Clean`, `filepath.Join` and `filepath.Dir`,
//! OS errors worded as Go's `*fs.PathError`, `errors.Join`, `%q` quoting,
//! and the file reads and writes the store makes.

use std::fmt;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Locks `m`, ignoring poisoning: every value the store guards stays
/// consistent between statements.
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Go's `path.Clean`: the shortest lexically equivalent slash path.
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

/// Go's `filepath.Join` on Unix: the non-empty elements joined by `/`,
/// cleaned; "" if every element is empty.
pub(crate) fn join(elems: &[&str]) -> String {
    let parts: Vec<&str> = elems.iter().copied().filter(|e| !e.is_empty()).collect();
    if parts.is_empty() {
        return String::new();
    }
    clean(&parts.join("/"))
}

/// Go's `filepath.Dir` on Unix.
pub(crate) fn dir_of(p: &str) -> String {
    match p.rfind('/') {
        Some(i) => clean(&p[..=i]),
        None => ".".to_string(),
    }
}

/// Go's `path.IsAbs`.
pub(crate) fn is_abs(p: &str) -> bool {
    p.starts_with('/')
}

/// The text Go gives an OS error: the errno's message with a lower-case
/// first letter ("no such file or directory"), or the error's own text.
pub(crate) fn go_text(e: &io::Error) -> String {
    let Some(code) = e.raw_os_error() else {
        return e.to_string();
    };
    let s = io::Error::from_raw_os_error(code).to_string();
    let s = match s.rfind(" (os error ") {
        Some(i) => s[..i].to_string(),
        None => s,
    };
    let mut c = s.chars();
    match c.next() {
        Some(first) => first.to_lowercase().chain(c).collect(),
        None => s,
    }
}

/// An OS error on a path, worded as Go's `*fs.PathError`: "open /x: no
/// such file or directory". The cause is its source.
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

/// Wraps `err` as a Go `*fs.PathError` for `op` on `path`, keeping its kind.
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

/// A bare errno, worded as Go's `syscall.Errno`.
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

/// An errno as an `io::Error` worded as Go's.
pub(crate) fn errno(code: i32) -> io::Error {
    let e = io::Error::from_raw_os_error(code);
    io::Error::new(e.kind(), Errno(e))
}

/// The last errno as an `io::Error` worded as Go's.
pub(crate) fn last_errno() -> io::Error {
    errno(
        io::Error::last_os_error()
            .raw_os_error()
            .unwrap_or(libc::EIO),
    )
}

/// `fmt.Errorf("<prefix>: %w", e)`, keeping e's kind.
pub(crate) fn wrap(prefix: impl fmt::Display, e: io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{prefix}: {e}"))
}

/// An error with a message and no cause, as `errors.New` / `fmt.Errorf`.
pub(crate) fn other(msg: impl Into<String>) -> io::Error {
    io::Error::other(msg.into())
}

/// Go's `errors.Join`: nil for no errors, else their messages one per
/// line, with the first one's kind.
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

/// Go's `%q` of a string: double-quoted with Go escapes.
pub(crate) fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x80 && c.is_control() => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c if c.is_control() => {
                let v = c as u32;
                if v <= 0xffff {
                    out.push_str(&format!("\\u{v:04x}"));
                } else {
                    out.push_str(&format!("\\U{v:08x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// `os.MkdirAll(dir, 0o755)`.
pub(crate) fn mkdir_all(dir: &str) -> io::Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(0o755)
        .create(dir)
        .map_err(|e| path_err("mkdir", dir, e))
}

/// How to open a file, as the `os.O_*` flags Go passes.
#[derive(Clone, Copy, Default)]
pub(crate) struct Flags {
    pub write: bool,
    pub read: bool,
    pub create: bool,
    pub truncate: bool,
    pub nofollow: bool,
}

/// `os.OpenFile(path, flags, 0o644)`.
pub(crate) fn open_file(path: &str, fl: Flags) -> io::Result<File> {
    let mut o = OpenOptions::new();
    o.read(fl.read || !fl.write)
        .write(fl.write)
        .create(fl.create)
        .truncate(fl.truncate)
        .mode(0o644);
    if fl.nofollow {
        o.custom_flags(libc::O_NOFOLLOW);
    }
    o.open(path).map_err(|e| path_err("open", path, e))
}

/// `os.Open(path)`.
pub(crate) fn open_read(path: &str) -> io::Result<File> {
    open_file(path, Flags::default())
}

/// Reads into `buf` at `off` until it is full or the file ends, as Go's
/// `ReadAt`; returns how many bytes it read and the error that stopped
/// it early, if any.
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

/// `os.Remove(path)`.
pub(crate) fn remove(path: &str) -> io::Result<()> {
    let r = match std::fs::symlink_metadata(path) {
        Ok(md) if md.is_dir() => std::fs::remove_dir(path),
        _ => std::fs::remove_file(path),
    };
    r.map_err(|e| path_err("remove", path, e))
}

/// `os.Remove(path)`, an error unless it is gone already.
pub(crate) fn remove_if_exists(path: &str) -> io::Result<()> {
    match remove(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// `os.Rename(from, to)`, worded as Go's `*os.LinkError`.
pub(crate) fn rename(from: &str, to: &str) -> io::Result<()> {
    std::fs::rename(from, to)
        .map_err(|e| io::Error::new(e.kind(), format!("rename {from} {to}: {}", go_text(&e))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_as_go() {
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
    fn errors_as_go() {
        let e = path_err("open", "/x", io::Error::from_raw_os_error(libc::ENOENT));
        assert_eq!(e.to_string(), "open /x: no such file or directory");
        assert_eq!(e.kind(), io::ErrorKind::NotFound);
        assert_eq!(quote("a\"b\n\u{1}"), r#""a\"b\n\x01""#);
        let joined = join_errors(vec![other("a"), other("b")]).unwrap_err();
        assert_eq!(joined.to_string(), "a\nb");
    }
}
