//! Compact string quoting and OS error formatting helpers.

use std::fmt::Write as _;

/// Double-quoted string escaping for diagnostic messages.
pub fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x0b' => out.push_str("\\v"),
            c if c.is_ascii() && !(' '..='~').contains(&c) => {
                let _ = write!(out, "\\x{:02x}", u32::from(c));
            }
            c if c.is_ascii() || c.escape_debug().next() != Some('\\') => out.push(c),
            c if u32::from(c) < 0x10000 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => {
                let _ = write!(out, "\\U{:08x}", u32::from(c));
            }
        }
    }
    out.push('"');
    out
}

/// The text of an OS error as Go's `syscall.Errno` writes it: lower case,
/// without Rust's ` (os error N)` suffix.
pub fn os_error(err: &std::io::Error) -> String {
    let s = err.to_string();
    let s = match s.rfind(" (os error ") {
        Some(i) if err.raw_os_error().is_some() => s[..i].to_string(),
        _ => s,
    };
    let mut cs = s.chars();
    match cs.next() {
        Some(first) if err.raw_os_error().is_some() => first.to_lowercase().chain(cs).collect(),
        _ => s,
    }
}

/// Go's `*fs.PathError` text: `op path: err`.
pub fn path_error(op: &str, path: &std::path::Path, err: &std::io::Error) -> String {
    format!("{op} {}: {}", path.display(), os_error(err))
}

/// The OS text of "file not found" that tests expect: ENOENT on Unix,
/// ERROR_FILE_NOT_FOUND on Windows.
#[cfg(test)]
pub(crate) const NOT_FOUND: &str = if cfg!(windows) {
    "the system cannot find the file specified."
} else {
    "no such file or directory"
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_like_go() {
        assert_eq!(quote("a\"b\\c"), r#""a\"b\\c""#);
        assert_eq!(quote("x\ny\t\x01"), r#""x\ny\t\x01""#);
        assert_eq!(quote("☺"), "\"☺\"");
        assert_eq!(quote("\u{85}"), r#""\u0085""#);
    }

    #[test]
    fn path_error_like_go() {
        let err = std::io::Error::from_raw_os_error(libc::ENOENT);
        assert_eq!(
            path_error("open", std::path::Path::new("/x"), &err),
            format!("open /x: {NOT_FOUND}")
        );
    }
}
