//! Consumer checksums over byte ranges of a file.

use std::fmt;
use std::fs::File;
use std::io;

use super::hash_uncached;
use super::manifest::FileManifest;
use crate::xxh64;

/// A consumer's checksum for `length` bytes of a file at `offset`: their
/// XXH64 with seed 0. gr8 has one for every expert half in its index
/// slices.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RangeCheck {
    /// First byte.
    pub offset: i64,
    /// Number of bytes.
    pub length: i64,
    /// XXH64 (seed 0) of those bytes.
    pub xxh64: u64,
}

impl RangeCheck {
    /// Identifies the check, as `"offset+length=xxh64"`.
    pub fn key(&self) -> String {
        format!(
            "{}+{}={}",
            self.offset,
            self.length,
            xxh64::format(self.xxh64)
        )
    }

    /// Whether the check shares a byte with `[start, end)`.
    pub fn overlaps(&self, start: i64, end: i64) -> bool {
        if self.offset < 0 || self.length <= 0 {
            return false;
        }
        let check_end = self.offset.saturating_add(self.length);
        self.offset < end && check_end > start
    }

    /// The indices of the first and last segments of `fm` the check covers.
    pub fn segments(&self, fm: &FileManifest) -> (usize, usize) {
        let last = self.offset.saturating_add(self.length).saturating_sub(1);
        (fm.segment_index(self.offset), fm.segment_index(last))
    }

    /// Whether the check lies within `[start, end)`.
    pub fn inside(&self, start: i64, end: i64) -> bool {
        self.offset >= start
            && self.length > 0
            && self
                .offset
                .checked_add(self.length)
                .is_some_and(|e| e <= end)
    }
}

/// Reports whether the bytes of `c` on disk in `f` match its checksum,
/// dropping their pages from page cache afterwards.
pub fn check_range(f: &File, c: &RangeCheck) -> io::Result<bool> {
    let mut d = xxh64::Digest::new(0);
    hash_uncached(f, c.offset, c.length, &mut d)?;
    Ok(d.sum64() == c.xxh64)
}

/// Writes checks as an HTTP header value: `"offset+length=xxh64,..."`
/// with the checksum in hex.
pub fn format_checks(checks: &[RangeCheck]) -> String {
    checks
        .iter()
        .map(RangeCheck::key)
        .collect::<Vec<_>>()
        .join(",")
}

/// Bounds how many checks one request may carry.
const MAX_HEADER_CHECKS: usize = 4096;

/// Reads a header value [`format_checks`] wrote.
pub fn parse_checks(v: &str) -> Result<Vec<RangeCheck>, String> {
    if v.trim().is_empty() {
        return Ok(Vec::new());
    }
    let parts: Vec<&str> = v.split(',').collect();
    if parts.len() > MAX_HEADER_CHECKS {
        return Err(format!(
            "checks: {}, more than {MAX_HEADER_CHECKS}",
            parts.len()
        ));
    }
    let mut out = Vec::with_capacity(parts.len());
    for p in parts {
        let bad = || format!("checks: {}: want offset+length=xxh64", super::osx::quote(p));
        let (rng, sum) = p.trim().split_once('=').ok_or_else(bad)?;
        let (os, ls) = rng.split_once('+').ok_or_else(bad)?;
        let (Ok(off), Ok(n), Ok(x)) = (parse_int(os), parse_int(ls), xxh64::parse(sum)) else {
            return Err(bad());
        };
        if off < 0 || n <= 0 || off.checked_add(n).is_none() {
            return Err(bad());
        }
        out.push(RangeCheck {
            offset: off,
            length: n,
            xxh64: x,
        });
    }
    Ok(out)
}

/// Go's `strconv.ParseInt(s, 10, 64)`: an optional sign and decimal digits.
pub(crate) fn parse_int(s: &str) -> Result<i64, std::num::ParseIntError> {
    s.parse::<i64>()
}

/// A consumer's checksum did not match the bytes held for its range. It
/// is about that range, not the source: a source that answers with it is
/// not at fault, and other segments may still come from it. Go's
/// `store.ErrCheckFailed`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckFailed;

impl fmt::Display for CheckFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(ERR_CHECK_FAILED)
    }
}

impl std::error::Error for CheckFailed {}

/// The text of [`CheckFailed`].
pub const ERR_CHECK_FAILED: &str = "consumer checksum does not match";
