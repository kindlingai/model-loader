//! JSON serialization and on-disk state schemas for the local content store.

use std::collections::BTreeMap;
use std::io;

use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::ser::{CompactFormatter, Formatter, PrettyFormatter};
use time::OffsetDateTime;

use super::manifest::MAX_SEGMENTS_PER_FILE;
use super::state::{
    FileState, T_MANIFEST, T_ORIGIN, T_P2P, T_REQUESTER, runs, trust_code, trust_name,
};

/// Encodes `v` as JSON with HTML-safe string escaping (`<`, `>`, `&`, U+2028,
/// U+2029) and no trailing newline.
pub fn to_go_json<T: Serialize + ?Sized>(v: &T, indent: bool) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(256);
    let r = if indent {
        let mut ser = serde_json::Serializer::with_formatter(
            &mut out,
            HtmlEscapedFormatter(PrettyFormatter::with_indent(b"  ")),
        );
        v.serialize(&mut ser)
    } else {
        let mut ser = serde_json::Serializer::with_formatter(
            &mut out,
            HtmlEscapedFormatter(CompactFormatter),
        );
        v.serialize(&mut ser)
    };
    r.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(out)
}

/// JSON formatter that escapes `<`, `>`, `&`, U+2028, and U+2029 in strings.
struct HtmlEscapedFormatter<F>(F);

impl<F: Formatter> Formatter for HtmlEscapedFormatter<F> {
    fn begin_array<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.begin_array(w)
    }
    fn end_array<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.end_array(w)
    }
    fn begin_array_value<W: ?Sized + io::Write>(
        &mut self,
        w: &mut W,
        first: bool,
    ) -> io::Result<()> {
        self.0.begin_array_value(w, first)
    }
    fn end_array_value<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.end_array_value(w)
    }
    fn begin_object<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.begin_object(w)
    }
    fn end_object<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.end_object(w)
    }
    fn begin_object_key<W: ?Sized + io::Write>(
        &mut self,
        w: &mut W,
        first: bool,
    ) -> io::Result<()> {
        self.0.begin_object_key(w, first)
    }
    fn end_object_key<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.end_object_key(w)
    }
    fn begin_object_value<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.begin_object_value(w)
    }
    fn end_object_value<W: ?Sized + io::Write>(&mut self, w: &mut W) -> io::Result<()> {
        self.0.end_object_value(w)
    }

    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        w: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut start = 0;
        for (i, c) in fragment.char_indices() {
            let esc: &[u8] = match c {
                '<' => b"\\u003c",
                '>' => b"\\u003e",
                '&' => b"\\u0026",
                '\u{2028}' => b"\\u2028",
                '\u{2029}' => b"\\u2029",
                _ => continue,
            };
            w.write_all(&fragment.as_bytes()[start..i])?;
            w.write_all(esc)?;
            start = i + c.len_utf8();
        }
        w.write_all(&fragment.as_bytes()[start..])
    }
}

/// Deserializes a JSON value, turning `null` into `T::default()`.
pub(crate) fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// Serializes an empty slice as `null` for on-disk schema compatibility.
pub(crate) fn nil_if_empty<S, T>(v: &[T], s: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
    T: Serialize,
{
    if v.is_empty() {
        s.serialize_none()
    } else {
        v.serialize(s)
    }
}

/// A two-element integer range `[start, end)` tolerant of null or short arrays.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Pair(pub [i64; 2]);

impl Serialize for Pair {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}

impl<'de> Deserialize<'de> for Pair {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Pair;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an array of two integers")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Pair, E> {
                Ok(Pair::default())
            }
            fn visit_none<E: de::Error>(self) -> Result<Pair, E> {
                Ok(Pair::default())
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Pair, A::Error> {
                let mut out = [0i64; 2];
                let mut i = 0;
                while let Some(v) = seq.next_element::<Option<i64>>()? {
                    if i < 2 {
                        out[i] = v.unwrap_or(0);
                    }
                    i += 1;
                }
                Ok(Pair(out))
            }
        }
        d.deserialize_any(V)
    }
}

/// Zero timestamp (`0001-01-01T00:00:00Z`).
pub(crate) fn go_zero_time() -> OffsetDateTime {
    crate::request::gotime::ZERO
}

/// Formats `t` as RFC 3339 with trimmed fractional nanoseconds.
pub fn format_rfc3339_nano(t: OffsetDateTime) -> String {
    crate::request::gotime::format(&t)
}

/// Serde adapter for RFC 3339 timestamps.
pub(crate) mod go_time {
    pub(crate) use crate::request::gotime::{deserialize, serialize};
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// On-disk representation of [`FileState`].
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct FileStateJson {
    #[serde(deserialize_with = "null_default")]
    path: String,
    #[serde(deserialize_with = "null_default")]
    complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    segments_done: Option<Option<Vec<bool>>>,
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

/// On-disk representation of [`super::RevisionState`].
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

fn pairs(runs: &[[usize; 2]]) -> Vec<Pair> {
    runs.iter()
        .map(|r| Pair([r[0] as i64, r[1] as i64]))
        .collect()
}

/// Unpacks half-open index ranges into a dense bool vector of at least `n`
/// entries, ignoring malformed ranges or indices above [`MAX_SEGMENTS_PER_FILE`].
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

impl Serialize for FileState {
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
                for c in [T_ORIGIN, T_REQUESTER, T_P2P] {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn html_escaping() {
        let got = to_go_json(&"a<b>&c\u{2028}\u{8}\u{1}\"", false).unwrap();
        assert_eq!(
            String::from_utf8(got).unwrap(),
            r#""a\u003cb\u003e\u0026c\u2028\b\u0001\"""#
        );
    }

    #[test]
    fn rfc3339_formatting() {
        let t = time::macros::datetime!(2026-12-09 10:11:12.1234 UTC);
        assert_eq!(format_rfc3339_nano(t), "2026-12-09T10:11:12.1234Z");
        let t = time::macros::datetime!(2026-12-09 10:11:12 +05:30);
        assert_eq!(format_rfc3339_nano(t), "2026-12-09T10:11:12+05:30");
        assert_eq!(format_rfc3339_nano(go_zero_time()), "0001-01-01T00:00:00Z");
    }

    #[test]
    fn pair_deserialization() {
        let p: Vec<Pair> = serde_json::from_str("[[1,2],[3],[4,5,6],null]").unwrap();
        assert_eq!(
            p,
            vec![Pair([1, 2]), Pair([3, 0]), Pair([4, 5]), Pair([0, 0])]
        );
    }
}
