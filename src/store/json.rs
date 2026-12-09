//! JSON as Go's `encoding/json` writes and reads it, for the store's
//! manifest and state files.

use std::io;

use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::ser::{CompactFormatter, Formatter, PrettyFormatter};
use time::OffsetDateTime;

/// Marshals `v` as Go's `json.Marshal` (`indent` false) or
/// `json.MarshalIndent(v, "", "  ")` (`indent` true) does: `<`, `>`, `&`,
/// U+2028 and U+2029 in strings are escaped, and there is no trailing
/// newline.
pub fn to_go_json<T: Serialize + ?Sized>(v: &T, indent: bool) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(256);
    let r = if indent {
        let mut ser = serde_json::Serializer::with_formatter(
            &mut out,
            GoFormatter(PrettyFormatter::with_indent(b"  ")),
        );
        v.serialize(&mut ser)
    } else {
        let mut ser =
            serde_json::Serializer::with_formatter(&mut out, GoFormatter(CompactFormatter));
        v.serialize(&mut ser)
    };
    r.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(out)
}

/// A formatter that escapes strings as Go's does with HTML escaping on.
struct GoFormatter<F>(F);

impl<F: Formatter> Formatter for GoFormatter<F> {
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

/// Reads a value Go may have written as `null`, which Go leaves as the
/// zero value.
pub(crate) fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// Writes an empty list as `null`, as Go writes a nil slice: the lists
/// the Go package builds by appending to nil.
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

/// A Go `[2]int`: an array of two numbers. Read as Go reads one: extra
/// elements are dropped, missing ones (or `null`) are zero.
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

/// Go's zero `time.Time`, January 1 of year 1, UTC.
pub(crate) fn go_zero_time() -> OffsetDateTime {
    time::macros::datetime!(0001-01-01 0:00 UTC)
}

/// Formats `t` as Go's `time.RFC3339Nano`, the way Go marshals a
/// `time.Time`: nanoseconds with trailing zeros trimmed, and `Z` for a
/// zero offset.
pub fn format_rfc3339_nano(t: OffsetDateTime) -> String {
    let mut s = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        t.year(),
        u8::from(t.month()),
        t.day(),
        t.hour(),
        t.minute(),
        t.second()
    );
    let ns = t.nanosecond();
    if ns != 0 {
        let frac = format!("{ns:09}");
        s.push('.');
        s.push_str(frac.trim_end_matches('0'));
    }
    let off = t.offset().whole_seconds();
    if off == 0 {
        s.push('Z');
    } else {
        let sign = if off < 0 { '-' } else { '+' };
        let m = off.unsigned_abs() / 60;
        s.push_str(&format!("{sign}{:02}:{:02}", m / 60, m % 60));
    }
    s
}

/// Serde for a Go `time.Time` field.
pub(crate) mod go_time {
    use super::*;

    pub(crate) fn serialize<S: Serializer>(t: &OffsetDateTime, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format_rfc3339_nano(*t))
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<OffsetDateTime, D::Error> {
        match Option::<String>::deserialize(d)? {
            None => Ok(go_zero_time()),
            Some(s) => OffsetDateTime::parse(&s, &time::format_description::well_known::Rfc3339)
                .map_err(|e| de::Error::custom(format!("parsing time {:?}: {e}", s))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_as_go() {
        let got = to_go_json(&"a<b>&c\u{2028}\u{8}\u{1}\"", false).unwrap();
        assert_eq!(
            String::from_utf8(got).unwrap(),
            r#""a\u003cb\u003e\u0026c\u2028\b\u0001\"""#
        );
    }

    #[test]
    fn time_as_go() {
        let t = time::macros::datetime!(2026-12-09 10:11:12.1234 UTC);
        assert_eq!(format_rfc3339_nano(t), "2026-12-09T10:11:12.1234Z");
        let t = time::macros::datetime!(2026-12-09 10:11:12 +05:30);
        assert_eq!(format_rfc3339_nano(t), "2026-12-09T10:11:12+05:30");
        assert_eq!(format_rfc3339_nano(go_zero_time()), "0001-01-01T00:00:00Z");
    }

    #[test]
    fn pair_reads_as_go() {
        let p: Vec<Pair> = serde_json::from_str("[[1,2],[3],[4,5,6],null]").unwrap();
        assert_eq!(
            p,
            vec![Pair([1, 2]), Pair([3, 0]), Pair([4, 5]), Pair([0, 0])]
        );
    }
}
