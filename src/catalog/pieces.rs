//! Partial selections: whole files matched by globs and byte ranges of
//! individual files.

use serde::{Deserialize, Serialize};

use super::gofmt::quote;
use super::{Model, nullable, path_match};

/// Part of one catalog model: some files, whole, and some byte ranges of
/// other files. A node holds a partial selection as sparse files, with every
/// range at its original offset.
///
/// The files named are every file `include` matches and `exclude` does not,
/// plus every file in `ranges`. With no `include` and no `ranges`, `include`
/// matches every file. A file in `ranges` is never excluded, and a file that
/// `include` also matches is held whole.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pieces {
    /// A catalog model name.
    #[serde(default, deserialize_with = "nullable")]
    pub model: String,
    /// One of the model's catalog revisions; empty means every revision of
    /// it in the catalog.
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "String::is_empty"
    )]
    pub revision: String,
    /// Globs over manifest paths: `*` matches within one path segment and
    /// `**` any number of segments.
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub include: Vec<String>,
    /// Globs of files not to hold, as `include`.
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub exclude: Vec<String>,
    /// Byte ranges of single files.
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub ranges: Vec<FileRanges>,
}

/// Byte ranges of one file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRanges {
    /// The file's manifest path.
    #[serde(default, deserialize_with = "nullable")]
    pub path: String,
    /// The ranges.
    #[serde(default, deserialize_with = "nullable")]
    pub ranges: Vec<ByteRange>,
}

/// `length` bytes of a file starting at `offset`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ByteRange {
    /// Start of the range.
    #[serde(default, deserialize_with = "nullable")]
    pub offset: i64,
    /// Length of the range.
    #[serde(default, deserialize_with = "nullable")]
    pub length: i64,
    /// If set, the XXH64 (seed 0) of exactly these bytes, in hex. A node
    /// checks the range against it before it holds or serves it.
    #[serde(
        default,
        deserialize_with = "nullable",
        skip_serializing_if = "String::is_empty"
    )]
    pub xxh64: String,
}

impl Pieces {
    /// Reports whether `self` names every file of its model, before `exclude`.
    pub fn all_files(&self) -> bool {
        self.include.is_empty() && self.ranges.is_empty()
    }

    /// Checks that `self` is well formed. It does not check it against a
    /// catalog or a manifest.
    pub fn validate(&self) -> Result<(), String> {
        if self.model.is_empty() {
            return Err("model is required".to_string());
        }
        for g in self.include.iter().chain(&self.exclude) {
            validate_glob(g)?;
        }
        for fr in &self.ranges {
            if fr.path.is_empty() {
                return Err("ranges: path is required".to_string());
            }
            if fr.ranges.is_empty() {
                return Err(format!("ranges: {}: no ranges", fr.path));
            }
            for r in &fr.ranges {
                if r.offset < 0 || r.length <= 0 || r.offset.checked_add(r.length).is_none() {
                    return Err(format!(
                        "ranges: {}: invalid range offset {} length {}",
                        fr.path, r.offset, r.length
                    ));
                }
                if let Err(e) = r.checksum() {
                    return Err(format!("ranges: {}: offset {}: {e}", fr.path, r.offset));
                }
            }
        }
        Ok(())
    }

    /// Reports whether `self` applies to catalog model `m`.
    pub fn names(&self, m: &Model) -> bool {
        self.model == m.name && (self.revision.is_empty() || self.revision == m.revision)
    }
}

impl ByteRange {
    /// The range's XXH64, or 0 when it has none.
    pub fn checksum(&self) -> Result<u64, String> {
        if self.xxh64.is_empty() {
            return Ok(0);
        }
        crate::xxh64::parse(&self.xxh64)
    }
}

/// Checks that `g` is a valid path glob for [`match_path`].
pub fn validate_glob(g: &str) -> Result<(), String> {
    if g.is_empty() {
        return Err("empty glob".to_string());
    }
    for seg in g.split('/') {
        if seg == "**" {
            continue;
        }
        if let Err(e) = path_match(seg, "") {
            return Err(format!("glob {}: {e}", quote(g)));
        }
    }
    Ok(())
}

/// Reports whether the slash-separated path `p` matches glob `g`. Each
/// segment of `g` matches one segment of `p` with `path_match` semantics,
/// except `**`, which matches zero or more whole segments. An invalid glob
/// matches nothing.
pub fn match_path(g: &str, p: &str) -> bool {
    let mut pat: Vec<&str> = Vec::new();
    for seg in g.split('/') {
        if seg == "**" && pat.last() == Some(&"**") {
            continue;
        }
        pat.push(seg);
    }
    let path: Vec<&str> = p.split('/').collect();
    match_segments(&pat, &path)
}

fn match_segments(g: &[&str], p: &[&str]) -> bool {
    let m = p.len();
    let mut dp = vec![false; m + 1];
    let mut next = vec![false; m + 1];
    dp[0] = true;
    for &seg_pat in g {
        if seg_pat == "**" {
            let mut any = false;
            for j in 0..=m {
                any = any || dp[j];
                next[j] = any;
            }
        } else {
            next[0] = false;
            let mut matched_any = false;
            for j in 1..=m {
                let ok = dp[j - 1] && path_match(seg_pat, p[j - 1]) == Ok(true);
                next[j] = ok;
                matched_any = matched_any || ok;
            }
            if !matched_any {
                return false;
            }
        }
        std::mem::swap(&mut dp, &mut next);
    }
    dp[m]
}

#[cfg(test)]
mod tests {
    use super::super::load_selection;
    use super::*;

    #[test]
    fn test_match_path() {
        for (glob, path, want) in [
            ("*.json", "config.json", true),
            ("*.json", "dense/config.json", false),
            ("dense/*", "dense/a.safetensors", true),
            ("dense/*", "dense/sub/a.safetensors", false),
            ("dense/vision-*", "dense/vision-000.safetensors", true),
            ("**/*.json", "config.json", true),
            ("**/*.json", "a/b/c.json", true),
            ("experts/**", "experts/exlr8-layer-003.k4.safetensors", true),
            ("experts/**", "experts", true),
            ("experts/**", "dense/x", false),
            ("a/**/z", "a/z", true),
            ("a/**/z", "a/b/c/z", true),
            ("a/**/z", "a/b/c/y", false),
            ("[", "[", false),
        ] {
            assert_eq!(
                match_path(glob, path),
                want,
                "match_path({glob:?}, {path:?})"
            );
        }
    }

    #[test]
    fn test_match_path_no_backtracking_blowup() {
        let glob = format!("{}z", "**/".repeat(30));
        let path = format!("{}y", "a/".repeat(30));
        assert!(!match_path(&glob, &path));
        let alt_glob = format!("{}z", "**/a/".repeat(20));
        let alt_path = format!("{}y", "a/".repeat(25));
        assert!(!match_path(&alt_glob, &alt_path));
        assert!(match_path(&alt_glob, &format!("{}z", "a/".repeat(25))));
    }

    #[test]
    fn test_load_selection_partial() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("selection.toml");
        let body = r#"
wanted = ["small"]

[[partial]]
model = "glm"
revision = "r1"
include = ["*.json", "dense/**"]
exclude = ["dense/vision-*"]

[[partial.ranges]]
path = "experts/exlr8-layer-003.k4.safetensors"
ranges = [
  { offset = 0, length = 4096 },
  { offset = 1048576, length = 65536 },
]
"#;
        std::fs::write(&path, body).expect("write");
        let s = load_selection(&path).expect("load_selection");
        assert_eq!(s.partial.len(), 1, "partial = {:?}", s.partial);
        let p = &s.partial[0];
        assert!(
            p.model == "glm" && p.revision == "r1" && p.include.len() == 2 && p.exclude.len() == 1,
            "partial entry = {p:?}"
        );
        assert!(
            p.ranges.len() == 1
                && p.ranges[0].ranges.len() == 2
                && p.ranges[0].ranges[1]
                    == ByteRange {
                        offset: 1048576,
                        length: 65536,
                        xxh64: String::new()
                    },
            "ranges = {:?}",
            p.ranges
        );
        assert!(
            s.matches("small") && !s.matches("glm"),
            "wanted globs must still select whole models, and only those"
        );
    }

    #[test]
    fn test_load_selection_rejects_bad_partial() {
        for (name, body) in [
            ("no model", "[[partial]]\ninclude = [\"*\"]\n"),
            (
                "bad glob",
                "[[partial]]\nmodel = \"m\"\ninclude = [\"[\"]\n",
            ),
            (
                "zero length",
                "[[partial]]\nmodel = \"m\"\n[[partial.ranges]]\npath = \"a\"\nranges = [{ offset = 0, length = 0 }]\n",
            ),
            (
                "negative",
                "[[partial]]\nmodel = \"m\"\n[[partial.ranges]]\npath = \"a\"\nranges = [{ offset = -1, length = 4 }]\n",
            ),
            (
                "no path",
                "[[partial]]\nmodel = \"m\"\n[[partial.ranges]]\nranges = [{ offset = 0, length = 4 }]\n",
            ),
            (
                "no ranges",
                "[[partial]]\nmodel = \"m\"\n[[partial.ranges]]\npath = \"a\"\n",
            ),
            (
                "unknown field",
                "[[partial]]\nmodel = \"m\"\nfiles = [\"a\"]\n",
            ),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("selection.toml");
            std::fs::write(&path, body).expect("write");
            match load_selection(&path) {
                Ok(_) => panic!("{name}: load_selection: want an error"),
                Err(e) => assert!(
                    e.0.contains("selection"),
                    "{name}: error {e:?} does not mention the selection"
                ),
            }
        }
    }

    // Beyond the Go tests: the exact error text of a bad partial entry, and
    // a checksum that does not parse.
    #[test]
    fn validate_error_text() {
        let p = Pieces {
            model: "m".into(),
            include: vec!["a/[".into()],
            ..Default::default()
        };
        assert_eq!(
            p.validate().unwrap_err(),
            r#"glob "a/[": syntax error in pattern"#
        );
        let p = Pieces {
            model: "m".into(),
            ranges: vec![FileRanges {
                path: "w".into(),
                ranges: vec![ByteRange {
                    offset: i64::MAX,
                    length: 1,
                    xxh64: String::new(),
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            p.validate().unwrap_err(),
            format!("ranges: w: invalid range offset {} length 1", i64::MAX)
        );
        let p = Pieces {
            model: "m".into(),
            ranges: vec![FileRanges {
                path: "w".into(),
                ranges: vec![ByteRange {
                    offset: 0,
                    length: 1,
                    xxh64: "zz".into(),
                }],
            }],
            ..Default::default()
        };
        assert!(
            p.validate()
                .unwrap_err()
                .starts_with("ranges: w: offset 0: ")
        );
        assert_eq!(validate_glob("").unwrap_err(), "empty glob");
        assert!(validate_glob("a/**/b*").is_ok());
    }

    #[test]
    fn pieces_json_omits_empty() {
        let p = Pieces {
            model: "m".into(),
            ranges: vec![FileRanges {
                path: "w".into(),
                ranges: vec![ByteRange {
                    offset: 0,
                    length: 4,
                    xxh64: String::new(),
                }],
            }],
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&p).expect("json"),
            r#"{"model":"m","ranges":[{"path":"w","ranges":[{"offset":0,"length":4}]}]}"#
        );
    }
}
