//! Port of the Go package `internal/catalog`.
//!
//! The catalog is the fleet-wide desired-state file: every model the fleet
//! might want, pinned to a source and revision. model-loader does not sync
//! this file itself; it is handed to each node by whatever deploys it (a
//! ConfigMap, a bind mount, a file dropped by a site layer).

pub(crate) mod gofmt;
mod pathmatch;
mod pieces;

use std::collections::HashSet;
use std::fmt;
use std::path::Path;

use serde::de::{DeserializeOwned, Deserializer};
use serde::{Deserialize, Serialize};

pub use pathmatch::{ERR_BAD_PATTERN, path_match};
pub use pieces::{ByteRange, FileRanges, Pieces, match_path, validate_glob};

use gofmt::quote;

/// An error from parsing or validating a catalog or selection. Its text is
/// the Go implementation's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Error(s)
    }
}

impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Error(s.to_string())
    }
}

/// Which source plugin resolves and fetches a model (`source.type`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SourceType {
    /// `http`: a plain HTTP(S) file tree with a `manifest.json`.
    Http,
    /// `huggingface`: a Hugging Face Hub repo.
    HuggingFace,
    /// Any other value, as written; empty when unset.
    Other(String),
}

impl SourceType {
    /// The YAML value.
    pub fn as_str(&self) -> &str {
        match self {
            SourceType::Http => "http",
            SourceType::HuggingFace => "huggingface",
            SourceType::Other(s) => s,
        }
    }
}

impl Default for SourceType {
    fn default() -> Self {
        SourceType::Other(String::new())
    }
}

impl From<&str> for SourceType {
    fn from(s: &str) -> Self {
        match s {
            "http" => SourceType::Http,
            "huggingface" => SourceType::HuggingFace,
            other => SourceType::Other(other.to_string()),
        }
    }
}

impl fmt::Display for SourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for SourceType {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for SourceType {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s: String = nullable(d)?;
        Ok(SourceType::from(s.as_str()))
    }
}

/// Where a model's files originate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    /// `type`.
    #[serde(rename = "type", default)]
    pub kind: SourceType,
    /// The Hugging Face repo id (`org/name`), for [`SourceType::HuggingFace`].
    #[serde(default, deserialize_with = "nullable")]
    pub repo: String,
    /// The base URL of the file tree, for [`SourceType::Http`].
    #[serde(default, deserialize_with = "nullable")]
    pub url: String,
}

/// One catalog entry: a named model pinned to a specific revision of a source.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Model {
    /// A stable identifier for the model, independent of the source's own
    /// naming. Nodes and the server's endpoints key on it.
    #[serde(default, deserialize_with = "nullable")]
    pub name: String,
    /// Where the files come from.
    #[serde(default, deserialize_with = "nullable")]
    pub source: Source,
    /// The pinned revision (branch, tag or commit).
    #[serde(default, deserialize_with = "nullable")]
    pub revision: String,
    /// Advisory total size in bytes (`size_hint`), for disk planning and
    /// progress before a manifest is known. The manifest is authoritative.
    #[serde(default, deserialize_with = "nullable")]
    pub size_hint: i64,
    /// Free-form notes.
    #[serde(default, deserialize_with = "nullable")]
    pub notes: String,
    /// `segment_sizes`: the first rule whose glob matches a file sets its
    /// segment size; every other file has 64 MiB segments. Only a root reads
    /// it, when it makes the manifest.
    #[serde(default, deserialize_with = "nullable")]
    pub segment_sizes: Vec<SegmentSizeRule>,
}

/// Gives the files `path` matches segments of `size` bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentSizeRule {
    /// A glob over manifest paths, as in a partial selection.
    #[serde(default, deserialize_with = "nullable")]
    pub path: String,
    /// A multiple of 4 KiB, from 4 KiB to 64 MiB.
    #[serde(default, deserialize_with = "nullable")]
    pub size: i64,
}

/// The smallest segment size, and the unit every segment size is a multiple
/// of: one filesystem block, so evicting a segment frees its blocks.
const MIN_SEGMENT_SIZE: i64 = 4 << 10;
/// The largest segment size, the default.
const MAX_SEGMENT_SIZE: i64 = 64 << 20;

impl Model {
    /// The segment size a rule gives the file at `path`, or 0 when none
    /// matches (the default, 64 MiB).
    pub fn segment_size_for(&self, path: &str) -> i64 {
        self.segment_sizes
            .iter()
            .find(|r| match_path(&r.path, path))
            .map_or(0, |r| r.size)
    }
}

/// The full fleet-wide desired state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Catalog {
    /// `models`.
    #[serde(default, deserialize_with = "nullable")]
    pub models: Vec<Model>,
}

/// Reads a `catalog.yaml` document.
pub fn parse(data: &[u8]) -> Result<Catalog, Error> {
    let c: Catalog = decode_yaml(data).map_err(|e| Error(format!("parse catalog: {e}")))?;
    c.validate()?;
    Ok(c)
}

/// Reads and parses a `catalog.yaml` file from disk.
pub fn load(path: impl AsRef<Path>) -> Result<Catalog, Error> {
    let path = path.as_ref();
    let data = std::fs::read(path).map_err(|e| {
        Error(format!(
            "load catalog: {}",
            gofmt::path_error("open", path, &e)
        ))
    })?;
    parse(&data)
}

impl Catalog {
    /// Checks that every entry is well formed and each (name, revision) pair
    /// appears once. One name may be pinned at several revisions; every node
    /// keys models by name@revision.
    pub fn validate(&self) -> Result<(), Error> {
        let mut seen = HashSet::with_capacity(self.models.len());
        for (i, m) in self.models.iter().enumerate() {
            if m.name.is_empty() {
                return Err(format!("catalog: entry {i}: name is required").into());
            }
            let name = quote(&m.name);
            if m.name.contains('/') {
                return Err(format!(
                    "catalog: model {name}: name must not contain '/' (it is a URL path segment)"
                )
                .into());
            }
            let key = format!("{}@{}", m.name, m.revision);
            if !seen.insert(key.clone()) {
                return Err(format!("catalog: duplicate model {key}").into());
            }
            if m.revision.is_empty() {
                return Err(format!("catalog: model {name}: revision is required (pin it)").into());
            }
            match &m.source.kind {
                SourceType::HuggingFace if m.source.repo.is_empty() => {
                    return Err(
                        format!("catalog: model {name}: huggingface source requires repo").into(),
                    );
                }
                SourceType::Http if m.source.url.is_empty() => {
                    return Err(format!("catalog: model {name}: http source requires url").into());
                }
                SourceType::Http | SourceType::HuggingFace => {}
                SourceType::Other(t) if t.is_empty() => {
                    return Err(format!("catalog: model {name}: source.type is required").into());
                }
                SourceType::Other(t) => {
                    return Err(
                        format!("catalog: model {name}: unknown source type {}", quote(t)).into(),
                    );
                }
            }
            for r in &m.segment_sizes {
                if let Err(e) = validate_glob(&r.path) {
                    return Err(format!("catalog: model {name}: segment_sizes: {e}").into());
                }
                if r.size < MIN_SEGMENT_SIZE
                    || r.size > MAX_SEGMENT_SIZE
                    || r.size % MIN_SEGMENT_SIZE != 0
                {
                    return Err(format!(
                        "catalog: model {name}: segment_sizes: {}: size {} is not a multiple of 4 KiB from 4 KiB to 64 MiB",
                        r.path, r.size
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    /// The subset of the catalog `s` matches, in catalog order.
    pub fn wanted(&self, s: &Selection) -> Vec<Model> {
        self.models
            .iter()
            .filter(|m| s.matches(&m.name))
            .cloned()
            .collect()
    }
}

/// A node's local choice of which catalog entries to materialize. The
/// catalog is fleet-wide; disk is not, so a node opts in to a subset (or
/// `*` for all of it).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    /// Names whole models by name glob.
    #[serde(default, deserialize_with = "nullable")]
    pub wanted: Vec<String>,
    /// Names parts of models. A model `wanted` also matches is held whole.
    #[serde(default, deserialize_with = "nullable")]
    pub partial: Vec<Pieces>,
}

impl Selection {
    /// Checks every partial entry.
    pub fn validate(&self) -> Result<(), Error> {
        for (i, p) in self.partial.iter().enumerate() {
            if let Err(e) = p.validate() {
                return Err(format!("selection: partial entry {i}: {e}").into());
            }
        }
        Ok(())
    }

    /// Reports whether `name` is selected: shell-style globs (`path.Match`
    /// semantics), and `*` meaning everything.
    pub fn matches(&self, name: &str) -> bool {
        self.wanted
            .iter()
            .any(|p| p == "*" || path_match(p, name) == Ok(true))
    }
}

/// Reads a node's local selection file.
pub fn load_selection(path: impl AsRef<Path>) -> Result<Selection, Error> {
    let path = path.as_ref();
    let data = std::fs::read(path).map_err(|e| {
        Error(format!(
            "load selection: {}",
            gofmt::path_error("open", path, &e)
        ))
    })?;
    let s: Selection = decode_yaml(&data).map_err(|e| Error(format!("parse selection: {e}")))?;
    s.validate()?;
    Ok(s)
}

/// Decodes the first YAML document of `data` as Go's `yaml.v3` decoder with
/// `KnownFields(true)` does: no document is `EOF`, a null document is the
/// zero value.
fn decode_yaml<T: DeserializeOwned + Default>(data: &[u8]) -> Result<T, String> {
    if !has_document(data) {
        return Err("EOF".to_string());
    }
    if let Some(mut v) = with_merge_keys(data) {
        // yaml.v3 applies `<<` merge keys; shared catalog anchors need them.
        v.apply_merge().map_err(|e| e.to_string())?;
        return Option::<T>::deserialize(v)
            .map(Option::unwrap_or_default)
            .map_err(|e| e.to_string());
    }
    match serde_yaml_ng::Deserializer::from_slice(data).next() {
        None => Err("EOF".to_string()),
        Some(doc) => Option::<T>::deserialize(doc)
            .map(Option::unwrap_or_default)
            .map_err(|e| e.to_string()),
    }
}

/// The first document of `data` as a value, if it has a `<<` merge key.
/// Other documents keep the streaming decoder and its error positions.
fn with_merge_keys(data: &[u8]) -> Option<serde_yaml_ng::Value> {
    fn has_merge(v: &serde_yaml_ng::Value) -> bool {
        match v {
            serde_yaml_ng::Value::Mapping(m) => m
                .iter()
                .any(|(k, v)| k.as_str() == Some("<<") || has_merge(v)),
            serde_yaml_ng::Value::Sequence(s) => s.iter().any(has_merge),
            serde_yaml_ng::Value::Tagged(t) => has_merge(&t.value),
            _ => false,
        }
    }
    if !data.windows(2).any(|w| w == b"<<") {
        return None;
    }
    let doc = serde_yaml_ng::Deserializer::from_slice(data).next()?;
    let v = serde_yaml_ng::Value::deserialize(doc).ok()?;
    has_merge(&v).then_some(v)
}

/// Reports whether `data` has anything but blank lines and comments, which
/// `yaml.v3` reads as no document at all.
fn has_document(data: &[u8]) -> bool {
    data.split(|&b| b == b'\n').any(|line| {
        let t = line.trim_ascii();
        !t.is_empty() && t[0] != b'#'
    })
}

/// Deserializes a field that Go leaves at its zero value when it is null.
pub(crate) fn nullable<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

#[cfg(test)]
mod catalog_test;
#[cfg(test)]
mod deploy_test;
#[cfg(test)]
mod segments_test;
