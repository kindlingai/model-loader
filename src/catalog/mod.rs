//! Fleet-wide model catalog and per-node selection configuration (TOML).
//!
//! The catalog lists every model the fleet may serve, pinned to a source and
//! revision. A node's selection file picks whole models or partial file/range
//! subsets from the catalog.

pub(crate) mod gofmt;
mod pathmatch;
mod pieces;

use std::collections::HashSet;
use std::fmt;
use std::io::Read as _;
use std::path::Path;

use serde::de::Deserializer;
use serde::{Deserialize, Serialize};

pub use pathmatch::{ERR_BAD_PATTERN, path_match};
pub use pieces::{ByteRange, FileRanges, Pieces, match_path, validate_glob};

use gofmt::quote;

/// Upper bound on catalog and selection file sizes read from disk (16 MiB).
const MAX_CONFIG_BYTES: u64 = 16 << 20;

/// An error from loading, parsing, or validating a catalog or selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String, Option<std::io::ErrorKind>);

impl Error {
    pub(crate) fn other(msg: impl Into<String>) -> Self {
        Error(msg.into(), None)
    }

    pub(crate) fn io(msg: impl Into<String>, kind: std::io::ErrorKind) -> Self {
        Error(msg.into(), Some(kind))
    }

    /// Whether loading failed because the target file does not exist.
    pub fn is_not_found(&self) -> bool {
        self.1 == Some(std::io::ErrorKind::NotFound)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Error(s, None)
    }
}

impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Error(s.to_string(), None)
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
    /// The string representation (`"http"`, `"huggingface"`, or raw value).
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
    /// Peer-to-peer magnet URI (`magnet:?xt=urn:btmh:1220...&xt=urn:btih:...`).
    #[serde(default, deserialize_with = "nullable")]
    pub magnet: String,
}

/// Parsed info-hashes extracted from a peer-to-peer magnet URI.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MagnetHashes {
    /// 64-char lowercase hex v2 SHA-256 info-hash (`urn:btmh:1220...`), if present.
    pub v2: Option<String>,
    /// 40-char lowercase hex v1 SHA-1 info-hash (`urn:btih:...`), if present.
    pub v1: Option<String>,
}

impl MagnetHashes {
    /// Preferred canonical hash identifier (v2 if present, otherwise v1).
    pub fn primary(&self) -> Option<&str> {
        self.v2.as_deref().or(self.v1.as_deref())
    }
}

/// Parses and validates a peer-to-peer magnet URI, returning its pinned hashes.
pub fn parse_magnet_hashes(uri: &str) -> Result<MagnetHashes, String> {
    let trimmed = uri.trim();
    let Some(query) = trimmed.strip_prefix("magnet:?") else {
        return Err("magnet URI must start with \"magnet:?\"".to_string());
    };
    let mut out = MagnetHashes::default();
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k != "xt" && !k.starts_with("xt.") {
            continue;
        }
        let val = percent_encoding::percent_decode_str(v).decode_utf8_lossy();
        if let Some(rest) = val.strip_prefix("urn:btmh:1220") {
            if rest.len() == 64 && rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                out.v2 = Some(rest.to_ascii_lowercase());
            } else {
                return Err(format!(
                    "invalid v2 info-hash in magnet URI: expected 64 hex chars after urn:btmh:1220, got {}",
                    quote(rest)
                ));
            }
        } else if let Some(rest) = val.strip_prefix("urn:btih:") {
            if rest.len() == 40 && rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                out.v1 = Some(rest.to_ascii_lowercase());
            } else if rest.len() == 32 && is_base32(rest) {
                let decoded = decode_base32_20(rest)
                    .ok_or_else(|| format!("invalid base32 v1 info-hash {}", quote(rest)))?;
                out.v1 = Some(hex::encode(decoded));
            } else {
                return Err(format!(
                    "invalid v1 info-hash in magnet URI: expected 40 hex or 32 base32 chars, got {}",
                    quote(rest)
                ));
            }
        }
    }
    if out.v2.is_none() && out.v1.is_none() {
        return Err(
            "magnet URI must include at least one xt=urn:btmh:1220<sha256> or xt=urn:btih:<sha1> hash"
                .to_string(),
        );
    }
    Ok(out)
}

fn is_base32(s: &str) -> bool {
    s.bytes()
        .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'2'..=b'7'))
}

fn decode_base32_20(s: &str) -> Option<[u8; 20]> {
    let mut out = [0u8; 20];
    let mut bits: u32 = 0;
    let mut nbits: u8 = 0;
    let mut idx = 0usize;
    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a',
            b'2'..=b'7' => b - b'2' + 26,
            _ => return None,
        };
        bits = (bits << 5) | u32::from(val);
        nbits += 5;
        if nbits >= 8 {
            nbits -= 8;
            if idx < 20 {
                out[idx] = ((bits >> nbits) & 0xff) as u8;
                idx += 1;
            }
        }
    }
    (idx == 20).then_some(out)
}

impl Source {
    /// Whether a Hugging Face repository locator is configured.
    pub fn has_repo(&self) -> bool {
        !self.repo.is_empty()
    }

    /// Whether a plain HTTP base URL locator is configured.
    pub fn has_url(&self) -> bool {
        !self.url.is_empty()
    }

    /// Whether a peer-to-peer magnet URI is configured.
    pub fn has_magnet(&self) -> bool {
        !self.magnet.is_empty()
    }

    /// Whether peer-to-peer is the only configured transport (no Hub repo or HTTP URL).
    pub fn is_p2p_only(&self) -> bool {
        self.has_magnet() && !self.has_repo() && !self.has_url()
    }

    /// The HTTP/Hub origin [`SourceType`] selected by the locators, if any.
    /// `type` is ignored whenever a locator is set.
    pub fn origin_kind(&self) -> Option<SourceType> {
        if self.has_url() {
            Some(SourceType::Http)
        } else if self.has_repo() {
            Some(SourceType::HuggingFace)
        } else {
            None
        }
    }

    /// Canonical transport label for local API reporting (`"http"`, `"huggingface"`, or `"p2p"`).
    pub fn api_kind(&self) -> &'static str {
        if self.has_url() {
            "http"
        } else if self.has_repo() {
            "huggingface"
        } else if self.has_magnet() {
            "p2p"
        } else {
            ""
        }
    }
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

/// Parses a `catalog.toml` document.
pub fn parse(data: &[u8]) -> Result<Catalog, Error> {
    let text =
        std::str::from_utf8(data).map_err(|e| Error::other(format!("parse catalog: {e}")))?;
    let c: Catalog =
        toml::from_str(text).map_err(|e| Error::other(format!("parse catalog: {e}")))?;
    c.validate()?;
    Ok(c)
}

/// Reads and parses a `catalog.toml` file from disk.
pub fn load(path: impl AsRef<Path>) -> Result<Catalog, Error> {
    let data = read_bounded(path.as_ref(), "load catalog")?;
    parse(&data)
}

impl Catalog {
    /// Checks that every entry is well formed and each `(name, revision)` pair
    /// appears once. One name may be pinned at several revisions; every node
    /// keys models by `name@revision`.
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
            if !crate::store::Store::valid_model(&m.name) {
                return Err(format!("catalog: model {name}: invalid model name").into());
            }
            let key = format!("{}@{}", m.name, m.revision);
            if !seen.insert(key.clone()) {
                return Err(format!("catalog: duplicate model {key}").into());
            }
            if m.revision.is_empty() {
                return Err(format!("catalog: model {name}: revision is required (pin it)").into());
            }
            if !crate::store::Store::valid_revision(&m.revision) {
                return Err(format!(
                    "catalog: model {name}: invalid revision {}",
                    quote(&m.revision)
                )
                .into());
            }
            let has_repo = m.source.has_repo();
            let has_url = m.source.has_url();
            let has_magnet = m.source.has_magnet();
            if has_url && (has_repo || has_magnet) {
                return Err(format!(
                    "catalog: model {name}: url cannot be combined with repo or magnet"
                )
                .into());
            }
            if !has_repo && !has_url && !has_magnet {
                match &m.source.kind {
                    SourceType::HuggingFace => {
                        return Err(format!(
                            "catalog: model {name}: huggingface source requires repo"
                        )
                        .into());
                    }
                    SourceType::Http => {
                        return Err(
                            format!("catalog: model {name}: http source requires url").into()
                        );
                    }
                    SourceType::Other(t) if t.is_empty() => {
                        return Err(format!(
                            "catalog: model {name}: source requires repo, magnet, or url"
                        )
                        .into());
                    }
                    SourceType::Other(t) => {
                        return Err(format!(
                            "catalog: model {name}: unknown source type {}",
                            quote(t)
                        )
                        .into());
                    }
                }
            }
            if has_magnet && let Err(e) = parse_magnet_hashes(&m.source.magnet) {
                return Err(format!("catalog: model {name}: {e}").into());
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
    /// Revisions to delete from this node's store, unless something still
    /// selects or uses them.
    #[serde(default, deserialize_with = "nullable")]
    pub remove: Vec<Removal>,
}

/// An explicit request to purge one revision from the node's store. It
/// applies to any held copy, whether or not the catalog names it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Removal {
    /// A caller-chosen token of 12 lowercase letters or digits that
    /// `/status` echoes back.
    #[serde(default, deserialize_with = "nullable")]
    pub id: String,
    /// The store's model name.
    #[serde(default, deserialize_with = "nullable")]
    pub model: String,
    /// The exact revision, a 40-digit lowercase commit hash.
    #[serde(default, deserialize_with = "nullable")]
    pub revision: String,
}

impl Removal {
    fn validate(&self) -> Result<(), String> {
        let id_ok = self.id.len() == 12
            && self
                .id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        if !id_ok {
            return Err(format!(
                "id {} must be 12 lowercase letters or digits",
                quote(&self.id)
            ));
        }
        if !crate::store::Store::valid_model(&self.model) {
            return Err(format!("invalid model name {}", quote(&self.model)));
        }
        let rev_ok = self.revision.len() == 40
            && self
                .revision
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        if !rev_ok {
            return Err(format!(
                "revision {} must be a 40-digit lowercase commit hash",
                quote(&self.revision)
            ));
        }
        Ok(())
    }
}

impl Selection {
    /// Checks every partial and removal entry.
    pub fn validate(&self) -> Result<(), Error> {
        for (i, p) in self.partial.iter().enumerate() {
            if let Err(e) = p.validate() {
                return Err(format!("selection: partial entry {i}: {e}").into());
            }
        }
        let mut ids = HashSet::with_capacity(self.remove.len());
        for (i, r) in self.remove.iter().enumerate() {
            if let Err(e) = r.validate() {
                return Err(format!("selection: remove entry {i}: {e}").into());
            }
            if !ids.insert(r.id.as_str()) {
                return Err(
                    format!("selection: remove entry {i}: duplicate id {}", quote(&r.id)).into(),
                );
            }
        }
        Ok(())
    }

    /// Reports whether `name` is selected: shell-style globs (`path_match`
    /// semantics), and `*` meaning everything.
    pub fn matches(&self, name: &str) -> bool {
        self.wanted
            .iter()
            .any(|p| p == "*" || path_match(p, name) == Ok(true))
    }
}

/// Parses a `selection.toml` document.
pub fn parse_selection(data: &[u8]) -> Result<Selection, Error> {
    let text =
        std::str::from_utf8(data).map_err(|e| Error::other(format!("parse selection: {e}")))?;
    let s: Selection =
        toml::from_str(text).map_err(|e| Error::other(format!("parse selection: {e}")))?;
    s.validate()?;
    Ok(s)
}

/// Reads and parses a node's local `selection.toml` file.
pub fn load_selection(path: impl AsRef<Path>) -> Result<Selection, Error> {
    let data = read_bounded(path.as_ref(), "load selection")?;
    parse_selection(&data)
}

/// Reads at most [`MAX_CONFIG_BYTES`] from `path`.
fn read_bounded(path: &Path, label: &str) -> Result<Vec<u8>, Error> {
    let f = std::fs::File::open(path).map_err(|e| {
        Error::io(
            format!("{label}: {}", gofmt::path_error("open", path, &e)),
            e.kind(),
        )
    })?;
    let mut data = Vec::new();
    f.take(MAX_CONFIG_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|e| {
            Error::io(
                format!("{label}: {}", gofmt::path_error("read", path, &e)),
                e.kind(),
            )
        })?;
    if data.len() as u64 > MAX_CONFIG_BYTES {
        return Err(Error::other(format!(
            "{label}: {}: file exceeds {MAX_CONFIG_BYTES} bytes",
            path.display()
        )));
    }
    Ok(data)
}

/// Deserializes a field that defaults to its zero value when null (for JSON
/// callers) or absent.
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
