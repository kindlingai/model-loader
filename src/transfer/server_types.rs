//! STAND-IN for items of Go `internal/server` that transfer uses, until the
//! Rust `server` port lands. Copied from the Go types exactly (field names,
//! JSON tags, `omitempty`, constant values). Replace this file's body with
//! `pub use crate::server::{...};` for the same names once it exists.

use std::collections::BTreeMap;

use base64::Engine;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;

/// `server.HeaderRelayed`.
pub(crate) const HEADER_RELAYED: &str = "X-Relayed";
/// `server.HeaderRangeXXH64`.
pub(crate) const HEADER_RANGE_XXH64: &str = "X-Range-XXH64";
/// `server.HeaderSegmentSHA256`.
pub(crate) const HEADER_SEGMENT_SHA256: &str = "X-Segment-SHA256";
/// `server.HeaderSegmentTrust`.
pub(crate) const HEADER_SEGMENT_TRUST: &str = "X-Segment-Trust";
/// `server.HeaderNoPull`.
pub(crate) const HEADER_NO_PULL: &str = "X-No-Pull";
/// `server.HeaderPriority`.
pub(crate) const HEADER_PRIORITY: &str = "X-Priority";
/// `server.BitsParam`.
pub(crate) const BITS_PARAM: &str = "bits";

/// Go decodes JSON `null` into a field as its zero value.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

fn is_zero(v: &i64) -> bool {
    *v == 0
}

/// `server.ModelStatus`: one catalog entry's state as reported by /status.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelStatus {
    #[serde(default, deserialize_with = "null_default")]
    pub model: String,
    #[serde(default, deserialize_with = "null_default")]
    pub revision: String,
    /// pending|downloading|partial|ready|error
    #[serde(default, deserialize_with = "null_default")]
    pub state: String,
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub selection: String,
    #[serde(default, deserialize_with = "null_default")]
    pub bytes_total: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub bytes_done: i64,
    #[serde(
        default,
        skip_serializing_if = "is_zero",
        deserialize_with = "null_default"
    )]
    pub bytes_reused: i64,
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub source: String,
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub error: String,
    #[serde(with = "crate::request::gotime", default = "zero_time")]
    pub updated_at: OffsetDateTime,
}

fn zero_time() -> OffsetDateTime {
    crate::request::gotime::ZERO
}

/// `server.DiskStatus`: a node's disk budget and use.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskStatus {
    #[serde(default, deserialize_with = "null_default")]
    pub budget_bytes: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub used_bytes: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub evictable_bytes: i64,
}

/// `server.StatusResponse`: the full body of GET /status.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub node_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub roles: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub models: Vec<ModelStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk: Option<DiskStatus>,
}

/// `server.FileSegments`: one file's held segments, as half-open ranges
/// of segment indices, or as a bitmap (bit i%8 of byte i/8).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSegments {
    #[serde(default, deserialize_with = "null_default")]
    pub segments: i64,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    pub held: Vec<[i64; 2]>,
    /// Go `[]byte`: base64 in JSON; `None` is Go's nil.
    #[serde(
        default,
        skip_serializing_if = "bits_empty",
        serialize_with = "bits_ser",
        deserialize_with = "bits_de"
    )]
    pub bits: Option<Vec<u8>>,
}

fn bits_empty(b: &Option<Vec<u8>>) -> bool {
    b.as_ref().is_none_or(Vec::is_empty)
}

fn bits_ser<S: Serializer>(b: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
    match b {
        Some(b) => s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(b)),
        None => s.serialize_none(),
    }
}

fn bits_de<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
    match Option::<String>::deserialize(d)? {
        None => Ok(None),
        Some(s) => base64::engine::general_purpose::STANDARD
            .decode(s)
            .map(Some)
            .map_err(serde::de::Error::custom),
    }
}

/// `server.RelayedHolder`: what one node a relay relays for holds of a
/// revision.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayedHolder {
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub node_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub files: BTreeMap<String, FileSegments>,
}

/// `server.SegmentsResponse`: the body of GET /segments/{model}/{revision}.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentsResponse {
    #[serde(default, deserialize_with = "null_default")]
    pub model: String,
    #[serde(default, deserialize_with = "null_default")]
    pub revision: String,
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "null_default"
    )]
    pub node_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cataloged: Option<bool>,
    #[serde(default, deserialize_with = "null_default")]
    pub roles: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    pub files: BTreeMap<String, FileSegments>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    pub relayed: Vec<RelayedHolder>,
}
