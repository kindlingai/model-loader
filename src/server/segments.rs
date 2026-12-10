//! `GET /segments/{model}/{revision}`: which segments of each file a node holds.

use std::collections::{BTreeMap, HashMap};

use ::http::StatusCode;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};

use super::http::{Reply, Request};
use super::{RelayedHolder, Server, blocking, valid_model, valid_revision};
use crate::catalog::nullable;
use crate::store::{Manifest, runs};

/// The body of GET /segments/{model}/{revision}: which segments of each
/// file this node holds, verified. A file the node holds nothing of is
/// left out, and a revision it has no manifest for has no files.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SegmentsResponse {
    /// The model asked about.
    #[serde(deserialize_with = "nullable")]
    pub model: String,
    /// The revision asked about.
    #[serde(deserialize_with = "nullable")]
    pub revision: String,
    /// The answering node's ID, as in /status. Eviction uses it to decide
    /// which of two holders keeps a segment (see docs/design.md).
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub node_id: String,
    /// Whether the answering node's catalog names the revision; `None`
    /// from a node too old to say. A root's copy lets a peer evict its own
    /// only while this is not false: a root whose catalog dropped the
    /// revision cannot fetch it again.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cataloged: Option<bool>,
    /// The node's roles, as in /status, so a node choosing sources can
    /// prefer a peer to a root with one request.
    #[serde(deserialize_with = "nullable")]
    pub roles: Vec<String>,
    /// What it holds, by file path.
    #[serde(deserialize_with = "nullable")]
    pub files: BTreeMap<String, FileSegments>,
    /// What the nodes this one relays for hold, apart from `files`: this
    /// node serves those segments by fetching them from that node as they
    /// are asked for, and does not hold them (see `Relayer`). A node in no
    /// relay mode, or asked by a relay, leaves it out.
    #[serde(skip_serializing_if = "Vec::is_empty", deserialize_with = "nullable")]
    pub relayed: Vec<RelayedHolder>,
}

impl SegmentsResponse {
    /// Whether the node has the root role.
    pub fn is_root(&self) -> bool {
        self.roles.iter().any(|r| r == "root")
    }

    /// Whether this is an answer about model@revision whose files are all
    /// in `m`, with held ranges inside each file's segments. A node
    /// choosing sources ignores an answer that is not.
    pub fn valid(&self, m: &Manifest) -> bool {
        if self.model != m.model || self.revision != m.revision {
            return false;
        }
        valid_files(&self.files, &segment_counts(m))
    }

    /// The entries of `relayed` whose files are all in `m`, with held
    /// ranges inside each file's segments, leaving out any for `self_id`,
    /// the asking node's own ID: a node does not copy from itself through
    /// a relay. [`SegmentsResponse::valid`] does not judge `relayed`, so a
    /// relayed entry that is not valid costs only that entry.
    pub fn valid_relayed(&self, m: &Manifest, self_id: &str) -> Vec<RelayedHolder> {
        if self.relayed.is_empty() {
            return Vec::new();
        }
        let segs = segment_counts(m);
        self.relayed
            .iter()
            .filter(|h| {
                (h.node_id.is_empty() || h.node_id != self_id) && valid_files(&h.files, &segs)
            })
            .cloned()
            .collect()
    }
}

/// One file's held segments, as half-open ranges of segment indices:
/// `[[0, 4], [9, 10]]` holds segments 0-3 and 9. To an asker that takes
/// them (see [`BITS_PARAM`]) a file whose runs would take more room is sent
/// as a bitmap instead: bit `i%8` of byte `i/8` is set if segment `i` is
/// held.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FileSegments {
    /// How many segments the file has.
    #[serde(deserialize_with = "nullable")]
    pub segments: i64,
    /// Held runs, sorted.
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_pairs"
    )]
    pub held: Vec<[i64; 2]>,
    /// Held segments as a bitmap (base64 in JSON); `None` when sent as
    /// runs.
    #[serde(
        skip_serializing_if = "bits_empty",
        serialize_with = "serialize_bits",
        deserialize_with = "deserialize_bits"
    )]
    pub bits: Option<Vec<u8>>,
}

/// The query parameter of GET /segments by which an asker says it takes
/// [`FileSegments::bits`]: `?bits=1`.
pub const BITS_PARAM: &str = "bits";

impl FileSegments {
    /// Whether segment `i` is held. `held` is sorted (see
    /// [`SegmentsResponse::valid`]).
    pub fn has(&self, i: i64) -> bool {
        if let Some(b) = &self.bits {
            return i >= 0
                && i < self.segments
                && ((i / 8) as usize) < b.len()
                && b[(i / 8) as usize] & (1 << (i % 8)) != 0;
        }
        let k = self.held.partition_point(|h| h[1] <= i);
        k < self.held.len() && self.held[k][0] <= i
    }
}

/// Packs `done` into half-open index ranges.
pub fn held_ranges(done: &[bool]) -> Vec<[i64; 2]> {
    runs(done)
        .into_iter()
        .map(|[a, b]| [a as i64, b as i64])
        .collect()
}

/// Maps each file of `m` to its number of segments.
fn segment_counts(m: &Manifest) -> HashMap<&str, i64> {
    m.files
        .iter()
        .map(|fm| (fm.path.as_str(), fm.num_segments() as i64))
        .collect()
}

/// Whether `files` are all files of `segs`, with held ranges inside each
/// file's segments.
fn valid_files(files: &BTreeMap<String, FileSegments>, segs: &HashMap<&str, i64>) -> bool {
    for (path, fs) in files {
        if segs.get(path.as_str()) != Some(&fs.segments) {
            return false;
        }
        if let Some(b) = &fs.bits
            && (!fs.held.is_empty() || b.len() as i64 != (fs.segments + 7) / 8)
        {
            return false;
        }
        for (k, h) in fs.held.iter().enumerate() {
            if h[0] < 0 || h[0] >= h[1] || h[1] > fs.segments || (k > 0 && h[0] < fs.held[k - 1][1])
            {
                return false; // not well formed, or not sorted (see has).
            }
        }
    }
    true
}

/// What `done` holds of a file of `n` segments, or nothing: as runs, or,
/// if `bits`, as a bitmap where that is smaller. A run takes about 14 bytes
/// of JSON, a bitmap about one byte for six segments.
pub(crate) fn held_segments(done: &[bool], n: usize, bits: bool) -> Option<FileSegments> {
    let runs = done
        .iter()
        .enumerate()
        .filter(|&(i, &h)| h && (i == 0 || !done[i - 1]))
        .count();
    if runs == 0 {
        return None;
    }
    if bits && runs > n / 64 {
        let mut b = vec![0u8; n.div_ceil(8)];
        for (i, &h) in done.iter().enumerate() {
            if h {
                b[i / 8] |= 1 << (i % 8);
            }
        }
        return Some(FileSegments {
            segments: n as i64,
            held: Vec::new(),
            bits: Some(b),
        });
    }
    Some(FileSegments {
        segments: n as i64,
        held: held_ranges(done),
        bits: None,
    })
}

impl Server {
    pub(crate) async fn handle_segments(&self, r: &Request) -> Reply {
        let (model, revision) = (r.path_value("model"), r.path_value("revision"));
        if !valid_model(model) || !valid_revision(revision) {
            return Reply::error("invalid model or revision", StatusCode::BAD_REQUEST);
        }
        let st = self.status.status();
        let mut resp = SegmentsResponse {
            model: model.to_string(),
            revision: revision.to_string(),
            node_id: st.node_id,
            roles: st.roles,
            ..SegmentsResponse::default()
        };
        if let Some(c) = self.status.as_cataloger() {
            resp.cataloged = Some(c.cataloged(model, revision));
        }
        if self.relayable(r)
            && let Some(rl) = &self.relay
        {
            resp.relayed = rl.relayed_segments(&r.cancel, model, revision).await;
        }
        let Ok(m) = self.load_manifest(model, revision).await else {
            // No manifest: this node holds nothing of it. Return 200 with empty
            // files rather than 404 (404 signals an older peer without /segments).
            return Reply::json(StatusCode::OK, &resp);
        };
        let Ok(rs) = self.revision_state(&m).await else {
            return Reply::error("state unavailable", StatusCode::INTERNAL_SERVER_ERROR);
        };
        let bits = r.query_get(super::BITS_PARAM) == "1";
        match blocking(move || {
            for fm in &m.files {
                let n = fm.num_segments();
                let held = rs.view(fm, |fs| {
                    // A longer list is stale state; clamp to manifest segment count.
                    let done = &fs.segments_done[..fs.segments_done.len().min(n)];
                    held_segments(done, n, bits)
                });
                if let Some(h) = held {
                    resp.files.insert(fm.path.clone(), h);
                }
            }
            let mut body = crate::store::to_go_json(&resp, false).map_err(std::io::Error::other)?;
            body.push(b'\n');
            Ok(body)
        })
        .await
        {
            Ok(body) => Reply::json_bytes(StatusCode::OK, body),
            Err(_) => Reply::error("encode segments failed", StatusCode::INTERNAL_SERVER_ERROR),
        }
    }
}

fn bits_empty(b: &Option<Vec<u8>>) -> bool {
    b.as_ref().is_none_or(|b| b.is_empty())
}

fn serialize_bits<S: Serializer>(b: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
    match b {
        Some(b) => s.serialize_str(&STANDARD.encode(b)),
        None => s.serialize_none(),
    }
}

/// Base64-encoded byte slice, or `null` for `None`.
fn deserialize_bits<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
    match Option::<String>::deserialize(d)? {
        None => Ok(None),
        Some(s) if s.contains(['\r', '\n']) => {
            let s: String = s.chars().filter(|c| *c != '\r' && *c != '\n').collect();
            STANDARD.decode(s).map(Some).map_err(de::Error::custom)
        }
        Some(s) => STANDARD.decode(s).map(Some).map_err(de::Error::custom),
    }
}

/// Array of `[start, end]` integer pairs (`null` decodes as empty).
fn deserialize_pairs<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<[i64; 2]>, D::Error> {
    struct Pair([i64; 2]);
    impl<'de> Deserialize<'de> for Pair {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Pair;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("an array of two integers")
                }
                fn visit_unit<E: de::Error>(self) -> Result<Pair, E> {
                    Ok(Pair([0, 0]))
                }
                fn visit_none<E: de::Error>(self) -> Result<Pair, E> {
                    Ok(Pair([0, 0]))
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
    let v: Option<Vec<Pair>> = Option::deserialize(d)?;
    Ok(v.unwrap_or_default().into_iter().map(|p| p.0).collect())
}
