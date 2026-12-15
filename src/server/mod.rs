//! The LAN-facing HTTP API every node exposes (`/status`,
//! `/manifest/{model}/{revision}`, `/segments/{model}/{revision}`, and
//! `/blob/{model}/{revision}/{path}`) and the local request API
//! ([`new_local`]). See docs/protocol.md for the wire format.

mod blob;
pub(crate) use blob::claims;
mod hf;
pub mod http;
mod local;
mod pull;
mod relay;
mod segments;
mod serve;

#[cfg(test)]
mod local_test;
#[cfg(test)]
mod server_test;
#[cfg(test)]
mod small_test;
#[cfg(test)]
mod testutil;

use std::fmt;
use std::io;
use std::sync::Arc;

use ::http::{Method, StatusCode};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use crate::catalog::nullable;
use crate::request::gotime;
use crate::store::{FileManifest, Manifest, RevisionState, Store};

#[cfg(unix)]
pub use http::serve_unix;
pub use http::{
    Body, ByteStream, DoneFn, Handler, OnDrop, Reply, Request, RequestBody, serve_request,
    serve_tcp,
};
pub use local::{
    CatalogModel, CatalogSource, RequestStatus, Requests, STATE_INVALID, new_local, with_token,
};
pub use pull::{
    HEADER_NO_PULL, HEADER_PRIORITY, HEADER_RANGE_XXH64, HEADER_SEGMENT_SHA256,
    HEADER_SEGMENT_TRUST, MAX_CLAIM_SEGMENTS, Puller, priority, with_priority,
};
pub use relay::{HEADER_RELAYED, RelayResponse, RelayedHolder, Relayer};
pub use segments::{BITS_PARAM, FileSegments, SegmentsResponse, held_ranges};

use http::percent_decode_strict;

/// One catalog entry's state as reported by /status.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ModelStatus {
    /// The catalog entry's name.
    #[serde(deserialize_with = "nullable")]
    pub model: String,
    /// The revision.
    #[serde(deserialize_with = "nullable")]
    pub revision: String,
    /// pending|downloading|partial|ready|error.
    #[serde(deserialize_with = "nullable")]
    pub state: String,
    /// "partial" when this node wants only part of the revision.
    /// `bytes_total` and `bytes_done` then count the wanted part.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub selection: String,
    /// Bytes the revision (or the wanted part) holds in all.
    #[serde(deserialize_with = "nullable")]
    pub bytes_total: i64,
    /// Bytes of it held and verified.
    #[serde(deserialize_with = "nullable")]
    pub bytes_done: i64,
    /// How much of the revision this process copied from a file of the
    /// same sha256 the store held already, instead of fetching it
    /// (-dedup).
    #[serde(skip_serializing_if = "is_zero", deserialize_with = "nullable")]
    pub bytes_reused: i64,
    /// Where the bytes last came from.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub source: String,
    /// The last error.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub error: String,
    /// When this status last changed.
    #[serde(with = "gotime")]
    pub updated_at: OffsetDateTime,
}

impl Default for ModelStatus {
    fn default() -> Self {
        ModelStatus {
            model: String::new(),
            revision: String::new(),
            state: String::new(),
            selection: String::new(),
            bytes_total: 0,
            bytes_done: 0,
            bytes_reused: 0,
            source: String::new(),
            error: String::new(),
            updated_at: gotime::ZERO,
        }
    }
}

fn is_zero(v: &i64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// A model nothing has been done for yet.
pub const STATE_PENDING: &str = "pending";
/// A model being fetched.
pub const STATE_DOWNLOADING: &str = "downloading";
/// A model held whole and verified.
pub const STATE_READY: &str = "ready";
/// A model whose last fetch failed.
pub const STATE_ERROR: &str = "error";
/// Every piece a partial selection names is held and verified, but not
/// the whole revision.
pub const STATE_PARTIAL: &str = "partial";

/// Marks a [`ModelStatus`] for a partial selection.
pub const SELECTION_PARTIAL: &str = "partial";

/// The full body of GET /status.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StatusResponse {
    /// This node's ID.
    #[serde(deserialize_with = "nullable")]
    pub node_id: String,
    /// Its roles ("root", "peer").
    #[serde(deserialize_with = "nullable")]
    pub roles: Vec<String>,
    /// Every catalog entry it tracks.
    #[serde(deserialize_with = "nullable")]
    pub models: Vec<ModelStatus>,
    /// How the node uses its store's disk; `None` on a node too old to
    /// say.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk: Option<DiskStatus>,
    /// The explicit removals the selection asks for, and how each stands.
    #[serde(skip_serializing_if = "Vec::is_empty", deserialize_with = "nullable")]
    pub removals: Vec<RemovalStatus>,
    /// Whether the node honors `[[remove]]` selection entries; absent on a
    /// node too old to.
    #[serde(skip_serializing_if = "is_false", deserialize_with = "nullable")]
    pub download_control: bool,
    /// Every revision this node's store holds, selected or not, as of its
    /// last disk pass.
    #[serde(skip_serializing_if = "Vec::is_empty", deserialize_with = "nullable")]
    pub held: Vec<HeldStatus>,
}

/// One revision the node's store holds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HeldStatus {
    /// The store's model name.
    #[serde(deserialize_with = "nullable")]
    pub model: String,
    /// The revision.
    #[serde(deserialize_with = "nullable")]
    pub revision: String,
    /// Bytes held and verified.
    #[serde(deserialize_with = "nullable")]
    pub bytes: i64,
    /// ready when every file is held whole, partial otherwise.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub state: String,
}

/// How one `[[remove]]` selection entry stands.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RemovalStatus {
    /// The entry's `id`.
    #[serde(deserialize_with = "nullable")]
    pub id: String,
    /// The entry's model.
    #[serde(deserialize_with = "nullable")]
    pub model: String,
    /// The entry's revision.
    #[serde(deserialize_with = "nullable")]
    pub revision: String,
    /// removed|blocked|error.
    #[serde(deserialize_with = "nullable")]
    pub state: String,
    /// When `state` is `blocked`, why the revision stays: `pinned`,
    /// `requested`, `dedup_copy`, `reconciling`, or `serving_peer`.
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub reason: String,
}

/// Nothing of the revision is held: removed now, or absent already.
pub const REMOVAL_REMOVED: &str = "removed";
/// Something still selects or uses the revision, so it stays.
pub const REMOVAL_BLOCKED: &str = "blocked";
/// Deleting failed; the next pass retries.
pub const REMOVAL_ERROR: &str = "error";

/// Removal blocked because `selection.toml` still selects the revision.
pub const BLOCK_PINNED: &str = "pinned";
/// Removal blocked because a local consumer request pins the revision.
pub const BLOCK_REQUESTED: &str = "requested";
/// Removal blocked while unchanged files are copied into another revision.
pub const BLOCK_DEDUP_COPY: &str = "dedup_copy";
/// Removal blocked while a download, verify, or reclaim pass runs on the revision.
pub const BLOCK_RECONCILING: &str = "reconciling";
/// Removal blocked while serving segments of the revision to a peer.
pub const BLOCK_SERVING_PEER: &str = "serving_peer";

/// A node's disk budget, free-space floor, and use.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DiskStatus {
    /// The most the store may hold; 0 means no budget, and nothing is
    /// evicted.
    #[serde(deserialize_with = "nullable")]
    pub budget_bytes: i64,
    /// What the store holds: every held segment, and a root's download
    /// from its origin in progress.
    #[serde(deserialize_with = "nullable")]
    pub used_bytes: i64,
    /// What eviction could remove now. Counted only with a budget or a
    /// free-space floor.
    #[serde(deserialize_with = "nullable")]
    pub evictable_bytes: i64,
    /// The free space eviction keeps on the store's filesystem
    /// (`--min-free`); 0 means no floor.
    #[serde(deserialize_with = "nullable")]
    pub min_free_bytes: i64,
    /// Held bytes eviction has removed since the process started.
    #[serde(deserialize_with = "nullable")]
    pub evicted_bytes: i64,
}

/// Reports whether the node's catalog names a model revision.
pub trait Cataloger {
    /// Whether the catalog names model@revision.
    fn cataloged(&self, model: &str, revision: &str) -> bool;

    /// The catalog's models, for finding an entry by its source.
    fn catalog_models(&self) -> Vec<CatalogModel> {
        Vec::new()
    }
}

/// Tracks ranges currently being served so eviction skips them and prefers
/// least recently used segments.
pub trait UseTracker {
    /// Marks `[start, end)` of fm in use until the returned function is
    /// called.
    fn begin_use(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        start: i64,
        end: i64,
    ) -> DoneFn;
}

/// Returns the in-memory revision state so blob and segment requests do not
/// re-read the state file from disk. The state never marks a segment held
/// before its bytes and segment hash are durable.
pub trait StateSource {
    /// The revision's state.
    fn revision_state(&self, m: &Manifest) -> io::Result<Arc<RevisionState>>;
}

/// Supplies node-wide status and optional capabilities implemented by the
/// daemon without coupling `server` to `daemon`.
pub trait StatusProvider: Send + Sync + 'static {
    /// The status GET /status reports.
    fn status(&self) -> StatusResponse;

    /// The provider as a [`Cataloger`], if it is one.
    fn as_cataloger(&self) -> Option<&dyn Cataloger> {
        None
    }

    /// The provider as a [`UseTracker`], if it is one.
    fn as_use_tracker(&self) -> Option<&dyn UseTracker> {
        None
    }

    /// The provider as a [`StateSource`], if it is one.
    fn as_state_source(&self) -> Option<&dyn StateSource> {
        None
    }
}

/// Classifies why a [`Puller`] or [`Relayer`] could not serve a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// The requested model or range is not pullable.
    NotPullable,
    /// No relayed peer holds the requested range.
    NotRelayed,
    /// A consumer checksum did not match.
    CheckFailed,
    /// Any other failure.
    Other,
}

/// An error returned by a [`Puller`] or [`Relayer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    msg: String,
}

/// Error message for [`Error::not_pullable`].
pub const ERR_NOT_PULLABLE: &str = "not available for pull-through";
/// Error message for [`Error::not_relayed`].
pub const ERR_NOT_RELAYED: &str = "no node relayed for holds the range";

impl Error {
    /// Creates an error with `kind` and `msg`.
    pub fn new(kind: ErrorKind, msg: impl Into<String>) -> Error {
        Error {
            kind,
            msg: msg.into(),
        }
    }

    /// Creates an [`ErrorKind::Other`] error.
    pub fn other(msg: impl Into<String>) -> Error {
        Error::new(ErrorKind::Other, msg)
    }

    /// A [`Puller`] will not fetch the requested model or range.
    pub fn not_pullable() -> Error {
        Error::new(ErrorKind::NotPullable, ERR_NOT_PULLABLE)
    }

    /// No node this node relays for holds the requested range.
    pub fn not_relayed() -> Error {
        Error::new(ErrorKind::NotRelayed, ERR_NOT_RELAYED)
    }

    /// A consumer checksum did not match.
    pub fn check_failed(msg: impl Into<String>) -> Error {
        Error::new(ErrorKind::CheckFailed, msg)
    }

    /// Returns the error kind.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Whether `self.kind() == ErrorKind::NotPullable`.
    pub fn is_not_pullable(&self) -> bool {
        self.kind == ErrorKind::NotPullable
    }

    /// Whether `self.kind() == ErrorKind::NotRelayed`.
    pub fn is_not_relayed(&self) -> bool {
        self.kind == ErrorKind::NotRelayed
    }

    /// Whether `self.kind() == ErrorKind::CheckFailed`.
    pub fn is_check_failed(&self) -> bool {
        self.kind == ErrorKind::CheckFailed
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}

/// The LAN-facing HTTP API. Build it with [`Server::new`], set what it
/// pulls and relays through, then serve it as an `Arc<dyn Handler>` with
/// [`serve_tcp`].
pub struct Server {
    store: Store,
    status: Arc<dyn StatusProvider>,
    /// `None` unless pull-through is on; see [`Server::set_puller`].
    puller: Option<Arc<dyn Puller>>,
    /// `None` unless relay mode is on; see [`Server::set_relayer`].
    relay: Option<Arc<dyn Relayer>>,
}

/// Validates a relative slash-separated path segment sequence: rejects empty
/// strings, leading/trailing `/`, `\`, `\0`, empty segments, and `.` / `..`.
pub(crate) fn valid_rel_path(s: &str) -> bool {
    if s.is_empty() || s.starts_with('/') || s.ends_with('/') || s.contains(['\\', '\0']) {
        return false;
    }
    s.split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

/// Validates a catalog model identifier: single safe path segment with no `/`.
pub(crate) fn valid_model(s: &str) -> bool {
    !s.contains('/') && valid_rel_path(s)
}

/// Validates a revision identifier (may contain `/` such as `refs/pr/1`).
pub(crate) fn valid_revision(s: &str) -> bool {
    valid_rel_path(s)
}

/// Splits a raw `/prefix/{model}/{revision}` remainder into exactly two
/// percent-decoded segments.
fn split_two_segments(rest: &str) -> Option<(String, String)> {
    let (m, r) = rest.split_once('/')?;
    if m.is_empty() || r.is_empty() || r.contains('/') {
        return None;
    }
    let m = percent_decode_strict(m).ok()?;
    let r = percent_decode_strict(r).ok()?;
    Some((m, r))
}

/// Splits a raw `/blob/{model}/{revision}/{path...}` remainder into decoded
/// `(model, revision, rel_path)`.
fn split_blob_segments(rest: &str) -> Option<(String, String, String)> {
    let mut parts = rest.splitn(3, '/');
    let (m, r, p) = (parts.next()?, parts.next()?, parts.next()?);
    if m.is_empty() || r.is_empty() || p.is_empty() {
        return None;
    }
    let m = percent_decode_strict(m).ok()?;
    let r = percent_decode_strict(r).ok()?;
    let mut decoded_parts = Vec::new();
    for seg in p.split('/') {
        decoded_parts.push(percent_decode_strict(seg).ok()?);
    }
    Some((m, r, decoded_parts.join("/")))
}

/// Splits a raw `/hf/{owner}/{repo}/resolve/{rev}/{path...}` remainder into
/// percent-decoded `(owner, repo, rev, rel_path)`.
fn split_hf_resolve_segments(rest: &str) -> Option<(String, String, String, String)> {
    let mut parts = rest.splitn(5, '/');
    let (owner, repo, resolve, rev, p) = (
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
    );
    if resolve != "resolve" || owner.is_empty() || repo.is_empty() || rev.is_empty() || p.is_empty()
    {
        return None;
    }
    let owner = percent_decode_strict(owner).ok()?;
    let repo = percent_decode_strict(repo).ok()?;
    let rev = percent_decode_strict(rev).ok()?;
    let mut decoded_parts = Vec::new();
    for seg in p.split('/') {
        decoded_parts.push(percent_decode_strict(seg).ok()?);
    }
    Some((owner, repo, rev, decoded_parts.join("/")))
}

impl Server {
    /// Creates a [`Server`] backed by `st` and `status`.
    pub fn new(st: Store, status: Arc<dyn StatusProvider>) -> Server {
        Server {
            store: st,
            status,
            puller: None,
            relay: None,
        }
    }

    async fn handle(&self, mut req: Request) -> Reply {
        let path = req.uri.path().to_string();
        let is_get = req.method == Method::GET || req.method == Method::HEAD;
        if path == "/status" {
            return if is_get {
                self.handle_status()
            } else {
                Reply::method_not_allowed("GET, HEAD")
            };
        }
        if let Some(rest) = path.strip_prefix("/manifest/") {
            if let Some((model, revision)) = split_two_segments(rest) {
                if !is_get {
                    return Reply::method_not_allowed("GET, HEAD");
                }
                req.set_path_values(vec![("model", model), ("revision", revision)]);
                return self.handle_manifest(&req).await;
            }
            return Reply::not_found();
        }
        if let Some(rest) = path.strip_prefix("/segments/") {
            if let Some((model, revision)) = split_two_segments(rest) {
                if !is_get {
                    return Reply::method_not_allowed("GET, HEAD");
                }
                req.set_path_values(vec![("model", model), ("revision", revision)]);
                return self.handle_segments(&req).await;
            }
            return Reply::not_found();
        }
        if let Some(rest) = path.strip_prefix("/blob/") {
            if let Some((model, revision, rel_path)) = split_blob_segments(rest) {
                if !is_get {
                    return Reply::method_not_allowed("GET, HEAD");
                }
                req.set_path_values(vec![
                    ("model", model),
                    ("revision", revision),
                    ("path", rel_path),
                ]);
                return self.handle_blob(&req).await;
            }
            return Reply::not_found();
        }
        if let Some(rest) = path.strip_prefix("/hf/") {
            if let Some((owner, repo, rev, rel_path)) = split_hf_resolve_segments(rest) {
                if !is_get {
                    return Reply::method_not_allowed("GET, HEAD");
                }
                req.set_path_values(vec![
                    ("owner", owner),
                    ("repo", repo),
                    ("rev", rev),
                    ("path", rel_path),
                ]);
                return self.handle_hf_resolve(&req).await;
            }
            return Reply::not_found();
        }
        Reply::not_found()
    }

    fn handle_status(&self) -> Reply {
        Reply::json(StatusCode::OK, &self.status.status())
    }

    async fn handle_manifest(&self, r: &Request) -> Reply {
        let (model, revision) = (r.path_value("model"), r.path_value("revision"));
        if !valid_model(model) || !valid_revision(revision) {
            return Reply::error("invalid model or revision", StatusCode::BAD_REQUEST);
        }
        match self.manifest_or_pull(&r.cancel, model, revision).await {
            Ok(Some(m)) => Reply::json(StatusCode::OK, &m),
            Ok(None) => Reply::not_found(),
            Err(e) => Reply::error(&e.to_string(), StatusCode::BAD_GATEWAY),
        }
    }

    /// The manifest for `model@revision`: the store's, or on a root the one
    /// it publishes. `Ok(None)` if there is neither.
    async fn manifest_or_pull(
        &self,
        cancel: &CancellationToken,
        model: &str,
        revision: &str,
    ) -> Result<Option<Manifest>, Error> {
        if let Ok(m) = self.load_manifest(model, revision).await {
            return Ok(Some(m));
        }
        let Some(p) = &self.puller else {
            return Ok(None);
        };
        match p.manifest(cancel, model, revision).await {
            Ok(pm) if pm.model == model && pm.revision == revision && pm.validate().is_ok() => {
                Ok(Some(pm))
            }
            Ok(_) => Err(Error::other("invalid manifest")),
            Err(e) if e.is_not_pullable() => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Loads and validates the store's manifest for `model@revision` off the
    /// async threads, rejecting invalid paths or mismatched manifest metadata.
    async fn load_manifest(&self, model: &str, revision: &str) -> io::Result<Manifest> {
        if !valid_model(model) || !valid_revision(revision) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid model or revision",
            ));
        }
        let st = self.store.clone();
        let (model, revision) = (model.to_string(), revision.to_string());
        blocking(move || {
            let m = st.load_manifest(&model, &revision)?;
            if m.model != model || m.revision != revision || m.validate().is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid manifest",
                ));
            }
            Ok(m)
        })
        .await
    }

    /// The state of m's revision: the provider's, if it is a StateSource,
    /// or the store's.
    async fn revision_state(&self, m: &Manifest) -> io::Result<Arc<RevisionState>> {
        let st = self.store.clone();
        let status = self.status.clone();
        let m = m.clone();
        blocking(move || match status.as_state_source() {
            Some(src) => src.revision_state(&m),
            None => st.load_state(&m).map(Arc::new),
        })
        .await
    }
}

impl Handler for Server {
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply> {
        self.handle(req).boxed()
    }
}

/// Runs blocking file work off the async threads.
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)))
}
