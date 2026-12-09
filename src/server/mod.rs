//! Port of the Go package `internal/server`: the LAN-facing HTTP API every
//! node exposes, root or peer alike: `/status`, `/manifest/{model}/{revision}`,
//! `/segments/{model}/{revision}` and `/blob/{model}/{revision}/{path}`; and
//! the local request API ([`new_local`]). See docs/protocol.md for the wire
//! format. This file is the port of `server.go`; [`gohttp`] holds the parts
//! of Go's `net/http` the handlers rely on, so they answer as Go's do.

mod blob;
pub mod gohttp;
mod local;
mod pull;
mod relay;
mod segments;
mod sniff;

#[cfg(test)]
mod gohttp_test;
#[cfg(test)]
mod local_test;
#[cfg(test)]
mod oracle_test;
#[cfg(test)]
mod server_test;
#[cfg(test)]
mod small_test;
#[cfg(test)]
mod testutil;

use std::fmt;
use std::io;
use std::sync::Arc;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::catalog::nullable;
use crate::request::gotime;
use crate::store::{FileManifest, Manifest, RevisionState, Store};

pub use gohttp::{
    Body, ByteStream, DoneFn, Handler, OnDrop, Reply, Request, RequestBody, serve_request,
    serve_tcp, serve_unix,
};
pub use local::{
    CatalogModel, CatalogSource, RequestStatus, Requests, STATE_INVALID, new_local, with_token,
};
pub use pull::{
    HEADER_NO_PULL, HEADER_PRIORITY, HEADER_RANGE_XXH64, HEADER_SEGMENT_SHA256,
    HEADER_SEGMENT_TRUST, MAX_CLAIM_SEGMENTS, Puller, priority, with_priority,
};
pub use relay::{HEADER_RELAYED, RELAY_BUFFER, RelayResponse, RelayedHolder, Relayer};
pub use segments::{BITS_PARAM, FileSegments, SegmentsResponse, held_ranges};

use gohttp::Mux;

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
}

/// A node's disk budget and use.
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
    /// What eviction could remove now. Counted only with a budget.
    #[serde(deserialize_with = "nullable")]
    pub evictable_bytes: i64,
}

/// Says whether the node's catalog names a model revision (Go's
/// `Cataloger`, which a `StatusProvider` may implement).
pub trait Cataloger {
    /// Whether the catalog names model@revision.
    fn cataloged(&self, model: &str, revision: &str) -> bool;
}

/// Told when a range starts being served (Go's `UseTracker`, which a
/// `StatusProvider` may implement). The function it returns is called when
/// serving ends. Eviction keeps a segment that is being served, and
/// removes the least recently used first.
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

/// Returns the state the node keeps in memory for a revision, so a blob
/// request need not read the state file (Go's `StateSource`, which a
/// `StatusProvider` may implement). The state in memory never holds a
/// segment before its bytes and segment hash are on disk.
pub trait StateSource {
    /// The revision's state.
    fn revision_state(&self, m: &Manifest) -> io::Result<Arc<RevisionState>>;
}

/// Supplies the current node-wide status. It is implemented by the daemon;
/// the server depends only on this narrow trait so it never depends on the
/// daemon. The `as_*` methods stand for Go's type assertions on the
/// provider: return `Some(self)` for each optional trait implemented.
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

/// Why a [`Puller`] or [`Relayer`] did not serve: Go's error values the
/// server tells apart with `errors.Is`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Go's `ErrNotPullable`.
    NotPullable,
    /// Go's `ErrNotRelayed`.
    NotRelayed,
    /// An error wrapping `store.ErrCheckFailed`.
    CheckFailed,
    /// Anything else.
    Other,
}

/// An error from a [`Puller`] or [`Relayer`]: its kind, and its text as
/// the server writes it in a response body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    msg: String,
}

/// The text of [`Error::not_pullable`] (Go's `ErrNotPullable`).
pub const ERR_NOT_PULLABLE: &str = "not available for pull-through";
/// The text of [`Error::not_relayed`] (Go's `ErrNotRelayed`).
pub const ERR_NOT_RELAYED: &str = "no node relayed for holds the range";

impl Error {
    /// An error of `kind` with text `msg`, as Go's `fmt.Errorf("...: %w")`
    /// wrapping the error of that kind.
    pub fn new(kind: ErrorKind, msg: impl Into<String>) -> Error {
        Error {
            kind,
            msg: msg.into(),
        }
    }

    /// An error that is none of the kinds the server tells apart.
    pub fn other(msg: impl Into<String>) -> Error {
        Error::new(ErrorKind::Other, msg)
    }

    /// Go's `ErrNotPullable`: a Puller will not fetch that model or range.
    pub fn not_pullable() -> Error {
        Error::new(ErrorKind::NotPullable, ERR_NOT_PULLABLE)
    }

    /// Go's `ErrNotRelayed`: no node this one relays for holds the range.
    pub fn not_relayed() -> Error {
        Error::new(ErrorKind::NotRelayed, ERR_NOT_RELAYED)
    }

    /// A consumer checksum did not match (wraps `store.ErrCheckFailed`).
    pub fn check_failed(msg: impl Into<String>) -> Error {
        Error::new(ErrorKind::CheckFailed, msg)
    }

    /// The error's kind.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// `errors.Is(err, ErrNotPullable)`.
    pub fn is_not_pullable(&self) -> bool {
        self.kind == ErrorKind::NotPullable
    }

    /// `errors.Is(err, ErrNotRelayed)`.
    pub fn is_not_relayed(&self) -> bool {
        self.kind == ErrorKind::NotRelayed
    }

    /// `errors.Is(err, store.ErrCheckFailed)`.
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
    mux: Mux<Route>,
}

#[derive(Clone, Copy)]
enum Route {
    Status,
    Manifest,
    Segments,
    Blob,
}

impl Server {
    /// A Server backed by `st` for file/manifest data and `status` for the
    /// node-wide status it reports. Go's `New`.
    pub fn new(st: Store, status: Arc<dyn StatusProvider>) -> Server {
        let mut mux = Mux::new();
        mux.handle("GET /status", Route::Status);
        mux.handle("GET /manifest/{model}/{revision}", Route::Manifest);
        mux.handle("GET /segments/{model}/{revision}", Route::Segments);
        mux.handle("GET /blob/{model}/{revision}/{path...}", Route::Blob);
        mux.handle("HEAD /blob/{model}/{revision}/{path...}", Route::Blob);
        Server {
            store: st,
            status,
            puller: None,
            relay: None,
            mux,
        }
    }

    async fn handle(&self, req: Request) -> Reply {
        self.mux
            .dispatch(req, |route, r| async move {
                match route {
                    Route::Status => self.handle_status(),
                    Route::Manifest => self.handle_manifest(&r).await,
                    Route::Segments => self.handle_segments(&r).await,
                    Route::Blob => self.handle_blob(&r).await,
                }
            })
            .await
    }

    fn handle_status(&self) -> Reply {
        Reply::json(StatusCode::OK, &self.status.status())
    }

    async fn handle_manifest(&self, r: &Request) -> Reply {
        let (model, revision) = (r.path_value("model"), r.path_value("revision"));
        let mut m = self.load_manifest(model, revision).await.ok();
        if m.is_none()
            && let Some(p) = &self.puller
        {
            match p.manifest(&r.cancel, model, revision).await {
                Ok(pm) => m = Some(pm),
                Err(e) if e.is_not_pullable() => {}
                Err(e) => return Reply::error(&e.to_string(), StatusCode::BAD_GATEWAY),
            }
        }
        match m {
            Some(m) => Reply::json(StatusCode::OK, &m),
            None => Reply::not_found(),
        }
    }

    /// The store's manifest for model@revision, read off the async threads.
    async fn load_manifest(&self, model: &str, revision: &str) -> io::Result<Manifest> {
        let st = self.store.clone();
        let (model, revision) = (model.to_string(), revision.to_string());
        blocking(move || st.load_manifest(&model, &revision)).await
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
