//! The local request API: named requests from consumers on this node, such
//! as gr8. Port of `local.go`.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use http::StatusCode;
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::STATE_READY;
use super::gohttp::{Handler, Mux, Reply, Request, parse_duration};
use crate::catalog::nullable;
use crate::request::{self, Request as NamedRequest};

/// The state of one named request: the request, and how much of what it
/// names this node holds. Its JSON is the request's fields, then these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestStatus {
    /// The request (embedded in Go: its fields are the status's).
    #[serde(flatten)]
    pub request: NamedRequest,
    /// pending (no manifest yet), downloading, ready (every piece is held
    /// and verified), or invalid (the request names a file or range the
    /// manifest does not have; it will not become ready).
    #[serde(default, deserialize_with = "nullable")]
    pub state: String,
    /// Bytes the request's pieces take, rounded out to whole segments.
    #[serde(default, deserialize_with = "nullable")]
    pub bytes_total: i64,
    /// Bytes of them held and verified.
    #[serde(default, deserialize_with = "nullable")]
    pub bytes_done: i64,
    /// Where the revision's files are, by their manifest paths. A piece is
    /// at its original offset in its file.
    #[serde(default, deserialize_with = "nullable")]
    pub dir: String,
    /// The last failure fetching the model, or why the request is invalid.
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub error: String,
}

impl RequestStatus {
    /// A status of `request` with nothing else set.
    pub fn new(request: NamedRequest) -> RequestStatus {
        RequestStatus {
            request,
            state: String::new(),
            bytes_total: 0,
            bytes_done: 0,
            dir: String::new(),
            error: String::new(),
        }
    }
}

impl Default for RequestStatus {
    fn default() -> Self {
        RequestStatus::new(NamedRequest::default())
    }
}

impl Deref for RequestStatus {
    type Target = NamedRequest;
    fn deref(&self) -> &NamedRequest {
        &self.request
    }
}

impl DerefMut for RequestStatus {
    fn deref_mut(&mut self) -> &mut NamedRequest {
        &mut self.request
    }
}

/// A request's state when the manifest shows it names something that does
/// not exist.
pub const STATE_INVALID: &str = "invalid";

/// What the local API needs from the daemon.
pub trait Requests: Send + Sync + 'static {
    /// Creates or replaces a request. [`request::Error::Invalid`] for one
    /// that is not well formed.
    fn put_request(&self, r: NamedRequest) -> Result<RequestStatus, request::Error>;
    /// The request's status, if there is one by that name.
    fn request_status(&self, name: &str) -> Option<RequestStatus>;
    /// Returns once the request is ready or invalid, or `cancel` ends,
    /// with its status then; `None` if there is no such request.
    fn wait_request<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        name: &'a str,
    ) -> BoxFuture<'a, Option<RequestStatus>>;
    /// Releases a request; whether there was one.
    fn delete_request(&self, name: &str) -> Result<bool, request::Error>;
    /// Every request's status.
    fn list_requests(&self) -> Vec<RequestStatus>;
    /// The catalog's models, so a consumer can find the catalog name of a
    /// source it knows (a Hugging Face repo) instead of being told it.
    fn catalog_models(&self) -> Vec<CatalogModel>;
}

/// One catalog entry as GET /catalog lists it: its name, revision and
/// source. Nothing else in the catalog (segment sizes, notes) is part of
/// the local API.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CatalogModel {
    /// The catalog name.
    #[serde(deserialize_with = "nullable")]
    pub name: String,
    /// The revision.
    #[serde(deserialize_with = "nullable")]
    pub revision: String,
    /// Where it comes from.
    pub source: CatalogSource,
}

/// A catalog entry's origin: type huggingface with repo, or type http with
/// url.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CatalogSource {
    /// "huggingface" or "http".
    #[serde(rename = "type", deserialize_with = "nullable")]
    pub kind: String,
    /// The Hugging Face repo.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub repo: String,
    /// The http source's URL.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub url: String,
}

/// Bounds a request's JSON. A fetch plan for one rank of a large MoE model
/// lists a few thousand ranges.
const MAX_REQUEST_BODY: usize = 16 << 20;

/// Bounds `?wait=`.
const MAX_WAIT: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Copy)]
enum Route {
    Catalog,
    List,
    Put,
    Get,
    Delete,
}

/// The local request API (Go's `NewLocal`'s handler).
struct Local {
    reqs: Arc<dyn Requests>,
    mux: Mux<Route>,
}

/// The handler of the local request API. It is for consumers on this
/// node, such as gr8, and is served on its own listener (a unix socket by
/// default), apart from the LAN API.
pub fn new_local(reqs: Arc<dyn Requests>) -> Arc<dyn Handler> {
    let mut mux = Mux::new();
    mux.handle("GET /catalog", Route::Catalog);
    mux.handle("GET /requests", Route::List);
    mux.handle("PUT /requests/{name}", Route::Put);
    mux.handle("GET /requests/{name}", Route::Get);
    mux.handle("DELETE /requests/{name}", Route::Delete);
    Arc::new(Local { reqs, mux })
}

#[derive(Serialize)]
struct CatalogList {
    models: Vec<CatalogModel>,
}

impl Handler for Local {
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply> {
        self.mux
            .dispatch(req, move |route, r| async move {
                match route {
                    Route::Catalog => {
                        let models = self.reqs.catalog_models();
                        Reply::json(StatusCode::OK, &CatalogList { models })
                    }
                    Route::List => self.list().await,
                    Route::Put => self.put(r).await,
                    Route::Get => self.get(r).await,
                    Route::Delete => self.delete(r).await,
                }
            })
            .boxed()
    }
}

impl Local {
    async fn put(&self, mut r: Request) -> Reply {
        let mut req = match read_request(&mut r).await {
            Ok(req) => req,
            Err(e) => {
                return Reply::error(&format!("bad request body: {e}"), StatusCode::BAD_REQUEST);
            }
        };
        let name = r.path_value("name").to_string();
        if !req.name.is_empty() && req.name != name {
            return Reply::error(
                &format!("body names request {}, path {name}", req.name),
                StatusCode::BAD_REQUEST,
            );
        }
        req.name = name;
        let reqs = self.reqs.clone();
        match tokio::task::spawn_blocking(move || reqs.put_request(req)).await {
            Ok(Ok(st)) => Reply::json(StatusCode::OK, &st),
            Ok(Err(e)) if e.is_invalid() => Reply::error(&e.to_string(), StatusCode::BAD_REQUEST),
            Ok(Err(e)) => Reply::error(&e.to_string(), StatusCode::INTERNAL_SERVER_ERROR),
            Err(e) => Reply::error(&e.to_string(), StatusCode::INTERNAL_SERVER_ERROR),
        }
    }

    async fn get(&self, r: Request) -> Reply {
        let name = r.path_value("name");
        let wait = r.query_get("wait");
        if wait.is_empty() {
            let (reqs, name) = (self.reqs.clone(), name.to_string());
            return match tokio::task::spawn_blocking(move || reqs.request_status(&name)).await {
                Ok(Some(st)) => Reply::json(StatusCode::OK, &st),
                Ok(None) => Reply::not_found(),
                Err(e) => Reply::error(&e.to_string(), StatusCode::INTERNAL_SERVER_ERROR),
            };
        }
        let d = match parse_duration(&wait) {
            Ok(d) if d >= 0 => Duration::from_nanos(d as u64).min(MAX_WAIT),
            _ => {
                return Reply::error("wait: want a duration such as 30s", StatusCode::BAD_REQUEST);
            }
        };
        let cancel = r.cancel.child_token();
        let timer = {
            let c = cancel.clone();
            tokio::spawn(async move {
                tokio::time::sleep(d).await;
                c.cancel();
            })
        };
        if d.is_zero() {
            cancel.cancel();
        }
        let st = self.reqs.wait_request(&cancel, name).await;
        timer.abort();
        cancel.cancel();
        match st {
            None => Reply::not_found(),
            Some(st) if st.state == STATE_READY => Reply::json(StatusCode::OK, &st),
            Some(st) if st.state == STATE_INVALID => {
                Reply::json(StatusCode::UNPROCESSABLE_ENTITY, &st)
            }
            // Not ready in time.
            Some(st) => Reply::json(StatusCode::GATEWAY_TIMEOUT, &st),
        }
    }

    async fn list(&self) -> Reply {
        let reqs = self.reqs.clone();
        match tokio::task::spawn_blocking(move || reqs.list_requests()).await {
            Ok(list) => Reply::json(StatusCode::OK, &list),
            Err(e) => Reply::error(&e.to_string(), StatusCode::INTERNAL_SERVER_ERROR),
        }
    }

    async fn delete(&self, r: Request) -> Reply {
        let reqs = self.reqs.clone();
        let name = r.path_value("name").to_string();
        match tokio::task::spawn_blocking(move || reqs.delete_request(&name)).await {
            Ok(Ok(true)) => Reply::new(StatusCode::NO_CONTENT),
            Ok(Ok(false)) => Reply::not_found(),
            Ok(Err(e)) => Reply::error(&e.to_string(), StatusCode::INTERNAL_SERVER_ERROR),
            Err(e) => Reply::error(&e.to_string(), StatusCode::INTERNAL_SERVER_ERROR),
        }
    }
}

/// Decodes a PUT body as Go's handler does: through a 16 MiB
/// `MaxBytesReader`, unknown fields an error, exactly one JSON value.
async fn read_request(r: &mut Request) -> Result<NamedRequest, String> {
    let mut data = BytesMut::new();
    let mut over = false;
    while let Some(frame) = r.body.frame().await {
        let frame = frame.map_err(|e| e.to_string())?;
        if let Ok(b) = frame.into_data() {
            data.extend_from_slice(&b);
            if data.len() > MAX_REQUEST_BODY {
                over = true;
                break;
            }
        }
    }
    let data: Bytes = data.freeze();
    if !over {
        return NamedRequest::from_json_strict(&data);
    }
    // Go decodes what fits the limit: a value that ends inside it is read
    // (and anything after it is "more than one JSON value"); one that does
    // not is cut short by the limit.
    let data = &data[..MAX_REQUEST_BODY];
    let mut it = serde_json::Deserializer::from_slice(data).into_iter::<serde_json::Value>();
    match it.next() {
        Some(Ok(_)) => {
            let end = it.byte_offset();
            NamedRequest::from_json_strict(&data[..end])?;
            Err("more than one JSON value".to_string())
        }
        // A syntax error before the limit, as from_json_strict words it.
        Some(Err(e)) if !e.is_eof() => Err(NamedRequest::from_json_strict(data)
            .err()
            .unwrap_or_else(|| e.to_string())),
        _ => Err("http: request body too large".to_string()),
    }
}

/// `h`, answering 401 to any request that does not carry
/// `Authorization: Bearer token`. An empty token returns `h` as it is.
pub fn with_token(h: Arc<dyn Handler>, token: &str) -> Arc<dyn Handler> {
    if token.is_empty() {
        return h;
    }
    Arc::new(Token {
        inner: h,
        want: format!("Bearer {token}").into_bytes(),
    })
}

struct Token {
    inner: Arc<dyn Handler>,
    want: Vec<u8>,
}

impl Handler for Token {
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply> {
        let got = req
            .headers
            .get(http::header::AUTHORIZATION)
            .map(|v| v.as_bytes())
            .unwrap_or_default();
        if !constant_time_eq(got, &self.want) {
            let mut r = Reply::error("unauthorized", StatusCode::UNAUTHORIZED);
            r.set_header("WWW-Authenticate", "Bearer");
            return async move { r }.boxed();
        }
        self.inner.serve_http(req)
    }
}

/// Go's `subtle.ConstantTimeCompare(a, b) == 1`.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}
