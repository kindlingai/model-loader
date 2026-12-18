//! The local request API: named requests from consumers on this node, such
//! as gr8.

use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use ::http::{Method, StatusCode};
use bytes::{Bytes, BytesMut};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio_util::sync::CancellationToken;

use super::STATE_READY;
use super::http::{Handler, Reply, Request, percent_decode_strict};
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

/// A catalog entry's origin locators.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CatalogSource {
    /// Source transport label (`"huggingface"`, `"http"`, or `"p2p"`).
    #[serde(
        rename = "type",
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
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
    /// The peer-to-peer magnet URI.
    #[serde(
        skip_serializing_if = "String::is_empty",
        deserialize_with = "nullable"
    )]
    pub magnet: String,
}

/// Bounds a request's JSON. A fetch plan for one rank of a large MoE model
/// lists a few thousand ranges.
const MAX_REQUEST_BODY: usize = 16 << 20;

/// Bounds `?wait=`.
const MAX_WAIT: Duration = Duration::from_secs(30 * 60);

/// Bounds how long reading a `PUT /requests/{name}` body may take.
const READ_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The local request API handler.
struct Local {
    reqs: Arc<dyn Requests>,
}

/// The handler of the local request API. It is for consumers on this
/// node, such as gr8, and is served on its own listener (a unix socket by
/// default), apart from the LAN API.
pub fn new_local(reqs: Arc<dyn Requests>) -> Arc<dyn Handler> {
    Arc::new(Local { reqs })
}

#[derive(Serialize)]
struct CatalogList {
    models: Vec<CatalogModel>,
}

impl Handler for Local {
    fn serve_http(&self, mut req: Request) -> BoxFuture<'_, Reply> {
        async move {
            let path = req.uri.path().to_string();
            let is_get = req.method == Method::GET || req.method == Method::HEAD;
            if path == "/catalog" {
                return if is_get {
                    let models = self.reqs.catalog_models();
                    Reply::json(StatusCode::OK, &CatalogList { models })
                } else {
                    Reply::method_not_allowed("GET, HEAD")
                };
            }
            if path == "/requests" {
                return if is_get {
                    self.list().await
                } else {
                    Reply::method_not_allowed("GET, HEAD")
                };
            }
            if let Some(raw_name) = path.strip_prefix("/requests/")
                && !raw_name.is_empty()
                && !raw_name.contains('/')
                && let Ok(name) = percent_decode_strict(raw_name)
            {
                req.set_path_values(vec![("name", name)]);
                return match req.method {
                    Method::GET | Method::HEAD => self.get(req).await,
                    Method::PUT => self.put(req).await,
                    Method::DELETE => self.delete(req).await,
                    _ => Reply::method_not_allowed("DELETE, GET, HEAD, PUT"),
                };
            }
            Reply::not_found()
        }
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
        let ttl = r.query_get("ttl");
        if !ttl.is_empty() {
            let d = match parse_duration(&ttl) {
                Ok(d) if d > 0 => d as u64,
                _ => {
                    return Reply::error(
                        "ttl: want a positive duration such as 5m",
                        StatusCode::BAD_REQUEST,
                    );
                }
            };
            let secs = d.div_ceil(1_000_000_000).min(u64::from(u32::MAX));
            if req.ttl_seconds == 0 {
                req.ttl_seconds = secs;
            }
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
        let st = if d.is_zero() {
            cancel.cancel();
            self.reqs.wait_request(&cancel, name).await
        } else {
            let wait_fut = self.reqs.wait_request(&cancel, name);
            tokio::pin!(wait_fut);
            tokio::select! {
                st = &mut wait_fut => st,
                () = tokio::time::sleep(d) => {
                    cancel.cancel();
                    wait_fut.await
                }
            }
        };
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

/// Decodes a `PUT /requests/{name}` body with a 16 MiB cap, strict JSON
/// decoding (no unknown fields), and a read timeout.
async fn read_request(r: &mut Request) -> Result<NamedRequest, String> {
    let mut data = BytesMut::new();
    let mut over = false;
    let cancel = r.cancel.clone();
    let read_body = async {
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
        Ok::<(), String>(())
    };
    tokio::select! {
        res = tokio::time::timeout(READ_REQUEST_TIMEOUT, read_body) => match res {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err("request body read timed out".to_string()),
        },
        () = cancel.cancelled() => return Err("request canceled".to_string()),
    }
    let data: Bytes = data.freeze();
    if !over {
        return NamedRequest::from_json_strict(&data);
    }
    // Decode what fits within the limit: a complete JSON value inside the limit
    // followed by extra bytes reports "more than one JSON value"; a truncated
    // value reports "http: request body too large".
    let data = &data[..MAX_REQUEST_BODY];
    let mut it = serde_json::Deserializer::from_slice(data).into_iter::<serde_json::Value>();
    match it.next() {
        Some(Ok(_)) => {
            let end = it.byte_offset();
            NamedRequest::from_json_strict(&data[..end])?;
            Err("more than one JSON value".to_string())
        }
        Some(Err(e)) if !e.is_eof() => Err(NamedRequest::from_json_strict(data)
            .err()
            .unwrap_or_else(|| e.to_string())),
        _ => Err("http: request body too large".to_string()),
    }
}

/// Wraps `h`, answering `401 Unauthorized` to any request without
/// `Authorization: Bearer <token>`. An empty token returns `h` unchanged.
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
            .get(::http::header::AUTHORIZATION)
            .map(|v| v.as_bytes())
            .unwrap_or_default();
        if !bool::from(got.ct_eq(&self.want)) {
            let mut r = Reply::error("unauthorized", StatusCode::UNAUTHORIZED);
            r.set_header("WWW-Authenticate", "Bearer");
            return async move { r }.boxed();
        }
        self.inner.serve_http(req)
    }
}

/// Parses a duration string such as `"30s"`, `"20ms"`, or `"1h30m"` into
/// signed nanoseconds, rejecting overflow and invalid units.
fn parse_duration(orig: &str) -> Result<i64, ()> {
    const MAX: u64 = 1 << 63;
    let mut s = orig.as_bytes();
    let mut d: u64 = 0;
    let mut neg = false;
    if let Some(&c) = s.first()
        && (c == b'-' || c == b'+')
    {
        neg = c == b'-';
        s = &s[1..];
    }
    if s == b"0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(());
    }
    while !s.is_empty() {
        if !(s[0] == b'.' || s[0].is_ascii_digit()) {
            return Err(());
        }
        let mut v: u64 = 0;
        let mut i = 0;
        while i < s.len() && s[i].is_ascii_digit() {
            if v > MAX / 10 {
                return Err(());
            }
            v = v * 10 + u64::from(s[i] - b'0');
            if v > MAX {
                return Err(());
            }
            i += 1;
        }
        let pre = i > 0;
        s = &s[i..];
        let (mut f, mut scale, mut post) = (0u64, 1f64, false);
        if s.first() == Some(&b'.') {
            s = &s[1..];
            let mut i = 0;
            let mut overflow = false;
            while i < s.len() && s[i].is_ascii_digit() {
                if !overflow {
                    if f > (MAX - 1) / 10 {
                        overflow = true;
                    } else {
                        let y = f * 10 + u64::from(s[i] - b'0');
                        if y > MAX {
                            overflow = true;
                        } else {
                            f = y;
                            scale *= 10.0;
                        }
                    }
                }
                i += 1;
            }
            post = i > 0;
            s = &s[i..];
        }
        if !pre && !post {
            return Err(());
        }
        let i = s
            .iter()
            .position(|&c| c == b'.' || c.is_ascii_digit())
            .unwrap_or(s.len());
        if i == 0 {
            return Err(());
        }
        let unit: u64 = match std::str::from_utf8(&s[..i]) {
            Ok("ns") => 1,
            Ok("us" | "µs" | "μs") => 1_000,
            Ok("ms") => 1_000_000,
            Ok("s") => 1_000_000_000,
            Ok("m") => 60_000_000_000,
            Ok("h") => 3_600_000_000_000,
            _ => return Err(()),
        };
        s = &s[i..];
        if v > MAX / unit {
            return Err(());
        }
        v *= unit;
        if f > 0 {
            let frac = (f as f64 * (unit as f64 / scale)) as u64;
            v = v.checked_add(frac).ok_or(())?;
            if v > MAX {
                return Err(());
            }
        }
        d = d.checked_add(v).ok_or(())?;
        if d > MAX {
            return Err(());
        }
    }
    if neg {
        return Ok((d as i64).wrapping_neg());
    }
    if d > MAX - 1 {
        return Err(());
    }
    Ok(d as i64)
}
