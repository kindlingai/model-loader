//! Lean, hardened HTTP/1.1 server primitives built directly over `hyper` 1.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{BoxStream, StreamExt};
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use http::{Method, StatusCode, Uri};
use http_body_util::combinators::{BoxBody, UnsyncBoxBody};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use tokio_util::sync::{CancellationToken, DropGuard};

pub use super::serve::serve_tcp;
#[cfg(unix)]
pub use super::serve::serve_unix;

pub type Body = UnsyncBoxBody<Bytes, io::Error>;
pub type RequestBody = BoxBody<Bytes, io::Error>;
pub type ByteStream = BoxStream<'static, io::Result<Bytes>>;
pub type DoneFn = Box<dyn FnOnce() + Send>;

/// An HTTP request handler.
pub trait Handler: Send + Sync + 'static {
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply>;
}

/// An incoming HTTP request passed to a [`Handler`].
pub struct Request {
    pub method: Method,
    pub uri: Uri,
    pub headers: HeaderMap,
    pub body: RequestBody,
    /// Cancelled when the client disconnects or the response finishes.
    pub cancel: CancellationToken,
    path_values: Vec<(&'static str, String)>,
}

impl Request {
    pub fn new<B>(req: http::Request<B>) -> Request
    where
        B: HttpBody<Data = Bytes> + Send + Sync + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (parts, body) = req.into_parts();
        Request {
            method: parts.method,
            uri: parts.uri,
            headers: parts.headers,
            body: body.map_err(|e| io::Error::other(e.into())).boxed(),
            cancel: CancellationToken::new(),
            path_values: Vec::new(),
        }
    }

    pub(crate) fn set_path_values(&mut self, values: Vec<(&'static str, String)>) {
        self.path_values = values;
    }

    pub fn path_value(&self, name: &str) -> &str {
        self.path_values
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }

    pub fn header(&self, name: &str) -> String {
        self.headers
            .get(name)
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
            .unwrap_or_default()
    }

    pub fn query_get(&self, key: &str) -> String {
        query_get(self.uri.query().unwrap_or(""), key)
    }
}

/// Invokes a [`DoneFn`] when dropped, keeping resources alive until streaming ends.
pub struct OnDrop(Option<DoneFn>);

impl OnDrop {
    pub fn new(f: DoneFn) -> OnDrop {
        OnDrop(Some(f))
    }
}

impl Drop for OnDrop {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

/// A handler's response: status, headers, body, and drop guards kept until the
/// response body completes.
pub struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    body: ReplyBody,
    keep: Vec<OnDrop>,
}

enum ReplyBody {
    Full(Bytes),
    Stream(ByteStream),
}

impl Reply {
    pub fn new(status: StatusCode) -> Reply {
        Reply::with_body(status, Bytes::new())
    }

    pub fn with_body(status: StatusCode, body: impl Into<Bytes>) -> Reply {
        Reply {
            status,
            headers: HeaderMap::new(),
            body: ReplyBody::Full(body.into()),
            keep: Vec::new(),
        }
    }

    pub fn stream(status: StatusCode, body: ByteStream) -> Reply {
        Reply {
            status,
            headers: HeaderMap::new(),
            body: ReplyBody::Stream(body),
            keep: Vec::new(),
        }
    }

    pub fn set_header(&mut self, name: &str, value: &str) {
        if let (Ok(n), Ok(v)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            self.headers.insert(n, v);
        }
    }

    pub fn keep(mut self, d: Option<OnDrop>) -> Reply {
        self.keep.extend(d);
        self
    }

    pub fn body_bytes(&self) -> Option<&Bytes> {
        match &self.body {
            ReplyBody::Full(b) => Some(b),
            ReplyBody::Stream(_) => None,
        }
    }

    pub fn error(text: &str, status: StatusCode) -> Reply {
        let mut r = Reply::with_body(status, format!("{text}\n"));
        r.set_header("Content-Type", "text/plain; charset=utf-8");
        r.set_header("X-Content-Type-Options", "nosniff");
        r
    }

    pub fn not_found() -> Reply {
        Reply::error("404 page not found", StatusCode::NOT_FOUND)
    }

    pub fn method_not_allowed(allow: &str) -> Reply {
        let mut r = Reply::error("method not allowed", StatusCode::METHOD_NOT_ALLOWED);
        r.set_header("Allow", allow);
        r
    }

    pub fn json<T: serde::Serialize + ?Sized>(status: StatusCode, v: &T) -> Reply {
        let mut body = crate::store::to_go_json(v, false).unwrap_or_default();
        body.push(b'\n');
        Reply::json_bytes(status, body)
    }

    pub(crate) fn json_bytes(status: StatusCode, body: impl Into<Bytes>) -> Reply {
        let mut r = Reply::with_body(status, body);
        r.set_header("Content-Type", "application/json");
        r
    }
}

fn empty_body() -> Body {
    Full::new(Bytes::new())
        .map_err(|e| match e {})
        .boxed_unsync()
}

/// Converts a handler's [`Reply`] into a `hyper` response without buffering or
/// MIME-sniffing streaming bodies.
pub(crate) fn finish(
    method: &Method,
    mut reply: Reply,
    guard: Option<DropGuard>,
) -> http::Response<Body> {
    let allowed = !(reply.status.is_informational()
        || reply.status == StatusCode::NO_CONTENT
        || reply.status == StatusCode::NOT_MODIFIED);
    let body: Body = if !allowed {
        reply.headers.remove(header::CONTENT_LENGTH);
        reply.headers.remove(header::TRANSFER_ENCODING);
        if reply.status == StatusCode::NOT_MODIFIED {
            reply.headers.remove(header::CONTENT_TYPE);
        }
        empty_body()
    } else if method == Method::HEAD {
        if let ReplyBody::Full(ref b) = reply.body
            && !reply.headers.contains_key(header::CONTENT_LENGTH)
        {
            reply.set_header("Content-Length", &b.len().to_string());
        }
        empty_body()
    } else {
        match reply.body {
            ReplyBody::Full(b) => Full::new(b).map_err(|e| match e {}).boxed_unsync(),
            ReplyBody::Stream(s) => {
                BodyExt::boxed_unsync(StreamBody::new(s.map(|r| r.map(Frame::data))))
            }
        }
    };
    let body = KeepBody {
        inner: body,
        _keep: reply.keep,
        _guard: guard,
    }
    .boxed_unsync();
    let mut resp = http::Response::new(body);
    *resp.status_mut() = reply.status;
    *resp.headers_mut() = reply.headers;
    resp
}

struct KeepBody {
    inner: Body,
    _keep: Vec<OnDrop>,
    _guard: Option<DropGuard>,
}

impl HttpBody for KeepBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Dispatches `req` through `h` and finalizes the HTTP response.
pub async fn serve_request<B>(h: &dyn Handler, req: http::Request<B>) -> http::Response<Body>
where
    B: HttpBody<Data = Bytes> + Send + Sync + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let req = Request::new(req);
    let method = req.method.clone();
    if req.uri.path() == "*" || percent_decode_strict(req.uri.path()).is_err() {
        let mut r = Reply::with_body(StatusCode::BAD_REQUEST, "400 Bad Request");
        r.set_header("Content-Type", "text/plain; charset=utf-8");
        r.set_header("Connection", "close");
        return finish(&method, r, None);
    }
    let guard = req.cancel.clone().drop_guard();
    let reply = h.serve_http(req).await;
    finish(&method, reply, Some(guard))
}

/// Percent-decodes `s`, rejecting malformed `%XX` escapes and invalid UTF-8.
pub(crate) fn percent_decode_strict(s: &str) -> Result<String, ()> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(());
            }
            let hi = (bytes[i + 1] as char).to_digit(16).ok_or(())? as u8;
            let lo = (bytes[i + 2] as char).to_digit(16).ok_or(())? as u8;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

fn query_unescape(s: &str) -> Result<String, ()> {
    if !s.contains('+') {
        return percent_decode_strict(s);
    }
    percent_decode_strict(&s.replace('+', " "))
}

pub(crate) fn query_get(query: &str, key: &str) -> String {
    for part in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        if let (Ok(k), Ok(v)) = (query_unescape(k), query_unescape(v))
            && k == key
        {
            return v;
        }
    }
    String::new()
}
