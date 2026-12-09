//! The parts of Go's `net/http` the server's handlers rely on, so the Rust
//! server answers on the wire as the Go one does: `ServeMux` routing (path
//! cleaning, `{name}` and `{name...}` wildcards matched against unescaped
//! segments, 307 redirects, 405 with `Allow` vs 404), `http.Error`,
//! `http.NotFound`, `http.Redirect`, the response writer's automatic
//! `Content-Length` and `Content-Type` sniffing, `url.Values.Get`,
//! `time.ParseDuration`, and `http.Server.Serve` on a TCP or unix listener.

use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream, StreamExt};
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use http::{Method, StatusCode, Uri};
use http_body_util::combinators::{BoxBody, UnsyncBoxBody};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, UnixListener};
use tokio::task::JoinSet;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::sniff::{SNIFF_LEN, detect_content_type};

/// A response body.
pub type Body = UnsyncBoxBody<Bytes, io::Error>;

/// A request body.
pub type RequestBody = BoxBody<Bytes, io::Error>;

/// A response body as a stream of chunks.
pub type ByteStream = BoxStream<'static, io::Result<Bytes>>;

/// An HTTP handler: Go's `http.Handler`.
pub trait Handler: Send + Sync + 'static {
    /// Answers `req`. Go's `ServeHTTP`.
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply>;
}

/// A request as a handler sees it: Go's `*http.Request`.
pub struct Request {
    /// The method.
    pub method: Method,
    /// The request target as sent.
    pub uri: Uri,
    /// The request headers.
    pub headers: HeaderMap,
    /// The request body.
    pub body: RequestBody,
    /// Go's `r.Context()`: cancelled when the client goes away or the
    /// response has been written.
    pub cancel: CancellationToken,
    path_values: Vec<(String, String)>,
}

impl Request {
    /// A request for `req`, with a fresh cancellation token.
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

    /// The value of the pattern wildcard `name`, or "" (Go's `PathValue`).
    pub fn path_value(&self, name: &str) -> &str {
        self.path_values
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }

    /// The first value of header `name`, or "" (Go's `Header.Get`).
    pub fn header(&self, name: &str) -> String {
        header_get(&self.headers, name)
    }

    /// The first value of query parameter `key`, or "" (Go's
    /// `r.URL.Query().Get`).
    pub fn query_get(&self, key: &str) -> String {
        query_get(self.uri.query().unwrap_or(""), key)
    }
}

/// The first value of header `name` in `h`, or "".
pub(crate) fn header_get(h: &HeaderMap, name: &str) -> String {
    h.get(name)
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
        .unwrap_or_default()
}

/// A function to call once some work is done: Go's `func()` a
/// [`super::UseTracker`] or [`super::Relayer`] returns.
pub type DoneFn = Box<dyn FnOnce() + Send>;

/// Runs a function when dropped: a Go `defer` that must last until the
/// response has been written.
pub struct OnDrop(Option<DoneFn>);

impl OnDrop {
    /// Calls `f` when the value is dropped.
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

/// A handler's answer: status, headers and body, as a Go handler writes
/// them to its `ResponseWriter`. [`finish`] adds what Go's server adds.
pub struct Reply {
    /// The status.
    pub status: StatusCode,
    /// The headers the handler set.
    pub headers: HeaderMap,
    body: ReplyBody,
    keep: Vec<OnDrop>,
}

enum ReplyBody {
    /// The whole body, written before the handler returned.
    Full(Bytes),
    /// A body streamed after the headers.
    Stream(ByteStream),
}

impl Reply {
    /// A reply of `status` with no headers and no body.
    pub fn new(status: StatusCode) -> Reply {
        Reply::with_body(status, Bytes::new())
    }

    /// A reply of `status` with the whole body `body`.
    pub fn with_body(status: StatusCode, body: impl Into<Bytes>) -> Reply {
        Reply {
            status,
            headers: HeaderMap::new(),
            body: ReplyBody::Full(body.into()),
            keep: Vec::new(),
        }
    }

    /// A reply of `status` whose body is streamed from `body`.
    pub fn stream(status: StatusCode, body: ByteStream) -> Reply {
        Reply {
            status,
            headers: HeaderMap::new(),
            body: ReplyBody::Stream(body),
            keep: Vec::new(),
        }
    }

    /// Sets header `name` to `value` (Go's `Header().Set`). A value that
    /// is not a valid header value is left out.
    pub fn set_header(&mut self, name: &str, value: &str) {
        if let (Ok(n), Ok(v)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            self.headers.insert(n, v);
        }
    }

    /// Keeps `d` until the reply has been written.
    pub fn keep(mut self, d: Option<OnDrop>) -> Reply {
        self.keep.extend(d);
        self
    }

    /// The whole body, for a reply that has one (tests).
    pub fn body_bytes(&self) -> Option<&Bytes> {
        match &self.body {
            ReplyBody::Full(b) => Some(b),
            ReplyBody::Stream(_) => None,
        }
    }

    /// Go's `http.Error`: `text` and a newline as text/plain.
    pub fn error(text: &str, status: StatusCode) -> Reply {
        let mut r = Reply::with_body(status, format!("{text}\n"));
        r.set_header("Content-Type", "text/plain; charset=utf-8");
        r.set_header("X-Content-Type-Options", "nosniff");
        r
    }

    /// Go's `http.NotFound`.
    pub fn not_found() -> Reply {
        Reply::error("404 page not found", StatusCode::NOT_FOUND)
    }

    /// The server's `writeJSON`: `v` as Go's `json.Encoder` writes it,
    /// with a trailing newline.
    pub fn json<T: serde::Serialize + ?Sized>(status: StatusCode, v: &T) -> Reply {
        let mut body = crate::store::to_go_json(v, false).unwrap_or_default();
        body.push(b'\n');
        let mut r = Reply::with_body(status, body);
        r.set_header("Content-Type", "application/json");
        r
    }

    /// Go's `http.Redirect(w, r, url, code)` for an absolute-path `url`.
    pub fn redirect(method: &Method, url: &str, code: StatusCode) -> Reply {
        let mut url = url.to_string();
        if url.starts_with('/') {
            // Clean up but keep a trailing slash and the query.
            let (p, query) = match url.find('?') {
                Some(i) => (url[..i].to_string(), url[i..].to_string()),
                None => (url.clone(), String::new()),
            };
            let mut cleaned = path_clean(&p);
            if p.ends_with('/') && !cleaned.ends_with('/') {
                cleaned.push('/');
            }
            url = cleaned + &query;
        }
        let loc = hex_escape_non_ascii(&url);
        let mut r = Reply::new(code);
        r.set_header("Location", &loc);
        if method == Method::GET || method == Method::HEAD {
            r.set_header("Content-Type", "text/html; charset=utf-8");
        }
        if method == Method::GET {
            let text = code.canonical_reason().unwrap_or("");
            r.body = ReplyBody::Full(Bytes::from(format!(
                "<a href=\"{}\">{text}</a>.\n\n",
                html_escape(&url)
            )));
        }
        r
    }
}

/// Go's `bufferBeforeChunkingSize`: a body the handler wrote whole that
/// fits gets a Content-Length; a longer one is sent chunked.
const BUFFER_BEFORE_CHUNKING: usize = 2048;

/// Go's `bodyAllowedForStatus`.
fn body_allowed(status: StatusCode) -> bool {
    !(status.is_informational()
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED)
}

/// Turns a reply into the response Go's server would send for it: an
/// automatic Content-Length for a short body the handler wrote whole, a
/// sniffed Content-Type where the handler set none, and no body for HEAD.
/// `guard` is dropped once the body has been written.
pub(crate) async fn finish(
    method: &Method,
    mut reply: Reply,
    guard: Option<DropGuard>,
) -> http::Response<Body> {
    let head = method == Method::HEAD;
    let allowed = body_allowed(reply.status);
    let h = &mut reply.headers;
    let ce = h
        .get(header::CONTENT_ENCODING)
        .is_some_and(|v| !v.is_empty());
    let sniffs = allowed && !h.contains_key(header::CONTENT_TYPE) && !ce;
    let sniff = |h: &mut HeaderMap, p: &[u8]| {
        if sniffs
            && !p.is_empty()
            && let Ok(v) = HeaderValue::from_str(detect_content_type(p))
        {
            h.insert(header::CONTENT_TYPE, v);
        }
    };
    let body: Body = match reply.body {
        ReplyBody::Full(b) => {
            sniff(h, &b);
            if b.len() <= BUFFER_BEFORE_CHUNKING || h.contains_key(header::CONTENT_LENGTH) {
                // hyper adds the Content-Length Go would: the length
                // (HEAD too, though it sends no body then), 0 for an empty
                // body but not for HEAD, none for 204.
                Full::new(b).map_err(|e| match e {}).boxed_unsync()
            } else if head {
                // Go sends neither a length nor chunked for this.
                BodyExt::boxed_unsync(StreamBody::new(stream::empty::<io::Result<Frame<Bytes>>>()))
            } else {
                BodyExt::boxed_unsync(StreamBody::new(stream::once(
                    async move { Ok(Frame::data(b)) },
                )))
            }
        }
        // A Go handler answering HEAD returns before it copies a body.
        ReplyBody::Stream(_) if head => Full::new(Bytes::new())
            .map_err(|e| match e {})
            .boxed_unsync(),
        ReplyBody::Stream(mut rest) => {
            // Go holds what the handler writes in a buffer before the
            // headers go out: a body that ends within it gets a
            // Content-Length, and a Content-Type is sniffed from it.
            let has_len = h.contains_key(header::CONTENT_LENGTH);
            let want = if !has_len {
                BUFFER_BEFORE_CHUNKING + 1
            } else if sniffs {
                SNIFF_LEN
            } else {
                0
            };
            let mut buf = BytesMut::new();
            let mut ended = false;
            let mut failed = None;
            while buf.len() < want {
                match rest.next().await {
                    None => {
                        ended = true;
                        break;
                    }
                    Some(Ok(b)) => buf.extend_from_slice(&b),
                    Some(Err(e)) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            let buf = buf.freeze();
            sniff(h, &buf[..buf.len().min(SNIFF_LEN)]);
            if ended && !has_len && buf.len() <= BUFFER_BEFORE_CHUNKING {
                Full::new(buf).map_err(|e| match e {}).boxed_unsync()
            } else {
                let s = stream::once(async move { Ok(buf) })
                    .chain(stream::iter(failed.map(Err)))
                    .chain(rest)
                    .filter(|r| {
                        let keep = !matches!(r, Ok(b) if b.is_empty());
                        async move { keep }
                    })
                    .map(|r| r.map(Frame::data));
                BodyExt::boxed_unsync(StreamBody::new(s))
            }
        }
    };
    if !allowed {
        h.remove(header::CONTENT_LENGTH);
        h.remove(header::TRANSFER_ENCODING);
        if reply.status == StatusCode::NOT_MODIFIED {
            h.remove(header::CONTENT_TYPE);
        }
    }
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

/// A body that holds what must last until it has been written.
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

/// Answers `req` with `h` as Go's server would: the request is checked as
/// Go parses it, and the reply finished as Go writes it. The request's
/// cancellation token ends when the response has been written or dropped.
pub async fn serve_request<B>(h: &dyn Handler, req: http::Request<B>) -> http::Response<Body>
where
    B: HttpBody<Data = Bytes> + Send + Sync + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let req = Request::new(req);
    let method = req.method.clone();
    if let Some(bad) = bad_request(&req) {
        return finish(&method, bad, None).await;
    }
    let guard = req.cancel.clone().drop_guard();
    let reply = h.serve_http(req).await;
    finish(&method, reply, Some(guard)).await
}

/// The answer Go's server gives a request it cannot parse, before any
/// handler sees it: a path with a bad escape, or `*` as target.
fn bad_request(req: &Request) -> Option<Reply> {
    if req.uri.path() == "*" {
        let mut r = Reply::new(StatusCode::BAD_REQUEST);
        r.set_header("Connection", "close");
        return Some(r);
    }
    if unescape(req.uri.path(), Mode::Path).is_err() {
        let mut r = Reply::with_body(StatusCode::BAD_REQUEST, "400 Bad Request");
        r.set_header("Content-Type", "text/plain; charset=utf-8");
        r.set_header("Connection", "close");
        return Some(r);
    }
    None
}

// ---- ServeMux --------------------------------------------------------------

/// One segment of a pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Seg {
    Lit(String),
    Wild(String),
    Multi(String),
}

/// A node of Go's routing tree: children by literal segment ("" is the
/// single wildcard), and at most one multi wildcard child.
#[derive(Default, Debug)]
struct Node {
    pattern: Option<usize>,
    children: BTreeMap<String, Node>,
    multi: Option<Box<Node>>,
}

#[derive(Debug)]
struct Pattern {
    segments: Vec<Seg>,
}

impl Pattern {
    fn last_is_multi(&self) -> bool {
        matches!(self.segments.last(), Some(Seg::Multi(_)))
    }

    fn wild_names(&self) -> impl Iterator<Item = &str> {
        self.segments.iter().filter_map(|s| match s {
            Seg::Wild(n) => Some(n.as_str()),
            Seg::Multi(n) if !n.is_empty() => Some(n.as_str()),
            _ => None,
        })
    }
}

/// Go's `http.ServeMux` for patterns of the form `"METHOD /lit/{w}/{m...}"`.
/// Each pattern routes to the value given when it was added.
pub(crate) struct Mux<R> {
    methods: BTreeMap<String, Node>,
    patterns: Vec<(Pattern, R)>,
}

/// What a [`Mux`] does with a request.
pub(crate) enum Routed<'a, R> {
    /// A pattern matched: its route and wildcard values.
    Route(&'a R, Vec<(String, String)>),
    /// The mux answers itself: a redirect, 405 or 404.
    Reply(Reply),
}

impl<R> Mux<R> {
    pub(crate) fn new() -> Mux<R> {
        Mux {
            methods: BTreeMap::new(),
            patterns: Vec::new(),
        }
    }

    /// Adds `pattern` ("GET /a/{b}/{c...}"), routing to `route`.
    pub(crate) fn handle(&mut self, pattern: &str, route: R) {
        let (method, path) = pattern.split_once(' ').expect("pattern has a method");
        let mut segments = Vec::new();
        let mut rest = path.strip_prefix('/').expect("pattern path starts with /");
        loop {
            let (seg, more) = match rest.find('/') {
                Some(i) => (&rest[..i], Some(&rest[i + 1..])),
                None => (rest, None),
            };
            if let Some(w) = seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                match w.strip_suffix("...") {
                    Some(n) => segments.push(Seg::Multi(n.to_string())),
                    None => segments.push(Seg::Wild(w.to_string())),
                }
            } else if more.is_none() && seg.is_empty() {
                // A trailing slash: an anonymous multi wildcard.
                segments.push(Seg::Multi(String::new()));
            } else {
                segments.push(Seg::Lit(seg.to_string()));
            }
            match more {
                Some(m) => rest = m,
                None => break,
            }
        }
        let idx = self.patterns.len();
        let mut n = self.methods.entry(method.to_string()).or_default();
        for s in &segments {
            n = match s {
                Seg::Multi(_) => n.multi.get_or_insert_with(Box::default),
                Seg::Wild(_) => n.children.entry(String::new()).or_default(),
                Seg::Lit(l) => n.children.entry(l.clone()).or_default(),
            };
        }
        n.pattern = Some(idx);
        self.patterns.push((Pattern { segments }, route));
    }

    /// Go's `ServeMux.findHandler` for `req`.
    pub(crate) fn route(&self, req: &Request) -> Routed<'_, R> {
        let raw = req.uri.path();
        let escaped = escaped_path(raw);
        let raw_query = req.uri.query().unwrap_or("");
        let method = req.method.as_str();
        let path = if req.method == Method::CONNECT {
            escaped.clone()
        } else {
            clean_path(&escaped)
        };
        let code = StatusCode::TEMPORARY_REDIRECT;
        let (n, matches, redirect) = self.match_or_redirect(method, &path);
        if redirect {
            let u_path = unescape(raw, Mode::Path).unwrap_or_default();
            let url = url_string(&(clean_path(&u_path) + "/"), raw_query);
            return Routed::Reply(Reply::redirect(&req.method, &url, code));
        }
        if req.method != Method::CONNECT && path != escaped {
            let url = url_string(&path, raw_query);
            return Routed::Reply(Reply::redirect(&req.method, &url, code));
        }
        let Some(idx) = n else {
            let allowed = self.matching_methods(&path);
            if !allowed.is_empty() {
                let mut r = Reply::error("Method Not Allowed", StatusCode::METHOD_NOT_ALLOWED);
                r.set_header("Allow", &allowed.join(", "));
                return Routed::Reply(r);
            }
            return Routed::Reply(Reply::not_found());
        };
        let (p, route) = &self.patterns[idx];
        let values = p
            .wild_names()
            .map(str::to_string)
            .zip(matches)
            .collect::<Vec<_>>();
        Routed::Route(route, values)
    }

    /// Answers `req` through the route it matches, or as the mux does.
    pub(crate) async fn dispatch<'a, F, Fut>(&'a self, mut req: Request, f: F) -> Reply
    where
        F: FnOnce(&'a R, Request) -> Fut,
        Fut: std::future::Future<Output = Reply>,
    {
        match self.route(&req) {
            Routed::Reply(r) => r,
            Routed::Route(route, values) => {
                req.path_values = values;
                f(route, req).await
            }
        }
    }

    fn match_or_redirect(&self, method: &str, path: &str) -> (Option<usize>, Vec<String>, bool) {
        let (n, m) = self.matches(method, path);
        if !self.exact(n, path) && !path.ends_with('/') && !path.is_empty() {
            let p2 = format!("{path}/");
            let (n2, _) = self.matches(method, &p2);
            if self.exact(n2, &p2) {
                return (n2, Vec::new(), true);
            }
        }
        (n, m, false)
    }

    fn matches(&self, method: &str, path: &str) -> (Option<usize>, Vec<String>) {
        if let Some(r) = self
            .methods
            .get(method)
            .and_then(|n| match_path(n, path, Vec::new()))
        {
            return r;
        }
        if method == "HEAD"
            && let Some(r) = self
                .methods
                .get("GET")
                .and_then(|n| match_path(n, path, Vec::new()))
        {
            return r;
        }
        (None, Vec::new())
    }

    /// Go's `exactMatch`.
    fn exact(&self, n: Option<usize>, path: &str) -> bool {
        let Some(i) = n else { return false };
        let p = &self.patterns[i].0;
        if !p.last_is_multi() {
            return true;
        }
        if !path.is_empty() && !path.ends_with('/') {
            return false;
        }
        p.segments.len() == path.matches('/').count()
    }

    /// Go's `matchingMethods`, sorted.
    fn matching_methods(&self, path: &str) -> Vec<String> {
        let mut set = std::collections::BTreeSet::new();
        for p in [path.to_string(), format!("{path}/")] {
            if p != path && path.ends_with('/') {
                continue;
            }
            for (m, n) in &self.methods {
                if match_path(n, &p, Vec::new()).is_some() {
                    set.insert(m.clone());
                }
            }
        }
        if set.contains("GET") {
            set.insert("HEAD".to_string());
        }
        set.into_iter().collect()
    }
}

/// Go's `routingNode.matchPath`.
fn match_path(n: &Node, path: &str, matches: Vec<String>) -> Option<(Option<usize>, Vec<String>)> {
    if path.is_empty() {
        return n.pattern.map(|p| (Some(p), matches));
    }
    let (seg, rest) = first_segment(path);
    if !seg.is_empty()
        && let Some(c) = n.children.get(&seg)
        && let Some(r) = match_path(c, rest, matches.clone())
    {
        return Some(r);
    }
    if seg != "/"
        && let Some(c) = n.children.get("")
    {
        let mut m = matches.clone();
        m.push(seg);
        if let Some(r) = match_path(c, rest, m) {
            return Some(r);
        }
    }
    if let Some(c) = &n.multi {
        let mut m = matches;
        // Go records no match for an anonymous multi wildcard; the names
        // are paired with values in order, so neither does this.
        m.push(path_unescape(&path[1..]));
        return c.pattern.map(|p| (Some(p), m));
    }
    None
}

/// Go's `firstSegment`: the first segment of `path`, unescaped, and the
/// rest.
fn first_segment(path: &str) -> (String, &str) {
    if path == "/" {
        return ("/".to_string(), "");
    }
    let p = &path[1..];
    let i = p.find('/').unwrap_or(p.len());
    (path_unescape(&p[..i]), &p[i..])
}

/// Go's `pathUnescape`: `s` unescaped, or as it is if it is not validly
/// escaped.
fn path_unescape(s: &str) -> String {
    unescape(s, Mode::PathSegment).unwrap_or_else(|_| s.to_string())
}

/// Go's `cleanPath`.
pub(crate) fn clean_path(p: &str) -> String {
    if p.is_empty() {
        return "/".to_string();
    }
    let p = if p.starts_with('/') {
        p.to_string()
    } else {
        format!("/{p}")
    };
    let mut np = path_clean(&p);
    if p.ends_with('/') && np != "/" {
        np.push('/');
    }
    np
}

/// Go's `path.Clean`.
pub(crate) fn path_clean(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let rooted = p.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|s| *s != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            s => out.push(s),
        }
    }
    let joined = out.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

// ---- net/url ---------------------------------------------------------------

/// Go's `url` encoding modes this needs.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Path,
    PathSegment,
    QueryComponent,
}

/// Go's `shouldEscape(c, encodePath)`.
fn should_escape_path(c: u8) -> bool {
    !(c.is_ascii_alphanumeric()
        || matches!(
            c,
            b'$' | b'&'
                | b'+'
                | b','
                | b'-'
                | b'.'
                | b'/'
                | b':'
                | b';'
                | b'='
                | b'@'
                | b'_'
                | b'~'
        ))
}

/// Go's `escape(s, encodePath)`.
pub(crate) fn escape_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if should_escape_path(c) {
            out.push_str(&format!("%{c:02X}"));
        } else {
            out.push(c as char);
        }
    }
    out
}

/// Go's `validEncoded(s, encodePath)`.
fn valid_encoded(s: &str) -> bool {
    s.bytes().all(|c| {
        matches!(
            c,
            b'!' | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
                | b'['
                | b']'
                | b'%'
        ) || !should_escape_path(c)
    })
}

/// Go's `URL.EscapedPath` for a request whose target path is `raw`.
fn escaped_path(raw: &str) -> String {
    if valid_encoded(raw) {
        return raw.to_string();
    }
    escape_path(&unescape(raw, Mode::Path).unwrap_or_default())
}

/// `url.URL{Path: path, RawQuery: q}.String()`.
fn url_string(path: &str, raw_query: &str) -> String {
    let mut s = escape_path(path);
    if !raw_query.is_empty() {
        s.push('?');
        s.push_str(raw_query);
    }
    s
}

/// Go's `unescape`.
pub(crate) fn unescape(s: &str, mode: Mode) -> Result<String, ()> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = |c: u8| (c as char).to_digit(16);
                match (
                    b.get(i + 1).and_then(|c| hex(*c)),
                    b.get(i + 2).and_then(|c| hex(*c)),
                ) {
                    (Some(h), Some(l)) => out.push((h << 4 | l) as u8),
                    _ => return Err(()),
                }
                i += 3;
            }
            b'+' if mode == Mode::QueryComponent => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    // Go strings hold any bytes; a Rust one must be UTF-8.
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// Go's `url.ParseQuery(raw).Get(key)`.
pub(crate) fn query_get(raw: &str, key: &str) -> String {
    if raw.matches('&').count() + 1 > 10000 {
        return String::new();
    }
    for part in raw.split('&') {
        if part.contains(';') || part.is_empty() {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let (Ok(k), Ok(v)) = (
            unescape(k, Mode::QueryComponent),
            unescape(v, Mode::QueryComponent),
        ) else {
            continue;
        };
        if k == key {
            return v;
        }
    }
    String::new()
}

/// Go's `hexEscapeNonASCII`.
fn hex_escape_non_ascii(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if c >= 0x80 {
            out.push_str(&format!("%{c:x}"));
        } else {
            out.push(c as char);
        }
    }
    out
}

/// Go's `htmlEscape`.
fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

// ---- time ------------------------------------------------------------------

/// Go's `time.ParseDuration`, as a signed count of nanoseconds.
pub(crate) fn parse_duration(orig: &str) -> Result<i64, ()> {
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
        // Consume [0-9]*.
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
        // Consume (\.[0-9]*)?.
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
        // Consume the unit.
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
            v += (f as f64 * (unit as f64 / scale)) as u64;
            if v > MAX {
                return Err(());
            }
        }
        d += v;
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

// ---- http.Server.Serve -----------------------------------------------------

/// Serves HTTP/1.1 on `ln` with `h` until `shutdown` is cancelled, as Go's
/// `http.Server.Serve`; then stops accepting, lets each connection finish
/// the request it is serving, and returns once all have closed (Go's
/// `Shutdown`). Dropping the future closes every connection at once (Go's
/// `Close`).
pub async fn serve_tcp(
    ln: TcpListener,
    h: Arc<dyn Handler>,
    shutdown: CancellationToken,
) -> io::Result<()> {
    serve(|| async { ln.accept().await.map(|(s, _)| s) }, h, shutdown).await
}

/// [`serve_tcp`] on a unix socket listener.
pub async fn serve_unix(
    ln: UnixListener,
    h: Arc<dyn Handler>,
    shutdown: CancellationToken,
) -> io::Result<()> {
    serve(|| async { ln.accept().await.map(|(s, _)| s) }, h, shutdown).await
}

async fn serve<S, A, F>(
    mut accept: A,
    h: Arc<dyn Handler>,
    shutdown: CancellationToken,
) -> io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    A: FnMut() -> F,
    F: std::future::Future<Output = io::Result<S>>,
{
    let mut conns = JoinSet::new();
    let mut delay = Duration::ZERO;
    loop {
        let stream = tokio::select! {
            _ = shutdown.cancelled() => break,
            Some(_) = conns.join_next(), if !conns.is_empty() => continue,
            r = accept() => r,
        };
        let stream = match stream {
            Ok(s) => {
                delay = Duration::ZERO;
                s
            }
            Err(e) if temporary(&e) => {
                // Go's Serve backs off on a temporary accept error.
                delay = if delay.is_zero() {
                    Duration::from_millis(5)
                } else {
                    (delay * 2).min(Duration::from_secs(1))
                };
                crate::logf!("http: Accept error: {e}; retrying in {delay:?}");
                tokio::time::sleep(delay).await;
                continue;
            }
            Err(e) => return Err(e),
        };
        let h = h.clone();
        let stop = shutdown.clone();
        conns.spawn(async move {
            let svc =
                hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let h = h.clone();
                    async move { Ok::<_, std::convert::Infallible>(serve_request(&*h, req).await) }
                });
            let conn = hyper::server::conn::http1::Builder::new()
                .title_case_headers(true)
                .serve_connection(TokioIo::new(stream), svc);
            tokio::pin!(conn);
            tokio::select! {
                _ = conn.as_mut() => {}
                _ = stop.cancelled() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.await;
                }
            }
        });
    }
    while conns.join_next().await.is_some() {}
    Ok(())
}

/// Whether an accept error is one Go's `Serve` retries.
fn temporary(e: &io::Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM | libc::ECONNABORTED)
    ) || e.kind() == io::ErrorKind::ConnectionAborted
}
