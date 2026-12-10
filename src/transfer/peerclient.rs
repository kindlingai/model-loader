//! The client for another model-loader node's LAN-facing HTTP API.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes};
use futures_util::Stream;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::header::{HeaderMap, RANGE};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use super::fetch::{Claims, Fetched};
use super::usertimeout::set_user_timeout;
use super::{Ctx, Error, ErrorKind};
use crate::server::{
    BITS_PARAM, HEADER_NO_PULL, HEADER_PRIORITY, HEADER_RANGE_XXH64, HEADER_RELAYED,
    HEADER_SEGMENT_SHA256, HEADER_SEGMENT_TRUST, SegmentsResponse, StatusResponse,
};
use crate::store::{Manifest, RangeCheck, format_checks};

/// RFC 3986 path-segment escaping: everything except unreserved characters
/// and `$&+:=@` is percent-encoded.
const PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~')
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b':')
    .remove(b'=')
    .remove(b'@');

/// Percent-encodes a single URI path segment.
pub(crate) fn path_escape(s: &str) -> String {
    utf8_percent_encode(s, PATH_SEGMENT).to_string()
}

/// Percent-escapes each slash-separated segment of a manifest path, so
/// paths with spaces or other reserved characters round-trip.
pub fn escape_path(p: &str) -> String {
    p.split('/').map(path_escape).collect::<Vec<_>>().join("/")
}

/// Bounds a peer's /segments (and /status) answer. A peer holding one
/// rank's expert halves of a release in 64 KiB segments answers in about
/// 2 MB of bitmaps, or, without bitmaps, about a million runs (14 MB); a
/// revision with ten thousand files of a hundred runs each fits too.
pub(crate) const MAX_SEGMENTS_BODY: usize = 256 << 20;

/// Bounds a peer's /manifest answer.
pub(crate) const MAX_MANIFEST_BODY: usize = 64 << 20;

/// Talks to another model-loader node's LAN-facing HTTP API. Cheap to
/// clone: clones share connections.
#[derive(Clone, Debug)]
pub struct PeerClient {
    client: reqwest::Client,
}

/// The headers of a blob request a relay passes on to the node that holds
/// the range.
const RELAY_REQUEST_HEADERS: [&str; 3] = ["Range", HEADER_RANGE_XXH64, HEADER_PRIORITY];

impl PeerClient {
    /// A PeerClient sending with `client`; `None` uses one whose
    /// connections find a peer that went away (see [`peer_client`]).
    pub fn new(client: Option<reqwest::Client>) -> PeerClient {
        PeerClient {
            client: client.unwrap_or_else(peer_client),
        }
    }

    /// Fetches a peer's /status.
    pub async fn status(&self, ctx: &Ctx, addr: &str) -> Result<StatusResponse, Error> {
        let req = self.client.get(format!("http://{addr}/status"));
        let resp = send(ctx, req)
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: status")))?;
        if resp.status() != StatusCode::OK {
            return Err(Error::other(format!(
                "peer {addr}: status: {}",
                status_text(resp.status())
            )));
        }
        decode(ctx, resp, Some(MAX_SEGMENTS_BODY))
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: decode status")))
    }

    /// Fetches a peer's manifest for model/revision. Returns
    /// [`ErrorKind::RangeUnavailable`] if the peer doesn't have it (404).
    pub async fn manifest(
        &self,
        ctx: &Ctx,
        addr: &str,
        model: &str,
        revision: &str,
    ) -> Result<Manifest, Error> {
        let req = mark_relayed(
            ctx,
            self.client.get(format!(
                "http://{addr}/manifest/{}/{}",
                path_escape(model),
                path_escape(revision)
            )),
        );
        let resp = send(ctx, req)
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: manifest")))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Err(Error::range_unavailable());
        }
        if resp.status() != StatusCode::OK {
            return Err(Error::other(format!(
                "peer {addr}: manifest: {}",
                status_text(resp.status())
            )));
        }
        decode(ctx, resp, Some(MAX_MANIFEST_BODY))
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: decode manifest")))
    }

    /// Fetches which segments of model/revision a peer holds. Returns
    /// [`ErrorKind::NoSegments`] if the peer is too old to answer (404).
    pub async fn segments(
        &self,
        ctx: &Ctx,
        addr: &str,
        model: &str,
        revision: &str,
    ) -> Result<SegmentsResponse, Error> {
        let u = format!(
            "http://{addr}/segments/{}/{}?{BITS_PARAM}=1",
            path_escape(model),
            path_escape(revision)
        );
        let req = mark_relayed(ctx, self.client.get(u));
        let resp = send(ctx, req)
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: segments")))?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Err(Error::no_segments());
        }
        if resp.status() != StatusCode::OK {
            return Err(Error::other(format!(
                "peer {addr}: segments: {}",
                status_text(resp.status())
            )));
        }
        decode(ctx, resp, Some(MAX_SEGMENTS_BODY))
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: decode segments")))
    }

    /// A reader for byte range `[offset, offset+length)` of `path` within
    /// model/revision on the peer at `addr`; `length <= 0` means to EOF.
    /// Returns [`ErrorKind::RangeUnavailable`] if the peer reports 404 or
    /// 416 -- not yet having this file, or not yet having this range of it.
    ///
    /// `checks`, if any, go to the peer in the X-Range-XXH64 header. When
    /// the peer sends X-Segment-SHA256 (it does for a file with no segment
    /// hashes in the manifest) the claims returned carry it and the peer's
    /// X-Segment-Trust.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_blob(
        &self,
        ctx: &Ctx,
        addr: &str,
        model: &str,
        revision: &str,
        path: &str,
        offset: i64,
        length: i64,
        checks: &[RangeCheck],
    ) -> Result<Fetched, Error> {
        let url = format!(
            "http://{addr}/blob/{}/{}/{}",
            path_escape(model),
            path_escape(revision),
            escape_path(path)
        );
        let mut req = self.client.get(url);
        if offset > 0 || length > 0 {
            if length > 0 {
                req = req.header(RANGE, format!("bytes={offset}-{}", offset + length - 1));
            } else {
                req = req.header(RANGE, format!("bytes={offset}-"));
            }
        }
        if !checks.is_empty() {
            req = req.header(HEADER_RANGE_XXH64, format_checks(checks));
        }
        if ctx.no_pull() {
            req = req.header(HEADER_NO_PULL, "1");
        }
        if ctx.priority() != 0 {
            req = req.header(HEADER_PRIORITY, ctx.priority().to_string());
        }
        let resp = send(ctx, req)
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: blob {path}")))?;
        match resp.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                let mut claims = Claims::default();
                let sum = header(resp.headers(), HEADER_SEGMENT_SHA256);
                if !sum.is_empty() {
                    // One sha256 and trust per segment, in order, for a
                    // request of whole segments.
                    claims.sums = split_list(&sum);
                    claims.trusts = split_list(&header(resp.headers(), HEADER_SEGMENT_TRUST));
                }
                Ok(Fetched {
                    body: response_body(&ctx.cancel, resp),
                    claims,
                })
            }
            StatusCode::NOT_FOUND | StatusCode::RANGE_NOT_SATISFIABLE => {
                Err(Error::range_unavailable())
            }
            StatusCode::UNPROCESSABLE_ENTITY => {
                let msg = read_message(ctx, resp).await;
                Err(Error::new(
                    ErrorKind::CheckFailed,
                    format!("peer {addr}: blob {path}: {}", msg.trim()),
                ))
            }
            code => {
                // Say why: a root that fetched the range from its origin
                // says what went wrong there (a checksum mismatch, an
                // origin error).
                let msg = read_message(ctx, resp).await;
                let m = msg.trim();
                if m.is_empty() {
                    Err(Error::other(format!(
                        "peer {addr}: blob {path}: {}",
                        status_text(code)
                    )))
                } else {
                    Err(Error::other(format!(
                        "peer {addr}: blob {path}: {}: {m}",
                        status_text(code)
                    )))
                }
            }
        }
    }

    /// Asks the node at `addr` for the blob in a blob request this node is
    /// relaying (`method` and `headers` are the incoming request's), with
    /// the same method, range, checks and priority, for only what that node
    /// holds (`X-No-Pull` and `X-Relayed`). Returns the answer as it is
    /// for 200 or 206; any other answer is returned as
    /// [`ErrorKind::RangeUnavailable`] (404, 416) or an error.
    #[allow(clippy::too_many_arguments)]
    pub async fn relay_blob(
        &self,
        ctx: &Ctx,
        addr: &str,
        model: &str,
        revision: &str,
        path: &str,
        method: &Method,
        headers: &HeaderMap,
    ) -> Result<reqwest::Response, Error> {
        let method = if method == Method::HEAD {
            Method::HEAD
        } else {
            Method::GET
        };
        let u = format!(
            "http://{addr}/blob/{}/{}/{}",
            path_escape(model),
            path_escape(revision),
            escape_path(path)
        );
        let mut req = self.client.request(method, u);
        for h in RELAY_REQUEST_HEADERS {
            let v = header(headers, h);
            if !v.is_empty() {
                req = req.header(h, v);
            }
        }
        req = req.header(HEADER_NO_PULL, "1").header(HEADER_RELAYED, "1");
        let resp = send(ctx, req)
            .await
            .map_err(|e| e.wrap(format!("peer {addr}: blob {path}")))?;
        match resp.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => Ok(resp),
            StatusCode::NOT_FOUND | StatusCode::RANGE_NOT_SATISFIABLE => {
                Err(Error::range_unavailable())
            }
            StatusCode::UNPROCESSABLE_ENTITY => {
                let msg = read_message(ctx, resp).await;
                Err(Error::new(
                    ErrorKind::CheckFailed,
                    format!("peer {addr}: blob {path}: {}", msg.trim()),
                ))
            }
            code => {
                let msg = read_message(ctx, resp).await;
                Err(Error::other(format!(
                    "peer {addr}: blob {path}: {}: {}",
                    status_text(code),
                    msg.trim()
                )))
            }
        }
    }
}

/// The client a PeerClient uses by default: connections that fail once
/// their peer is gone. A peer pod deleted mid-copy drops packets to its
/// address with no reset: without this, a read waiting on it lasts until
/// keepalive gives up, minutes, and a request sent on a pooled connection
/// to it until the kernel stops retransmitting, a quarter of an hour. A
/// peer that is there but slow to answer (a root pulling the range from
/// its origin first) still acks, so it is waited for.
pub(crate) fn peer_client() -> reqwest::Client {
    let b = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(15))
        .tcp_keepalive_interval(Duration::from_secs(5))
        .tcp_keepalive_retries(3)
        .pool_idle_timeout(Duration::from_secs(90))
        .user_agent(concat!("model-loader/", env!("CARGO_PKG_VERSION")));
    set_user_timeout(b)
        .build()
        .expect("a plain HTTP client with no TLS configuration builds")
}

/// Sets `X-Relayed` on a request if `ctx` asks for it.
fn mark_relayed(ctx: &Ctx, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    if ctx.relayed() {
        req.header(HEADER_RELAYED, "1")
    } else {
        req
    }
}

/// Formats an HTTP status code and reason phrase (e.g. `"404 Not Found"`).
fn status_text(code: StatusCode) -> String {
    match code.canonical_reason() {
        Some(r) => format!("{} {r}", code.as_str()),
        None => code.as_str().to_string(),
    }
}

/// Returns the first value of header `name`, or `""` if absent.
fn header(h: &HeaderMap, name: &str) -> String {
    h.get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

/// Splits a comma-separated header value.
pub(crate) fn split_list(v: &str) -> Vec<String> {
    v.split(',').map(|p| p.trim().to_string()).collect()
}

/// Sends `req`, until `ctx` ends.
async fn send(ctx: &Ctx, req: reqwest::RequestBuilder) -> Result<reqwest::Response, Error> {
    tokio::select! {
        r = req.send() => r.map_err(|e| Error::other(reqwest_text(&e))),
        e = ctx.done() => Err(e),
    }
}

/// Joins a reqwest error with its source chain.
fn reqwest_text(e: &reqwest::Error) -> String {
    let mut s = e.to_string();
    let mut src = std::error::Error::source(e);
    while let Some(c) = src {
        s.push_str(": ");
        s.push_str(&c.to_string());
        src = c.source();
    }
    s
}

/// Reads at most `limit` bytes of the body (all of it with `None`), until
/// `ctx` ends.
async fn read_body(
    ctx: &Ctx,
    mut resp: reqwest::Response,
    limit: Option<usize>,
) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    loop {
        let chunk = tokio::select! {
            c = resp.chunk() => c.map_err(|e| Error::other(reqwest_text(&e)))?,
            e = ctx.done() => return Err(e),
        };
        let Some(chunk) = chunk else {
            return Ok(out);
        };
        match limit {
            Some(l) if out.len() + chunk.len() >= l => {
                out.extend_from_slice(&chunk[..l - out.len()]);
                return Ok(out);
            }
            _ => out.extend_from_slice(&chunk),
        }
    }
}

/// Decodes the first JSON value from at most `limit` bytes of the body.
async fn decode<T: DeserializeOwned>(
    ctx: &Ctx,
    resp: reqwest::Response,
    limit: Option<usize>,
) -> Result<T, Error> {
    let body = read_body(ctx, resp, limit).await?;
    let mut it = serde_json::Deserializer::from_slice(&body).into_iter::<T>();
    match it.next() {
        Some(Ok(v)) => Ok(v),
        Some(Err(e)) => Err(Error::other(e.to_string())),
        None => Err(Error::other("EOF")),
    }
}

/// Reads at most 512 bytes of an error response body as text, stopping if `ctx` ends.
async fn read_message(ctx: &Ctx, mut resp: reqwest::Response) -> String {
    let mut out = Vec::new();
    while out.len() < 512 {
        let next = tokio::select! {
            c = resp.chunk() => c,
            _ = ctx.done() => break,
        };
        match next {
            Ok(Some(c)) => out.extend_from_slice(&c[..c.len().min(512 - out.len())]),
            _ => break,
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

type ByteStream = Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>;

/// A response's body as a reader that fails once `cancel` ends.
fn response_body(cancel: &CancellationToken, resp: reqwest::Response) -> crate::source::Body {
    Box::pin(ResponseBody {
        stream: Box::pin(resp.bytes_stream()),
        cur: Bytes::new(),
        token: cancel.clone(),
        cancelled: Box::pin(cancel.clone().cancelled_owned()),
    })
}

struct ResponseBody {
    stream: ByteStream,
    cur: Bytes,
    token: CancellationToken,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
}

impl AsyncRead for ResponseBody {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        if me.token.is_cancelled() || me.cancelled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::other("context canceled")));
        }
        loop {
            if !me.cur.is_empty() {
                let k = buf.remaining().min(me.cur.len());
                buf.put_slice(&me.cur[..k]);
                me.cur.advance(k);
                return Poll::Ready(Ok(()));
            }
            match me.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(b))) => me.cur = b,
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Err(io::Error::other(reqwest_text(&e))));
                }
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}
