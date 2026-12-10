//! Shared HTTP clients and cancellable response streams for origin sources.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use reqwest::header::HeaderMap;
use reqwest::redirect::Policy;
use reqwest::{Method, Url};
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use super::{Body, Error, ErrorKind};

/// Maximum wait for response headers; full downloads have no overall deadline.
const RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum size for small metadata responses (`manifest.json`, HF tree API).
const MAX_METADATA_BYTES: usize = 64 << 20;

/// Maximum read duration for small metadata response bodies.
const METADATA_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum redirect hops followed by origin HTTP clients.
const MAX_REDIRECTS: usize = 10;

/// HTTP/2 initial stream flow-control window (4 MiB).
const H2_STREAM_WINDOW: u32 = 4 << 20;
/// HTTP/2 initial connection flow-control window (1 GiB).
const H2_CONN_WINDOW: u32 = 1 << 30;

/// Builds a redirect policy that caps hops at [`MAX_REDIRECTS`] and refuses
/// HTTPS-to-HTTP scheme downgrades.
fn safe_redirect_policy() -> Policy {
    Policy::custom(|attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            return attempt.error("too many redirects");
        }
        if attempt.previous().iter().any(|u| u.scheme() == "https")
            && attempt.url().scheme() == "http"
        {
            return attempt.error("refusing HTTPS to HTTP redirect downgrade");
        }
        attempt.follow()
    })
}

/// Returns a `reqwest::ClientBuilder` configured for origin fetches.
///
/// With `http2` false, HTTP/1.1 is forced so concurrent ranges use separate TCP
/// connections; with `http2` true, HTTP/2 is negotiated with large flow windows.
pub fn client_builder(http2: bool) -> reqwest::ClientBuilder {
    let b = reqwest::Client::builder()
        .pool_max_idle_per_host(32)
        .pool_idle_timeout(Duration::from_secs(90))
        .no_proxy()
        .redirect(safe_redirect_policy())
        .user_agent(concat!("model-loader/", env!("CARGO_PKG_VERSION")));
    if !http2 {
        return b.http1_only();
    }
    b.http2_initial_stream_window_size(H2_STREAM_WINDOW)
        .http2_initial_connection_window_size(H2_CONN_WINDOW)
}

/// Optional URL rewriter used by unit tests to aim requests at a local server.
pub(super) type Rewrite = Arc<dyn Fn(&Url) -> Url + Send + Sync>;

/// HTTP clients shared by origin source implementations.
pub(super) struct Transport {
    /// Follows redirects (with HTTPS downgrade protection).
    follow: reqwest::Client,
    /// Returns redirects directly to the caller.
    no_redirect: reqwest::Client,
    /// Test hook rewriting request URLs after headers are computed.
    pub(super) rewrite: Option<Rewrite>,
}

/// Failure modes from [`Transport::send`].
pub(super) enum SendError {
    Canceled,
    HeaderTimeout,
    Request(reqwest::Error),
}

impl SendError {
    /// Formats the error cause without exposing URLs (such as signed CDN URLs).
    pub(super) fn cause(&self) -> String {
        match self {
            SendError::Canceled => "context canceled".to_string(),
            SendError::HeaderTimeout => "net/http: timeout awaiting response headers".to_string(),
            SendError::Request(e) => reqwest_cause(e),
        }
    }

    pub(super) fn kind(&self) -> ErrorKind {
        match self {
            SendError::Canceled => ErrorKind::Canceled,
            _ => ErrorKind::Other,
        }
    }

    /// Formats a source error mentioning the sanitized `url` (never a signed CDN URL).
    pub(super) fn with_url(&self, prefix: &str, method: &Method, url: &str) -> Error {
        let m = method.as_str();
        let verb = format!("{}{}", &m[..1], m[1..].to_lowercase());
        Error::new(
            self.kind(),
            format!(
                "{prefix}: {verb} {}: {}",
                crate::catalog::gofmt::quote(url),
                self.cause()
            ),
        )
    }
}

/// Formats a `reqwest::Error` and its source chain. Callers strip URLs via
/// [`reqwest::Error::without_url`] before storing or passing the error here.
fn reqwest_cause(e: &reqwest::Error) -> String {
    let mut s = String::new();
    let mut cur: Option<&dyn std::error::Error> = Some(e);
    while let Some(err) = cur {
        if !s.is_empty() {
            s.push_str(": ");
        }
        s.push_str(&err.to_string());
        cur = err.source();
    }
    s
}

impl Transport {
    pub(super) fn new(http2: bool) -> Result<Transport, reqwest::Error> {
        Ok(Transport {
            follow: client_builder(http2).build()?,
            no_redirect: client_builder(http2).redirect(Policy::none()).build()?,
            rewrite: None,
        })
    }

    #[cfg(test)]
    pub(super) fn from_clients(follow: reqwest::Client, no_redirect: reqwest::Client) -> Transport {
        Transport {
            follow,
            no_redirect,
            rewrite: None,
        }
    }

    /// Sends an HTTP request, bounded by [`RESPONSE_HEADER_TIMEOUT`] and `cancel`.
    pub(super) async fn send(
        &self,
        cancel: &CancellationToken,
        method: Method,
        url: &Url,
        headers: HeaderMap,
        follow_redirects: bool,
    ) -> Result<reqwest::Response, SendError> {
        let client = if follow_redirects {
            &self.follow
        } else {
            &self.no_redirect
        };
        let url = match &self.rewrite {
            Some(f) => f(url),
            None => url.clone(),
        };
        let fut = client.request(method, url).headers(headers).send();
        tokio::select! {
            _ = cancel.cancelled() => Err(SendError::Canceled),
            r = tokio::time::timeout(RESPONSE_HEADER_TIMEOUT, fut) => match r {
                Err(_) => Err(SendError::HeaderTimeout),
                Ok(Err(e)) => Err(SendError::Request(e.without_url())),
                Ok(Ok(resp)) => Ok(resp),
            },
        }
    }

    /// Reads a small metadata response body bounded by [`MAX_METADATA_BYTES`],
    /// [`METADATA_READ_TIMEOUT`], and `cancel`.
    pub(super) async fn read_all(
        cancel: &CancellationToken,
        resp: reqwest::Response,
    ) -> Result<Bytes, String> {
        Self::read_all_bounded(cancel, resp, MAX_METADATA_BYTES, METADATA_READ_TIMEOUT).await
    }

    /// Reads a response body up to `max_bytes` within `timeout`, aborting on `cancel`.
    pub(super) async fn read_all_bounded(
        cancel: &CancellationToken,
        mut resp: reqwest::Response,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Bytes, String> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut out = Vec::new();
        loop {
            let next = tokio::select! {
                _ = cancel.cancelled() => return Err("context canceled".to_string()),
                r = tokio::time::timeout_at(deadline, resp.chunk()) => r,
            };
            match next {
                Err(_) => return Err("context deadline exceeded".to_string()),
                Ok(Err(e)) => return Err(reqwest_cause(&e.without_url())),
                Ok(Ok(None)) => return Ok(Bytes::from(out)),
                Ok(Ok(Some(chunk))) => {
                    if out.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(format!("response body exceeds {max_bytes} bytes"));
                    }
                    out.extend_from_slice(&chunk);
                }
            }
        }
    }
}

/// Wraps a `reqwest::Response` stream as a [`Body`] that aborts reads when `cancel` fires.
pub(super) fn body(cancel: &CancellationToken, resp: reqwest::Response) -> Body {
    Box::pin(StreamBody {
        stream: Box::pin(resp.bytes_stream()),
        buf: Bytes::new(),
        cancelled: Box::pin(cancel.clone().cancelled_owned()),
        done: false,
    })
}

type ByteStream = Pin<Box<dyn Stream<Item = reqwest::Result<Bytes>> + Send>>;

struct StreamBody {
    stream: ByteStream,
    buf: Bytes,
    cancelled: Pin<Box<WaitForCancellationFutureOwned>>,
    done: bool,
}

impl AsyncRead for StreamBody {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            if self.cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::other("context canceled")));
            }
            if !self.buf.is_empty() {
                let n = self.buf.len().min(out.remaining());
                let chunk = self.buf.split_to(n);
                out.put_slice(&chunk);
                return Poll::Ready(Ok(()));
            }
            if self.done || out.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            match self.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(b))) => self.buf = b,
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Err(io::Error::other(reqwest_cause(&e.without_url()))));
                }
                Poll::Ready(None) => {
                    self.done = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}
