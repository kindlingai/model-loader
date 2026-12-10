//! The HTTP clients every source shares, and the content stream they return.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use reqwest::header::HeaderMap;
use reqwest::{Method, Url};
use tokio::io::{AsyncRead, ReadBuf};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use super::{Body, Error, ErrorKind};

/// How long a request waits for the response headers (Go's
/// `ResponseHeaderTimeout`). There is no overall timeout: a file download
/// can legitimately run for a long time.
const RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns the client builder a source uses (Go's `NewClient`). With `http2`
/// false it speaks only HTTP/1.1 to origins, so each range in flight has a
/// TCP connection of its own; with it true, HTTP/2 is negotiated and every
/// range to one host shares one connection, one congestion window. From a
/// root on a 1 Gbps WAN, 8 ranges took 143 MiB/s over 8 HTTP/1.1
/// connections and 93 MiB/s over one HTTP/2 connection
/// (kindlingai/model-loader#49).
pub fn client_builder(http2: bool) -> reqwest::ClientBuilder {
    // A root serving pull-through issues many range GETs to one host (or
    // its CDN). Keep enough connections alive for every pull worker, so
    // ranges reuse them instead of each opening a new connection and DNS
    // lookup (kindlingai/gr8#147). A root has at most -pull-workers ranges
    // in flight, so over HTTP/1.1 it holds at most that many connections
    // to a host.
    let b = reqwest::Client::builder()
        .pool_max_idle_per_host(32)
        .pool_idle_timeout(Duration::from_secs(90))
        // Go's Transport here has no Proxy function: origins are reached
        // directly, whatever the environment says.
        .no_proxy()
        .user_agent(concat!("model-loader/", env!("CARGO_PKG_VERSION")));
    if !http2 {
        return b.http1_only();
    }
    // Go's HTTP/2 transport windows: 4 MiB a stream, 1 GiB a connection.
    // hyper's smaller defaults cap throughput at high RTT (review S5).
    b.http2_initial_stream_window_size(H2_STREAM_WINDOW)
        .http2_initial_connection_window_size(H2_CONN_WINDOW)
}

/// Go's `transportDefaultStreamFlow`.
const H2_STREAM_WINDOW: u32 = 4 << 20;
/// Go's `transportDefaultConnFlow`.
const H2_CONN_WINDOW: u32 = 1 << 30;

/// Rewrites the URL a request goes to, after its headers are decided (the
/// Go tests' `rewriteHostTransport`).
pub(super) type Rewrite = Arc<dyn Fn(&Url) -> Url + Send + Sync>;

/// The clients a source sends requests with.
pub(super) struct Transport {
    /// Follows redirects, as Go's client does.
    follow: reqwest::Client,
    /// Returns a redirect as the response (Go's `http.ErrUseLastResponse`).
    no_redirect: reqwest::Client,
    /// Tests point every request at a local server with this.
    pub(super) rewrite: Option<Rewrite>,
}

/// Why a request got no response.
pub(super) enum SendError {
    Canceled,
    HeaderTimeout,
    Request(reqwest::Error),
}

impl SendError {
    /// The cause, as Go's `url.Error.Err` would read: without the URL,
    /// which for a signed CDN URL would let whoever reads the log fetch it.
    pub(super) fn cause(&self) -> String {
        match self {
            SendError::Canceled => "context canceled".to_string(),
            SendError::HeaderTimeout => "net/http: timeout awaiting response headers".to_string(),
            SendError::Request(e) => reqwest_cause(e),
        }
    }

    /// The error kind it maps to.
    pub(super) fn kind(&self) -> ErrorKind {
        match self {
            SendError::Canceled => ErrorKind::Canceled,
            _ => ErrorKind::Other,
        }
    }

    /// A source error: `prefix` then, as Go's `url.Error` writes it,
    /// `Get "url": cause`.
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

/// A reqwest error and its causes, without the URL.
fn reqwest_cause(e: &reqwest::Error) -> String {
    let mut s = String::new();
    let mut cur: Option<&dyn std::error::Error> = Some(e);
    let mut first = true;
    while let Some(err) = cur {
        let text = if first {
            // reqwest's own text names the URL; leave it out.
            let t = err.to_string();
            match t.find(" for url (") {
                Some(i) => t[..i].to_string(),
                None => t,
            }
        } else {
            err.to_string()
        };
        if !s.is_empty() {
            s.push_str(": ");
        }
        s.push_str(&text);
        first = false;
        cur = err.source();
    }
    s
}

impl Transport {
    pub(super) fn new(http2: bool) -> Result<Transport, reqwest::Error> {
        Ok(Transport {
            follow: client_builder(http2).build()?,
            no_redirect: client_builder(http2)
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            rewrite: None,
        })
    }

    /// Builds a transport from prepared clients (tests).
    #[cfg(test)]
    pub(super) fn from_clients(follow: reqwest::Client, no_redirect: reqwest::Client) -> Transport {
        Transport {
            follow,
            no_redirect,
            rewrite: None,
        }
    }

    /// Sends a request and waits for its response headers, at most
    /// [`RESPONSE_HEADER_TIMEOUT`], or until `cancel` is cancelled.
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
                Ok(Err(e)) => Err(SendError::Request(e)),
                Ok(Ok(resp)) => Ok(resp),
            },
        }
    }

    /// Reads a whole (small) response body, or fails when `cancel` is
    /// cancelled.
    pub(super) async fn read_all(
        cancel: &CancellationToken,
        resp: reqwest::Response,
    ) -> Result<Bytes, String> {
        tokio::select! {
            _ = cancel.cancelled() => Err("context canceled".to_string()),
            r = resp.bytes() => r.map_err(|e| reqwest_cause(&e)),
        }
    }
}

/// A response body as a [`Body`], failing reads once `cancel` is cancelled.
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
                    return Poll::Ready(Err(io::Error::other(reqwest_cause(&e))));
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
