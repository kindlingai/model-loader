//! Origin source abstraction and registry.
//!
//! Resolves a catalog model into a file list and fetches byte ranges from its
//! origin. Each [`SourceType`](crate::catalog::SourceType) has one
//! implementation behind [`Source`].

mod http;
mod huggingface;
mod transport;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::Method;
use reqwest::header::HeaderValue;
use tokio::io::AsyncRead;
use tokio_util::sync::CancellationToken;

use crate::catalog::gofmt::quote;
use crate::catalog::{Model, SourceType};

pub use transport::client_builder;

use self::http::HttpSource;
use self::huggingface::HuggingfaceSource;
use self::transport::Transport;

/// Returned when an origin ignores a `Range` header and answers with `200 OK`.
pub const ERR_RANGE_IGNORED: &str = "origin ignored the Range header";

/// File metadata reported by an origin prior to download.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct File {
    /// Slash-separated path within the model.
    pub path: String,
    /// Size in bytes.
    pub size: i64,
    /// Optional origin-reported SHA-256 hex digest (e.g. Hugging Face LFS oid).
    pub sha256: String,
}

/// Resolved file list for a model revision from its origin.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Resolved {
    /// Resolved git commit hash, or empty when the origin has no commits.
    pub commit: String,
    /// Files belonging to the revision.
    pub files: Vec<File>,
}

/// Async stream of file bytes; dropping closes the underlying response.
pub type Body = Pin<Box<dyn AsyncRead + Send>>;

/// Boxed `Send` future returned by [`Source`] methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Fetches model metadata and file byte ranges from an origin.
pub trait Source: Send + Sync {
    /// Resolves the file list for a model revision.
    fn resolve<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        m: &'a Model,
    ) -> BoxFuture<'a, Result<Resolved, Error>>;

    /// Opens a stream for bytes `[offset, offset+length)` of `path`;
    /// `length <= 0` reads through EOF. Cancelling `cancel` aborts reads.
    fn open<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        m: &'a Model,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Body, Error>>;
}

/// Classification of a source [`Error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Origin returned `200 OK` to a ranged request.
    RangeIgnored,
    /// Operation stopped because its cancellation token fired.
    Canceled,
    /// Any other failure.
    Other,
}

/// An error returned by a [`Source`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    msg: String,
}

impl Error {
    pub(crate) fn new(kind: ErrorKind, msg: String) -> Self {
        Error { kind, msg }
    }

    pub(crate) fn other(msg: String) -> Self {
        Error::new(ErrorKind::Other, msg)
    }

    /// Returns the error category.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Whether this error indicates the origin ignored a `Range` header.
    pub fn is_range_ignored(&self) -> bool {
        self.kind == ErrorKind::RangeIgnored
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for Error {}

/// Dispatches catalog models to their configured [`Source`] implementation.
pub struct Registry {
    http: Arc<HttpSource>,
    hf: Arc<HuggingfaceSource>,
}

impl Registry {
    /// Builds HTTP and Hugging Face sources using [`client_builder`]`(http2)`.
    /// Non-empty `hf_token` authenticates requests to the configured Hugging
    /// Face endpoint (`HF_ENDPOINT`, defaulting to `https://huggingface.co`).
    pub fn new(http2: bool, hf_token: &str) -> Result<Registry, Error> {
        let t = Transport::new(http2)
            .map_err(|e| Error::other(format!("source: build HTTP client: {e}")))?;
        let endpoint = crate::env::hf_endpoint();
        Self::with_transport_and_endpoint(Arc::new(t), hf_token, &endpoint)
    }

    fn with_transport_and_endpoint(
        t: Arc<Transport>,
        hf_token: &str,
        hf_endpoint: &str,
    ) -> Result<Registry, Error> {
        let hf = HuggingfaceSource::with_endpoint(t.clone(), hf_token, hf_endpoint)?;
        Ok(Registry {
            http: Arc::new(HttpSource::new(t)),
            hf: Arc::new(hf),
        })
    }

    /// Test helper that redirects every outbound request to `target`'s scheme,
    /// host, and port.
    #[cfg(test)]
    pub(crate) fn routed_to(target: &str) -> Registry {
        let target = reqwest::Url::parse(target).expect("target URL");
        let mut t = Transport::from_clients(
            client_builder(false).build().expect("client"),
            client_builder(false)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("client"),
        );
        t.rewrite = Some(Arc::new(move |u: &reqwest::Url| {
            let mut u = u.clone();
            let _ = u.set_scheme(target.scheme());
            let _ = u.set_host(target.host_str());
            let _ = u.set_port(target.port());
            u
        }));
        Registry::with_transport_and_endpoint(Arc::new(t), "", crate::env::DEFAULT_HF_ENDPOINT)
            .expect("registry")
    }

    /// Returns the HTTP or Hub [`Source`] matching `m.source`'s locators.
    pub fn for_model(&self, m: &Model) -> Result<Arc<dyn Source>, Error> {
        match m.source.origin_kind() {
            Some(SourceType::Http) => Ok(self.http.clone()),
            Some(SourceType::HuggingFace) => Ok(self.hf.clone()),
            _ => match &m.source.kind {
                SourceType::Http => Ok(self.http.clone()),
                SourceType::HuggingFace => Ok(self.hf.clone()),
                SourceType::Other(t) if !t.is_empty() => Err(Error::other(format!(
                    "source: unknown source type {}",
                    quote(t)
                ))),
                _ => Err(Error::other(format!(
                    "source: model {} has no HTTP or Hub origin",
                    quote(&m.name)
                ))),
            },
        }
    }

    /// Asks Hugging Face Hub for (a range of) a file of a repo the catalog does
    /// not name, with the asker's token, and returns its answer. Nothing is
    /// stored.
    #[allow(clippy::too_many_arguments)]
    pub async fn hf_passthrough(
        &self,
        cancel: &CancellationToken,
        method: &Method,
        repo: &str,
        rev: &str,
        path: &str,
        auth: Option<HeaderValue>,
        range: Option<HeaderValue>,
    ) -> Result<reqwest::Response, Error> {
        self.hf
            .passthrough(cancel, method, repo, rev, path, auth, range)
            .await
    }
}

/// Formats an HTTP `Range` header value; `length <= 0` reads to EOF.
fn range_header(offset: i64, length: i64) -> Result<String, Error> {
    if offset < 0 {
        return Err(Error::other(format!(
            "source: invalid negative byte range offset {offset}"
        )));
    }
    if length <= 0 {
        return Ok(format!("bytes={offset}-"));
    }
    let end = offset
        .checked_add(length)
        .and_then(|v| v.checked_sub(1))
        .ok_or_else(|| {
            Error::other(format!(
                "source: byte range offset {offset} length {length} overflows i64"
            ))
        })?;
    Ok(format!("bytes={offset}-{end}"))
}

/// Percent-encoding set for URL path segments (leaves unreserved and sub-delims
/// matching RFC 3986 path segment characters unescaped).
const PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b':')
    .remove(b'=')
    .remove(b'@');

/// Percent-encodes a single URL path segment.
fn path_escape(s: &str) -> String {
    utf8_percent_encode(s, PATH_SEGMENT).to_string()
}

/// Appends a slash-separated relative path to `base`, escaping each segment.
fn join_url_path(base: &str, rel_path: &str) -> String {
    let segments: Vec<String> = rel_path.split('/').map(path_escape).collect();
    format!("{}/{}", base.trim_end_matches('/'), segments.join("/"))
}

/// Decodes the first JSON value from `data`, ignoring any trailing content.
fn decode_first<T: serde::de::DeserializeOwned>(data: &[u8]) -> Result<T, String> {
    match serde_json::Deserializer::from_slice(data)
        .into_iter::<T>()
        .next()
    {
        None => Err("EOF".to_string()),
        Some(r) => r.map_err(|e| e.to_string()),
    }
}

#[cfg(test)]
mod passthrough_test;
#[cfg(test)]
mod source_test;
