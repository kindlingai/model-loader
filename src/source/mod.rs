//! Port of the Go package `internal/source`.
//!
//! Resolves a catalog model into a concrete file list and fetches file
//! content from its origin. Each [`SourceType`](crate::catalog::SourceType)
//! has one implementation here; the transfer engine only ever talks to the
//! [`Source`] trait, never to a specific origin's API directly.

mod http;
mod huggingface;
mod transport;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use tokio::io::AsyncRead;
use tokio_util::sync::CancellationToken;

use crate::catalog::gofmt::quote;
use crate::catalog::{Model, SourceType};

pub use transport::client_builder;

use self::http::HttpSource;
use self::huggingface::HuggingfaceSource;
use self::transport::Transport;

/// Go's `ErrRangeIgnored` text: the origin answered a request for part of a
/// file with the whole file.
pub const ERR_RANGE_IGNORED: &str = "origin ignored the Range header";

/// One file as an origin describes it, before any bytes are fetched.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct File {
    /// The file's path in the model, slash-separated.
    pub path: String,
    /// The file's size in bytes.
    pub size: i64,
    /// The origin's own sha256 of the content, in hex, when it gives one
    /// (a Hugging Face LFS file's oid); empty otherwise. The transfer engine
    /// computes its own either way and cross-checks this one.
    pub sha256: String,
}

/// A model's file list as learned from its origin.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Resolved {
    /// The commit the requested revision resolved to, when the origin has
    /// commits; `files` are of it.
    pub commit: String,
    /// The files.
    pub files: Vec<File>,
}

/// A stream of file content (Go's `io.ReadCloser`); dropping it closes it.
pub type Body = Pin<Box<dyn AsyncRead + Send>>;

/// A boxed future, so [`Source`] can be a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Fetches model data from one kind of origin (HTTP, Hugging Face, ...). A
/// node only ever uses a Source when it is in root mode and needs to fetch
/// something no LAN peer has yet.
pub trait Source: Send + Sync {
    /// The file list for a model/revision.
    fn resolve<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        m: &'a Model,
    ) -> BoxFuture<'a, Result<Resolved, Error>>;

    /// A reader for bytes `[offset, offset+length)` of one file; `length <= 0`
    /// means to EOF. Cancelling `cancel` also fails reads of the body.
    fn open<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        m: &'a Model,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Body, Error>>;
}

/// What kind of failure an [`Error`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Go's `ErrRangeIgnored`.
    RangeIgnored,
    /// The cancellation token was cancelled (Go's `context.Canceled`).
    Canceled,
    /// Anything else.
    Other,
}

/// An error from a source. Its text follows the Go implementation's.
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

    /// What kind of failure this is.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// Go's `errors.Is(err, ErrRangeIgnored)`.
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

/// Dispatches to the right [`Source`] for a model's source type (Go's
/// `source.New` and `Registry`).
pub struct Registry {
    http: Arc<HttpSource>,
    hf: Arc<HuggingfaceSource>,
}

impl Registry {
    /// Builds the sources, with clients from [`client_builder`]`(http2)`.
    /// `hf_token`, if not empty, authenticates Hugging Face requests (gated
    /// or private repos).
    pub fn new(http2: bool, hf_token: &str) -> Result<Registry, Error> {
        let t = Transport::new(http2)
            .map_err(|e| Error::other(format!("source: build HTTP client: {e}")))?;
        Ok(Registry::with_transport(Arc::new(t), hf_token))
    }

    fn with_transport(t: Arc<Transport>, hf_token: &str) -> Registry {
        Registry {
            http: Arc::new(HttpSource::new(t.clone())),
            hf: Arc::new(HuggingfaceSource::new(t, hf_token)),
        }
    }

    /// A registry that sends every request to `target`'s scheme, host and
    /// port, whatever its URL (for other modules' tests: Go's tests pass a
    /// client whose transport does this).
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
        Registry::with_transport(Arc::new(t), "")
    }

    /// The source for `m`'s source type (Go's `Registry.For`).
    pub fn for_model(&self, m: &Model) -> Result<Arc<dyn Source>, Error> {
        match &m.source.kind {
            SourceType::Http => Ok(self.http.clone()),
            SourceType::HuggingFace => Ok(self.hf.clone()),
            SourceType::Other(t) => Err(Error::other(format!(
                "source: unknown source type {}",
                quote(t)
            ))),
        }
    }
}

/// A Range header value; `length <= 0` means to EOF.
fn range_header(offset: i64, length: i64) -> String {
    if length <= 0 {
        return format!("bytes={offset}-");
    }
    format!("bytes={}-{}", offset, offset + length - 1)
}

/// The bytes Go's `url.PathEscape` escapes: all but letters, digits and
/// `-._~$&+:=@`.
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

/// Go's `url.PathEscape`.
fn path_escape(s: &str) -> String {
    utf8_percent_encode(s, PATH_SEGMENT).to_string()
}

/// Appends a slash-separated relative path to a base URL, escaping each
/// segment so paths with spaces or other reserved characters survive.
fn join_url_path(base: &str, rel_path: &str) -> String {
    let segments: Vec<String> = rel_path.split('/').map(path_escape).collect();
    format!("{}/{}", base.trim_end_matches('/'), segments.join("/"))
}

/// Decodes the first JSON value of `data`, as Go's `json.Decoder.Decode`
/// does (anything after it is not read).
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
mod source_test;
