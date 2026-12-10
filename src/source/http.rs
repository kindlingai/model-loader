//! Plain HTTP(S) file-tree source expecting a `manifest.json` at the base URL.

use std::sync::Arc;

use reqwest::header::{HeaderMap, HeaderValue, RANGE};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use super::transport::{Transport, body};
use super::{
    Body, BoxFuture, ERR_RANGE_IGNORED, Error, ErrorKind, File, Resolved, Source, decode_first,
    join_url_path, range_header,
};
use crate::catalog::Model;
use crate::catalog::gofmt::quote;
use crate::catalog::nullable;

pub(super) struct HttpSource {
    t: Arc<Transport>,
}

#[derive(Deserialize)]
struct HttpManifest {
    #[serde(default, deserialize_with = "nullable")]
    files: Vec<HttpManifestFile>,
}

#[derive(Deserialize, Default)]
struct HttpManifestFile {
    #[serde(default, deserialize_with = "nullable")]
    path: String,
    #[serde(default, deserialize_with = "nullable")]
    size: i64,
    #[serde(default, deserialize_with = "nullable")]
    sha256: String,
}

/// Parses an origin URL, returning a formatted source error on failure.
pub(super) fn parse_url(u: &str) -> Result<Url, Error> {
    Url::parse(u).map_err(|e| Error::other(format!("parse {}: {e}", quote(u))))
}

impl HttpSource {
    pub(super) fn new(t: Arc<Transport>) -> Self {
        HttpSource { t }
    }

    async fn resolve_impl(&self, cancel: &CancellationToken, m: &Model) -> Result<Resolved, Error> {
        let u = join_url_path(&m.source.url, "manifest.json");
        let url = parse_url(&u)?;
        let resp = self
            .t
            .send(cancel, Method::GET, &url, HeaderMap::new(), true)
            .await
            .map_err(|e| e.with_url(&format!("http source: GET {u}"), &Method::GET, &u))?;
        if resp.status() != StatusCode::OK {
            return Err(Error::other(format!(
                "http source: GET {u}: {}",
                resp.status()
            )));
        }
        let data = Transport::read_all(cancel, resp)
            .await
            .map_err(|e| Error::other(format!("http source: decode manifest from {u}: {e}")))?;
        let hm: HttpManifest = decode_first(&data)
            .map_err(|e| Error::other(format!("http source: decode manifest from {u}: {e}")))?;
        let files: Vec<File> = hm
            .files
            .into_iter()
            .map(|f| File {
                path: f.path,
                size: f.size,
                sha256: f.sha256,
            })
            .collect();
        if files.is_empty() {
            return Err(Error::other(format!("http source: {u} lists no files")));
        }
        Ok(Resolved {
            commit: String::new(),
            files,
        })
    }

    async fn open_impl(
        &self,
        cancel: &CancellationToken,
        m: &Model,
        path: &str,
        offset: i64,
        length: i64,
    ) -> Result<Body, Error> {
        if offset < 0 {
            return Err(Error::other(format!(
                "http source: invalid negative byte range offset {offset}"
            )));
        }
        let u = join_url_path(&m.source.url, path);
        let url = parse_url(&u)?;
        let ranged = offset > 0 || length > 0;
        let mut headers = HeaderMap::new();
        if ranged {
            let hdr = range_header(offset, length)?;
            headers.insert(
                RANGE,
                HeaderValue::from_str(&hdr).expect("a range header is ASCII"),
            );
        }
        let resp = self
            .t
            .send(cancel, Method::GET, &url, headers, true)
            .await
            .map_err(|e| e.with_url(&format!("http source: GET {u}"), &Method::GET, &u))?;
        match resp.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                if ranged && resp.status() == StatusCode::OK {
                    return Err(Error::new(
                        ErrorKind::RangeIgnored,
                        format!("http source: GET {u}: {ERR_RANGE_IGNORED}"),
                    ));
                }
                Ok(body(cancel, resp))
            }
            s => Err(Error::other(format!("http source: GET {u}: {s}"))),
        }
    }
}

impl Source for HttpSource {
    fn resolve<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        m: &'a Model,
    ) -> BoxFuture<'a, Result<Resolved, Error>> {
        Box::pin(self.resolve_impl(cancel, m))
    }

    fn open<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        m: &'a Model,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Body, Error>> {
        Box::pin(self.open_impl(cancel, m, path, offset, length))
    }
}
