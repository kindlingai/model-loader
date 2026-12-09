//! A model from the Hugging Face Hub (Go `huggingface.go`), through its
//! plain HTTP API: the tree API for the file list, and for content the CDN
//! URL each file's resolve URL redirects to (which supports Range).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue, LOCATION, RANGE};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;

use super::http::parse_url;
use super::transport::{SendError, Transport, body};
use super::{
    Body, BoxFuture, ERR_RANGE_IGNORED, Error, ErrorKind, File, Resolved, Source, decode_first,
    join_url_path, path_escape, range_header,
};
use crate::catalog::Model;
use crate::catalog::gofmt::quote;
use crate::catalog::nullable;

/// The Hub's host: the token only ever goes here, never to the CDN.
const HUB_HOST: &str = "huggingface.co";

pub(super) struct HuggingfaceSource {
    t: Arc<Transport>,
    /// If set, sent as a bearer token so gated and private repos can be
    /// fetched.
    token: String,
    /// Where each file's content is served, by its resolve URL. A file's
    /// lock is held while it is resolved, so all the segments of a file wait
    /// for one resolve. Entries are never pruned (about 1 KB per file ever
    /// fetched).
    files: Mutex<HashMap<String, Arc<tokio::sync::Mutex<String>>>>,
}

#[derive(Deserialize, Default)]
struct HfTreeEntry {
    #[serde(rename = "type", default, deserialize_with = "nullable")]
    kind: String,
    #[serde(default, deserialize_with = "nullable")]
    path: String,
    #[serde(default, deserialize_with = "nullable")]
    size: i64,
    #[serde(default)]
    lfs: Option<HfLfs>,
}

#[derive(Deserialize, Default)]
struct HfLfs {
    #[serde(default, deserialize_with = "nullable")]
    oid: String,
    #[serde(default, deserialize_with = "nullable")]
    size: i64,
}

#[derive(Deserialize, Default)]
struct HfRevisionInfo {
    #[serde(default, deserialize_with = "nullable")]
    sha: String,
}

impl HuggingfaceSource {
    pub(super) fn new(t: Arc<Transport>, token: &str) -> Self {
        HuggingfaceSource {
            t,
            token: token.to_string(),
            files: Mutex::new(HashMap::new()),
        }
    }

    /// The headers of a request to `url`: the token, only to the Hub.
    fn headers(&self, url: &Url) -> HeaderMap {
        let mut h = HeaderMap::new();
        if !self.token.is_empty()
            && url.host_str() == Some(HUB_HOST)
            && url.port().is_none()
            && let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", self.token))
        {
            h.insert(AUTHORIZATION, v);
        }
        h
    }

    /// Decodes the JSON answer to a GET of `u`.
    async fn get_json<T: DeserializeOwned>(
        &self,
        cancel: &CancellationToken,
        u: &str,
    ) -> Result<T, Error> {
        let url = parse_url(u)?;
        let resp = self
            .t
            .send(cancel, Method::GET, &url, self.headers(&url), true)
            .await
            .map_err(|e| e.with_url(&format!("huggingface source: GET {u}"), &Method::GET, u))?;
        if resp.status() != StatusCode::OK {
            return Err(Error::other(format!(
                "huggingface source: GET {u}: {}",
                resp.status()
            )));
        }
        let data = Transport::read_all(cancel, resp)
            .await
            .map_err(|e| Error::other(format!("huggingface source: decode {u}: {e}")))?;
        decode_first(&data)
            .map_err(|e| Error::other(format!("huggingface source: decode {u}: {e}")))
    }

    /// Resolves the revision (a branch, tag or commit) to its commit first,
    /// and lists the files of that commit, so a branch that moves meanwhile
    /// cannot mix two commits' files.
    async fn resolve_impl(&self, cancel: &CancellationToken, m: &Model) -> Result<Resolved, Error> {
        let repo = &m.source.repo;
        let info: HfRevisionInfo = self
            .get_json(
                cancel,
                &format!(
                    "https://{HUB_HOST}/api/models/{repo}/revision/{}",
                    path_escape(&m.revision)
                ),
            )
            .await?;
        if !is_commit(&info.sha) {
            return Err(Error::other(format!(
                "huggingface source: {repo}@{}: no commit id in the revision's info (got {})",
                m.revision,
                quote(&info.sha)
            )));
        }
        let entries: Vec<HfTreeEntry> = self
            .get_json::<Option<Vec<HfTreeEntry>>>(
                cancel,
                &format!(
                    "https://{HUB_HOST}/api/models/{repo}/tree/{}?recursive=true",
                    info.sha
                ),
            )
            .await?
            .unwrap_or_default();
        let mut files = Vec::new();
        for e in entries {
            if e.kind != "file" {
                continue;
            }
            let mut f = File {
                path: e.path,
                size: e.size,
                sha256: String::new(),
            };
            if let Some(lfs) = e.lfs {
                // An LFS pointer file carries the real content's size and
                // sha256. For a gated repo the caller has no access to, the
                // Hub masks the sha256 with asterisks; downloads would then
                // fail anyway.
                if !is_sha256(&lfs.oid) {
                    return Err(Error::other(format!(
                        "huggingface source: {repo}@{}: no sha256 for {} (gated repo: request access on huggingface.co and set HF_TOKEN to a token that has it)",
                        m.revision, f.path
                    )));
                }
                f.size = lfs.size;
                f.sha256 = lfs.oid;
            }
            files.push(f);
        }
        if files.is_empty() {
            return Err(Error::other(format!(
                "huggingface source: {repo}@{} has no files (check the revision exists and the repo is public or HF_TOKEN can read it)",
                m.revision
            )));
        }
        Ok(Resolved {
            commit: info.sha,
            files,
        })
    }

    /// Where the file at resolve URL `hub` is served, asking the Hub only
    /// when that is not known yet or is `stale`, a URL the caller found
    /// expired. The Hub rate-limits resolve URLs far below the request rate
    /// of a small-segment fetch, so each file is resolved once and its
    /// segments go to the CDN (#43).
    async fn content_url(
        &self,
        cancel: &CancellationToken,
        hub: &str,
        stale: &str,
    ) -> Result<String, Error> {
        let file = {
            let mut files = self.files.lock().unwrap_or_else(|p| p.into_inner());
            files.entry(hub.to_string()).or_default().clone()
        };
        let mut url = file.lock().await;
        if !url.is_empty() && *url != stale {
            return Ok(url.clone());
        }
        let hub_url = parse_url(hub)?;
        let resp = self
            .t
            .send(
                cancel,
                Method::HEAD,
                &hub_url,
                self.headers(&hub_url),
                false,
            )
            .await
            .map_err(|e| {
                e.with_url(
                    &format!("huggingface source: HEAD {hub}"),
                    &Method::HEAD,
                    hub,
                )
            })?;
        let status = resp.status();
        if status == StatusCode::OK {
            // The Hub serves the file itself.
            *url = hub.to_string();
        } else if status.is_redirection() {
            let loc = resp
                .headers()
                .get(LOCATION)
                .ok_or_else(|| "http: no Location header in response".to_string())
                .and_then(|v| v.to_str().map_err(|e| e.to_string()))
                .and_then(|v| {
                    hub_url
                        .join(v)
                        .map_err(|e| format!("parse {}: {e}", quote(v)))
                })
                .map_err(|e| {
                    Error::other(format!("huggingface source: HEAD {hub}: {status}: {e}"))
                })?;
            *url = loc.to_string();
        } else {
            return Err(Error::other(format!(
                "huggingface source: HEAD {hub}: {status}"
            )));
        }
        Ok(url.clone())
    }

    /// GETs (a range of) `u`. An error does not name `u`.
    async fn get(
        &self,
        cancel: &CancellationToken,
        u: &str,
        range: Option<&HeaderValue>,
    ) -> Result<reqwest::Response, (ErrorKind, String)> {
        let url =
            Url::parse(u).map_err(|e| (ErrorKind::Other, format!("parse {}: {e}", quote(u))))?;
        let mut headers = self.headers(&url);
        if let Some(r) = range {
            headers.insert(RANGE, r.clone());
        }
        self.t
            .send(cancel, Method::GET, &url, headers, true)
            .await
            .map_err(|e: SendError| (e.kind(), e.cause()))
    }

    /// Reads a range of the file at `path`. Errors name its resolve URL, not
    /// the signed CDN URL, which would let whoever reads the log fetch it.
    async fn open_impl(
        &self,
        cancel: &CancellationToken,
        m: &Model,
        path: &str,
        offset: i64,
        length: i64,
    ) -> Result<Body, Error> {
        let hub = join_url_path(
            &format!(
                "https://{HUB_HOST}/{}/resolve/{}",
                m.source.repo, m.revision
            ),
            path,
        );
        let ranged = offset > 0 || length > 0;
        let range = ranged.then(|| {
            HeaderValue::from_str(&range_header(offset, length)).expect("a range header is ASCII")
        });
        let u = self.content_url(cancel, &hub, "").await?;
        let mut resp = self.get(cancel, &u, range.as_ref()).await;
        if matches!(&resp, Ok(r) if r.status() == StatusCode::FORBIDDEN) {
            // The signed CDN URL has expired: resolve the file again.
            drop(resp);
            let u = self.content_url(cancel, &hub, &u).await?;
            resp = self.get(cancel, &u, range.as_ref()).await;
        }
        let resp = resp.map_err(|(kind, cause)| {
            Error::new(kind, format!("huggingface source: GET {hub}: {cause}"))
        })?;
        match resp.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                if ranged && resp.status() == StatusCode::OK {
                    return Err(Error::new(
                        ErrorKind::RangeIgnored,
                        format!("huggingface source: GET {hub}: {ERR_RANGE_IGNORED}"),
                    ));
                }
                Ok(body(cancel, resp))
            }
            s => Err(Error::other(format!("huggingface source: GET {hub}: {s}"))),
        }
    }
}

impl Source for HuggingfaceSource {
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

fn is_sha256(s: &str) -> bool {
    is_hex(s, 64)
}

/// Reports whether `s` is a git commit id, as the Hub gives them.
fn is_commit(s: &str) -> bool {
    is_hex(s, 40)
}

fn is_hex(s: &str, n: usize) -> bool {
    s.len() == n && s.bytes().all(|c| c.is_ascii_hexdigit())
}
