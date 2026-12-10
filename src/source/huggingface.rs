//! Hugging Face Hub origin source using the HTTP tree API and per-file cached
//! CDN redirect URLs.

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

/// Maximum redirect hops followed by [`HuggingfaceSource::passthrough`].
const MAX_PASSTHROUGH_REDIRECTS: usize = 5;

pub(super) struct HuggingfaceSource {
    t: Arc<Transport>,
    /// Normalized Hub base URL without trailing slash (default `https://huggingface.co`).
    hub_base: String,
    /// Required URL scheme to attach `HF_TOKEN` (`"https"` by default).
    hub_scheme: String,
    /// Required host to attach `HF_TOKEN` (lowercased).
    hub_host: String,
    /// Required effective port to attach `HF_TOKEN`.
    hub_port: Option<u16>,
    /// Bearer token for gated/private repos; only sent to the matching Hub endpoint.
    token: String,
    /// Cached CDN URL per Hub resolve URL, protected by an async mutex so
    /// concurrent segment fetches share a single HEAD resolve.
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
    #[cfg(test)]
    pub(super) fn new(t: Arc<Transport>, token: &str) -> Self {
        Self::with_endpoint(t, token, crate::env::DEFAULT_HF_ENDPOINT)
            .expect("default HF endpoint is valid")
    }

    pub(super) fn with_endpoint(
        t: Arc<Transport>,
        token: &str,
        endpoint: &str,
    ) -> Result<Self, Error> {
        let base = endpoint.trim().trim_end_matches('/');
        let parsed = Url::parse(base).map_err(|e| {
            Error::other(format!(
                "huggingface source: invalid HF_ENDPOINT {}: {e}",
                quote(endpoint)
            ))
        })?;
        let scheme = parsed.scheme().to_ascii_lowercase();
        let Some(host) = parsed.host_str().filter(|h| !h.is_empty()) else {
            return Err(Error::other(format!(
                "huggingface source: invalid HF_ENDPOINT {}: missing host",
                quote(endpoint)
            )));
        };
        if scheme != "https" && scheme != "http" {
            return Err(Error::other(format!(
                "huggingface source: invalid HF_ENDPOINT {}: scheme must be http or https",
                quote(endpoint)
            )));
        }
        Ok(HuggingfaceSource {
            t,
            hub_base: base.to_string(),
            hub_scheme: scheme,
            hub_host: host.to_ascii_lowercase(),
            hub_port: parsed.port_or_known_default(),
            token: token.to_string(),
            files: Mutex::new(HashMap::new()),
        })
    }

    /// Whether `url` matches the configured Hub endpoint's scheme, host, and port
    /// (rejecting scheme downgrades and cross-host or cross-port redirects).
    fn is_hub_url(&self, url: &Url) -> bool {
        url.scheme() == self.hub_scheme
            && url
                .host_str()
                .is_some_and(|host| host.eq_ignore_ascii_case(&self.hub_host))
            && url.port_or_known_default() == self.hub_port
    }

    /// Builds request headers for `url`, attaching `Authorization: Bearer` only
    /// when `url` matches the configured Hub endpoint's scheme, host, and port
    /// (never on an HTTPS-to-HTTP scheme downgrade or cross-host CDN redirect).
    fn headers(&self, url: &Url) -> HeaderMap {
        let mut h = HeaderMap::new();
        if !self.token.is_empty()
            && self.is_hub_url(url)
            && let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", self.token))
        {
            h.insert(AUTHORIZATION, v);
        }
        h
    }

    // shortcut: not paced by -origin-rate, wrap the body in the origin Rate if uncataloged traffic grows.
    /// Asks the Hub for (a range of) a file of a repo the catalog does not
    /// name, with the asker's token, and returns its answer. Nothing is stored.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn passthrough(
        &self,
        cancel: &CancellationToken,
        method: &Method,
        repo: &str,
        rev: &str,
        path: &str,
        auth: Option<HeaderValue>,
        range: Option<HeaderValue>,
    ) -> Result<reqwest::Response, Error> {
        let hub = join_url_path(
            &format!("{}/{repo}/resolve/{}", self.hub_base, path_escape(rev)),
            path,
        );
        let mut url = parse_url(&hub)?;
        for hops in 0..=MAX_PASSTHROUGH_REDIRECTS {
            let mut headers = HeaderMap::new();
            if let Some(r) = &range {
                headers.insert(RANGE, r.clone());
            }
            if let Some(a) = &auth
                && self.is_hub_url(&url)
            {
                headers.insert(AUTHORIZATION, a.clone());
            }
            let resp = self
                .t
                .send(cancel, method.clone(), &url, headers, false)
                .await
                .map_err(|e| {
                    Error::new(
                        e.kind(),
                        format!("huggingface source: {method} {hub}: {}", e.cause()),
                    )
                })?;
            let status = resp.status();
            if !status.is_redirection() {
                return Ok(resp);
            }
            if hops == MAX_PASSTHROUGH_REDIRECTS {
                break;
            }
            url = resp
                .headers()
                .get(LOCATION)
                .ok_or_else(|| "http: no Location header in response".to_string())
                .and_then(|v| v.to_str().map_err(|e| e.to_string()))
                .and_then(|v| url.join(v).map_err(|e| format!("parse {}: {e}", quote(v))))
                .map_err(|e| {
                    Error::other(format!("huggingface source: {method} {hub}: {status}: {e}"))
                })?;
        }
        Err(Error::other(format!(
            "huggingface source: {method} {hub}: too many redirects"
        )))
    }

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

    /// Resolves `m.revision` to its commit SHA first, then lists that commit's
    /// file tree so moving branches cannot mix files across commits.
    async fn resolve_impl(&self, cancel: &CancellationToken, m: &Model) -> Result<Resolved, Error> {
        let repo = &m.source.repo;
        let info: HfRevisionInfo = self
            .get_json(
                cancel,
                &format!(
                    "{}/api/models/{repo}/revision/{}",
                    self.hub_base,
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
                    "{}/api/models/{repo}/tree/{}?recursive=true",
                    self.hub_base, info.sha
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

    /// Resolves and caches the CDN download URL for `hub`, refreshing only when
    /// uncached or matching `stale` (after an expired signed URL returns 403).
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
        let mut url = tokio::select! {
            guard = file.lock() => guard,
            () = cancel.cancelled() => {
                return Err(Error::new(
                    ErrorKind::Canceled,
                    format!(
                        "huggingface source: HEAD {hub}: Head {}: context canceled",
                        quote(hub)
                    ),
                ));
            }
        };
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

    /// Sends a GET (optionally ranged) to `u`, omitting `u` from error messages
    /// so signed CDN URLs are never logged.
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
                "huggingface source: invalid negative byte range offset {offset}"
            )));
        }
        let hub = join_url_path(
            &format!(
                "{}/{}/resolve/{}",
                self.hub_base,
                m.source.repo,
                path_escape(&m.revision)
            ),
            path,
        );
        let ranged = offset > 0 || length > 0;
        let range = if ranged {
            let hdr = range_header(offset, length)?;
            Some(HeaderValue::from_str(&hdr).expect("a range header is ASCII"))
        } else {
            None
        };
        let u = self.content_url(cancel, &hub, "").await?;
        let mut resp = self.get(cancel, &u, range.as_ref()).await;
        if matches!(&resp, Ok(r) if r.status() == StatusCode::FORBIDDEN) {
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

fn is_commit(s: &str) -> bool {
    is_hex(s, 40)
}

fn is_hex(s: &str, n: usize) -> bool {
    s.len() == n && s.bytes().all(|c| c.is_ascii_hexdigit())
}
