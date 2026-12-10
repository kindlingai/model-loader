//! Hugging Face-compatible `GET`/`HEAD /hf/{owner}/{repo}/resolve/{rev}/{path...}` handler.

use ::http::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, ETAG, HeaderName, RETRY_AFTER,
};
use ::http::{HeaderMap, Method, StatusCode};

use super::http::{OnDrop, Reply, Request};
use super::{CatalogModel, Server, valid_model, valid_rel_path, valid_revision};

/// Response headers forwarded from the Hub on an uncataloged passthrough.
const PASSTHROUGH_HEADERS: &[HeaderName] = &[
    CONTENT_LENGTH,
    CONTENT_RANGE,
    ACCEPT_RANGES,
    CONTENT_TYPE,
    ETAG,
    RETRY_AFTER,
];

impl Server {
    /// Serves a file from a Hugging Face-compatible resolve URL, preferring a
    /// matching catalog entry (by revision or resolved commit) through the
    /// store and falling back to an unstored Hub passthrough on a root.
    pub(crate) async fn handle_hf_resolve(&self, r: &Request) -> Reply {
        let mut done = None;
        let reply = self.hf_resolve(r, &mut done).await;
        // Release the in-use guard only once the response finishes streaming.
        reply.keep(done)
    }

    async fn hf_resolve(&self, r: &Request, done: &mut Option<OnDrop>) -> Reply {
        let (owner, repo, rev, path) = (
            r.path_value("owner"),
            r.path_value("repo"),
            r.path_value("rev"),
            r.path_value("path"),
        );
        if !valid_model(owner)
            || !valid_model(repo)
            || !valid_revision(rev)
            || !valid_rel_path(path)
        {
            return Reply::not_found();
        }
        let full = format!("{owner}/{repo}");

        let candidates: Vec<CatalogModel> = self
            .status
            .as_cataloger()
            .map(|c| {
                c.catalog_models()
                    .into_iter()
                    .filter(|m| {
                        m.source.kind == "huggingface" && m.source.repo.eq_ignore_ascii_case(&full)
                    })
                    .collect()
            })
            .unwrap_or_default();

        let manifest = if let Some(c) = candidates.iter().find(|c| c.revision == rev) {
            match self.manifest_or_pull(&r.cancel, &c.name, &c.revision).await {
                Ok(Some(m)) => Some(m),
                Ok(None) => return Reply::not_found(),
                Err(e) => return Reply::error(&e.to_string(), StatusCode::BAD_GATEWAY),
            }
        } else {
            let mut picked = None;
            for c in &candidates {
                if let Ok(Some(m)) = self.manifest_or_pull(&r.cancel, &c.name, &c.revision).await
                    && !m.commit.is_empty()
                    && m.commit == rev
                {
                    picked = Some(m);
                    break;
                }
            }
            picked
        };

        if let Some(m) = manifest {
            return self.blob_of(r, m, path, done).await;
        }

        let Some(p) = &self.puller else {
            return Reply::not_found();
        };
        let resp = match p.passthrough(&r.cancel, &full, rev, path, r).await {
            Ok(resp) => resp,
            Err(e) if e.is_not_pullable() => return Reply::not_found(),
            Err(e) => {
                return Reply::error(&format!("hf passthrough: {e}"), StatusCode::BAD_GATEWAY);
            }
        };
        let mut headers = HeaderMap::new();
        for h in PASSTHROUGH_HEADERS {
            if let Some(v) = resp.headers.get(h)
                && !v.is_empty()
            {
                headers.insert(h.clone(), v.clone());
            }
        }
        if r.method == Method::HEAD {
            let mut rep = Reply::new(resp.status);
            rep.headers = headers;
            return rep;
        }
        let mut rep = Reply::stream(resp.status, resp.body);
        rep.headers = headers;
        rep
    }
}
