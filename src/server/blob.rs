//! `GET /blob/{model}/{revision}/{path}` handler.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use ::http::{Method, StatusCode};
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream;

use super::http::{OnDrop, Reply, Request};
use super::{
    HEADER_NO_PULL, HEADER_PRIORITY, HEADER_RANGE_XXH64, HEADER_SEGMENT_SHA256,
    HEADER_SEGMENT_TRUST, MAX_CLAIM_SEGMENTS, Server, blocking, valid_model, valid_rel_path,
    valid_revision, with_priority,
};
use crate::store::{FileManifest, Manifest, RevisionState, Store, parse_checks};

/// How much of a file a blob response reads at once.
const READ_SIZE: usize = 1 << 20;

impl Server {
    /// Serves a file, honoring Range requests and refusing to serve any
    /// byte range that hasn't been verified against the manifest yet: the
    /// destination file is pre-truncated to its final size as soon as a
    /// download starts (see `Store::ensure_file`), so an unverified region
    /// may contain zeros or stale data rather than real content. 416 means
    /// "ask someone else," not "this file doesn't exist here."
    pub(crate) async fn handle_blob(&self, r: &Request) -> Reply {
        let mut done = None;
        let reply = self.blob(r, &mut done).await;
        // Release the in-use guard only once the response finishes streaming.
        reply.keep(done)
    }

    async fn blob(&self, r: &Request, done: &mut Option<OnDrop>) -> Reply {
        let (model, revision, rel_path) = (
            r.path_value("model"),
            r.path_value("revision"),
            r.path_value("path"),
        );
        if !valid_model(model) || !valid_revision(revision) || !valid_rel_path(rel_path) {
            return Reply::error("invalid blob path", StatusCode::BAD_REQUEST);
        }
        let manifest = match self.load_manifest(model, revision).await {
            Ok(m) => m,
            Err(_) => return self.relay_or_not_found(r, model, revision, rel_path).await,
        };
        self.blob_of(r, manifest, rel_path, done).await
    }

    /// Serves `rel_path` from `manifest`, honoring Range requests, pull-through,
    /// and relay rules.
    pub(super) async fn blob_of(
        &self,
        r: &Request,
        manifest: Manifest,
        rel_path: &str,
        done: &mut Option<OnDrop>,
    ) -> Reply {
        let (model, revision) = (manifest.model.as_str(), manifest.revision.as_str());
        let Some(fm) = manifest.find(rel_path).cloned() else {
            return self.relay_or_not_found(r, model, revision, rel_path).await;
        };

        if !self.store.state_saved(model, revision) {
            // This node found held bytes bad and could not record it:
            // serve nothing from the revision until it can.
            return Reply::error("state could not be saved", StatusCode::SERVICE_UNAVAILABLE);
        }
        let Ok((start, end, has_range)) = parse_range(&r.header("Range"), fm.size) else {
            return range_not_satisfiable(fm.size);
        };
        let checks = match parse_checks(&r.header(HEADER_RANGE_XXH64)) {
            Ok(c) => c,
            Err(e) => return Reply::error(&e, StatusCode::BAD_REQUEST),
        };
        // Mark the range in use before reading the state, so eviction
        // either sees the use and keeps the segments, or dropped them from
        // the state first and this answers 416.
        if let Some(u) = self.status.as_use_tracker()
            && fm.size > 0
        {
            *done = Some(OnDrop::new(u.begin_use(
                model,
                revision,
                &fm,
                start,
                end + 1,
            )));
        }

        let Ok(mut state) = self.revision_state(&manifest).await else {
            return Reply::error("state unavailable", StatusCode::INTERNAL_SERVER_ERROR);
        };

        // A relay serves what it does not hold from a node it relays for
        // that holds it, before a root would pull it from the origin.
        if fm.size > 0
            && self.relayable(r)
            && !state.range_ready(&fm, start, end + 1)
            && let Some(rep) = self.relay_blob(r, model, revision, rel_path).await
        {
            return rep;
        }

        // A root pulls what it does not hold from the origin, and checks a
        // consumer's checksums before it serves a range it fetched from
        // there.
        if let Some(p) = &self.puller
            && r.header(HEADER_NO_PULL).is_empty()
            && fm.size > 0
            && (!checks.is_empty() || !state.range_ready(&fm, start, end + 1))
        {
            let pull = p.pull(
                &r.cancel,
                model,
                revision,
                rel_path,
                start,
                end + 1,
                &checks,
            );
            let res = match r.header(HEADER_PRIORITY).parse::<i64>() {
                Ok(prio) => with_priority(prio, pull).await,
                Err(_) => pull.await,
            };
            if let Err(e) = res {
                return if e.is_not_pullable() {
                    range_not_satisfiable(fm.size)
                } else if e.is_check_failed() {
                    // The range's bytes are the origin's; the checksum is
                    // what is wrong. Say so apart from a failing root.
                    Reply::error(&e.to_string(), StatusCode::UNPROCESSABLE_ENTITY)
                } else {
                    Reply::error(&e.to_string(), StatusCode::BAD_GATEWAY)
                };
            }
            match self.revision_state(&manifest).await {
                Ok(s) => state = s,
                Err(_) => {
                    return Reply::error("state unavailable", StatusCode::INTERNAL_SERVER_ERROR);
                }
            }
        }

        let ready = if fm.size == 0 {
            state.view(&fm, |fs| fs.complete)
        } else {
            state.range_ready(&fm, start, end + 1)
        };
        if !ready {
            return range_not_satisfiable(fm.size);
        }
        let st = self.store.clone();
        let head = r.method == Method::HEAD;
        let (model, revision, rel_path) = (
            model.to_string(),
            revision.to_string(),
            rel_path.to_string(),
        );
        let size = fm.size;
        let opened = blocking(move || {
            let claims = if fm.num_segments() > 0 {
                // Say what this node holds for the segments, so a
                // requester whose manifest has no hash for them can verify
                // them. This node's manifest may have hashes (a root
                // holding the full release) where the requester's, from a
                // pull-through root, does not.
                claims(&st, &manifest, &fm, &state, start, end + 1)
            } else {
                None
            };
            let f = File::open(st.file_path(&model, &revision, &rel_path))?;
            Ok((claims, f))
        })
        .await;
        let Ok((claims, f)) = opened else {
            return Reply::error("open failed", StatusCode::INTERNAL_SERVER_ERROR);
        };

        let length = end - start + 1;
        let status = if has_range {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };
        let body = if head {
            stream::empty().boxed()
        } else {
            file_stream(f, start, length)
        };
        let mut rep = Reply::stream(status, body);
        if let Some((sums, trusts)) = claims {
            rep.set_header(HEADER_SEGMENT_SHA256, &sums.join(","));
            rep.set_header(HEADER_SEGMENT_TRUST, &trusts.join(","));
        }
        rep.set_header("Content-Type", "application/octet-stream");
        rep.set_header("Accept-Ranges", "bytes");
        rep.set_header("Content-Length", &length.to_string());
        if has_range {
            rep.set_header("Content-Range", &format!("bytes {start}-{end}/{size}"));
        }
        rep
    }

    async fn relay_or_not_found(
        &self,
        r: &Request,
        model: &str,
        revision: &str,
        rel_path: &str,
    ) -> Reply {
        if self.relayable(r)
            && let Some(rep) = self.relay_blob(r, model, revision, rel_path).await
        {
            return rep;
        }
        Reply::not_found()
    }
}

/// Reads `n` bytes of `f` at `off`; fewer at the end of the file.
fn read_at(f: &File, off: i64, n: usize) -> io::Result<Bytes> {
    let mut buf = vec![0u8; n];
    let mut got = 0;
    while got < n {
        match f.read_at(&mut buf[got..], off as u64 + got as u64) {
            Ok(0) => break,
            Ok(k) => got += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    buf.truncate(got);
    Ok(Bytes::from(buf))
}

/// `length` bytes of `f` from `off`, read in [`READ_SIZE`] chunks off the
/// async threads. A truncated file terminates the stream with an error.
fn file_stream(f: File, off: i64, length: i64) -> super::ByteStream {
    let f = Arc::new(f);
    stream::unfold((f, off, length), |(f, off, left)| async move {
        if left <= 0 {
            return None;
        }
        let n = (left as u64).min(READ_SIZE as u64) as usize;
        let f2 = f.clone();
        let res = blocking(move || read_at(&f2, off, n)).await;
        match res {
            Ok(b) if b.is_empty() => Some((
                Err(io::Error::from(io::ErrorKind::UnexpectedEof)),
                (f, off, 0),
            )),
            Ok(b) => {
                let k = b.len() as i64;
                Some((Ok(b), (f, off + k, left - k)))
            }
            Err(e) => Some((Err(e), (f, off, 0))),
        }
    })
    .boxed()
}

/// The sha256 and trust this node holds for each segment of `[start,
/// end)`, when it is whole segments, at most [`MAX_CLAIM_SEGMENTS`], and it
/// has a sha256 for every one; `None` otherwise.
fn claims(
    st: &Store,
    m: &Manifest,
    fm: &FileManifest,
    rs: &RevisionState,
    start: i64,
    end: i64,
) -> Option<(Vec<String>, Vec<String>)> {
    let (first, last) = (fm.segment_index(start), fm.segment_index(end - 1));
    let n = last - first + 1;
    if fm.segment_bounds(first).0 != start || n > MAX_CLAIM_SEGMENTS {
        return None;
    }
    if fm.segment_bounds(last).1 != end {
        return None;
    }
    let (mut sums, trusts) = rs.view(fm, |fs| {
        (0..n)
            .map(|k| {
                (
                    fs.segment_hash(fm, first + k).to_string(),
                    fs.trust_of(first + k).to_string(),
                )
            })
            .unzip::<_, _, Vec<_>, Vec<_>>()
    });
    if fm.small() && !fm.hashed() {
        let side = st.segment_sums(&m.model, &m.revision, fm, first, n);
        for (s, from_side) in sums.iter_mut().zip(side) {
            if s.is_empty() {
                *s = from_side;
            }
        }
    }
    // Vouch only with a sha256 recorded when the bytes were verified,
    // never one of the bytes as they are now.
    if sums.iter().any(String::is_empty) {
        return None;
    }
    Some((sums, trusts))
}

/// A 416 for a file of `size` bytes.
fn range_not_satisfiable(size: i64) -> Reply {
    let mut r = Reply::new(StatusCode::RANGE_NOT_SATISFIABLE);
    r.set_header("Content-Range", &format!("bytes */{size}"));
    r
}

/// Parses a single-range `Range: bytes=...` header as sent by our own
/// transfer client into `(start, end, has_range)`, `end` inclusive. It
/// deliberately doesn't support multi-range requests (not RFC 7233
/// complete) since this is an internal protocol between model-loader
/// nodes, not a general-purpose file server.
pub(crate) fn parse_range(header: &str, size: i64) -> Result<(i64, i64, bool), String> {
    if header.is_empty() {
        return Ok((0, size - 1, false));
    }
    let Some(spec) = header.strip_prefix("bytes=") else {
        return Err(format!("unsupported range unit in {header:?}"));
    };
    if spec.contains(',') {
        return Err("multiple ranges not supported".to_string());
    }
    let Some((a, b)) = spec.split_once('-') else {
        return Err(format!("malformed range {header:?}"));
    };
    if a.is_empty() {
        // Suffix range "bytes=-N": the last N bytes (unsatisfiable on a 0-byte file).
        if size <= 0 {
            return Err(format!(
                "unsatisfiable suffix range on empty file {header:?}"
            ));
        }
        return match b.parse::<i64>() {
            Ok(n) if n > 0 => Ok(((size - n).max(0), size - 1, true)),
            _ => Err(format!("malformed suffix range {header:?}")),
        };
    }
    let start = match a.parse::<i64>() {
        Ok(s) if s >= 0 && s < size => s,
        _ => return Err(format!("invalid range start in {header:?}")),
    };
    if b.is_empty() {
        return Ok((start, size - 1, true));
    }
    let end = match b.parse::<i64>() {
        Ok(e) if e >= start => e,
        _ => return Err(format!("invalid range end in {header:?}")),
    };
    Ok((start, end.min(size - 1), true))
}
