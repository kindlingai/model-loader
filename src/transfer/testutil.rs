//! Test helpers: the Go tests' `TestMain`, `withChunk`, `hookSync`,
//! `buildManifestFile`, fake fetchers, and a small HTTP server.

use std::fs::File;
use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::fetch::{Fetched, Fetcher, SYNC_HOOK};
use super::{Ctx, Error, Options, fetch_file};
use crate::source::{Body, BoxFuture};
use crate::store::{
    DEFAULT_SEGMENT_SIZE, FileManifest, Manifest, RevisionState, Store, set_chunk_size,
};

static CHUNK_LOCK: Mutex<()> = Mutex::new(());

/// Holds the chunk size (and the sync hook) for one test, so tests that
/// hold one run one at a time even in one process.
pub(crate) struct Setup {
    _g: MutexGuard<'static, ()>,
}

impl Drop for Setup {
    fn drop(&mut self) {
        *SYNC_HOOK.lock().unwrap_or_else(PoisonError::into_inner) = None;
        set_chunk_size(DEFAULT_SEGMENT_SIZE);
    }
}

/// Go's `TestMain`: per-segment bookkeeping (a chunk of one segment) for
/// the tiny segments most tests here use.
pub(crate) fn setup() -> Setup {
    with_chunk(1)
}

/// Go's `withChunk`: the chunk size at `n` for the test.
pub(crate) fn with_chunk(n: i64) -> Setup {
    let g = CHUNK_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    set_chunk_size(n);
    Setup { _g: g }
}

/// Go's `hookSync`: syncs call `f` instead, until the Setup is dropped.
pub(crate) fn hook_sync(f: impl Fn(&File) -> std::io::Result<()> + Send + Sync + 'static) {
    *SYNC_HOOK.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(f));
}

/// A store in a new temporary directory.
pub(crate) fn temp_store() -> (tempfile::TempDir, Store) {
    let d = tempfile::tempdir().expect("temp dir");
    let st = Store::open(d.path()).expect("open store");
    (d, st)
}

pub(crate) fn sha_hex(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}

/// Whole-file and per-segment hashes for content at `seg_size`.
pub(crate) fn build_manifest_file(path: &str, content: &[u8], seg_size: i64) -> FileManifest {
    let mut fm = FileManifest {
        path: path.to_string(),
        size: content.len() as i64,
        sha256: sha_hex(content),
        segment_size: seg_size,
        ..FileManifest::default()
    };
    let mut start = 0usize;
    while start < content.len() {
        let end = (start + seg_size as usize).min(content.len());
        fm.segment_sha256.push(sha_hex(&content[start..end]));
        start = end;
    }
    fm
}

/// Manifest m@r1 of `files`.
pub(crate) fn manifest(files: Vec<FileManifest>) -> Manifest {
    Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files,
        ..Manifest::default()
    }
}

pub(crate) fn body(b: Vec<u8>) -> Body {
    Box::pin(Cursor::new(b))
}

/// fetch_file of m@r1 with a fresh context.
pub(crate) async fn fetch(
    st: &Store,
    fm: &FileManifest,
    rs: &Arc<RevisionState>,
    fetchers: Vec<Arc<dyn Fetcher>>,
    opts: Options,
) -> Result<(), Error> {
    fetch_file(&Ctx::default(), st, "m", "r1", fm, rs, &fetchers, &opts).await
}

/// Serves byte ranges out of a buffer, reporting RangeUnavailable for any
/// range outside `[0, ready)`, and counts its opens.
pub(crate) struct FakeFetcher {
    pub(crate) content: Vec<u8>,
    pub(crate) ready: i64,
    pub(crate) calls: AtomicUsize,
}

impl FakeFetcher {
    pub(crate) fn new(content: &[u8], ready: i64) -> Arc<FakeFetcher> {
        Arc::new(FakeFetcher {
            content: content.to_vec(),
            ready,
            calls: AtomicUsize::new(0),
        })
    }

    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Fetcher for FakeFetcher {
    fn open<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let end = offset + length;
        let r = if offset < 0 || end > self.ready {
            Err(Error::range_unavailable())
        } else {
            Ok(Fetched::new(body(
                self.content[offset as usize..end as usize].to_vec(),
            )))
        };
        Box::pin(async move { r })
    }
}

/// A fetcher made of a function.
pub(crate) struct FetcherFunc<F>(pub(crate) F);

impl<F> Fetcher for FetcherFunc<F>
where
    F: Fn(Ctx, String, i64, i64) -> BoxFuture<'static, Result<Fetched, Error>> + Send + Sync,
{
    fn open<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        (self.0)(ctx.clone(), path.to_string(), offset, length)
    }
}

/// Wraps a function as a shared fetcher.
pub(crate) fn fetcher_func<F>(f: F) -> Arc<dyn Fetcher>
where
    F: Fn(Ctx, String, i64, i64) -> BoxFuture<'static, Result<Fetched, Error>>
        + Send
        + Sync
        + 'static,
{
    Arc::new(FetcherFunc(f))
}

/// How many descriptors the process has open on `path` (Go's test counts
/// every descriptor; tests here share a process under `cargo test`).
pub(crate) fn open_fds(path: &std::path::Path) -> usize {
    let Ok(dir) = std::fs::read_dir("/proc/self/fd") else {
        return 0;
    };
    dir.filter_map(Result::ok)
        .filter(|e| std::fs::read_link(e.path()).is_ok_and(|t| t == path))
        .count()
}

/// A gate a blocking thread waits at until it is opened.
#[derive(Default)]
pub(crate) struct Gate {
    open: Mutex<bool>,
    cv: std::sync::Condvar,
}

impl Gate {
    pub(crate) fn open(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.cv.notify_all();
    }

    pub(crate) fn wait(&self) {
        let mut g = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        while !*g {
            g = self.cv.wait(g).unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// A request the test server got.
pub(crate) struct Req {
    pub(crate) method: String,
    pub(crate) target: String,
    headers: Vec<(String, String)>,
}

impl Req {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// What the test server answers.
pub(crate) enum RespBody {
    Bytes(Vec<u8>),
    /// prefix, then `n` bytes of `fill`, then suffix, streamed.
    Big {
        prefix: Vec<u8>,
        fill: u8,
        n: usize,
        suffix: Vec<u8>,
    },
}

pub(crate) struct Resp {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: RespBody,
}

impl Resp {
    pub(crate) fn new(status: u16, body: Vec<u8>) -> Resp {
        Resp {
            status,
            headers: Vec::new(),
            body: RespBody::Bytes(body),
        }
    }
}

/// Serves HTTP/1.1, one request per connection, with `h`; returns its
/// address. It runs until the test's runtime ends.
pub(crate) async fn serve(h: impl Fn(Req) -> Resp + Send + Sync + 'static) -> String {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let addr = ln.local_addr().expect("addr").to_string();
    let h = Arc::new(h);
    tokio::spawn(async move {
        while let Ok((mut c, _)) = ln.accept().await {
            let h = Arc::clone(&h);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    match c.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let text = String::from_utf8_lossy(&buf).into_owned();
                let mut lines = text.split("\r\n");
                let mut first = lines.next().unwrap_or("").split(' ');
                let method = first.next().unwrap_or("").to_string();
                let target = first.next().unwrap_or("").to_string();
                let headers = lines
                    .take_while(|l| !l.is_empty())
                    .filter_map(|l| l.split_once(':'))
                    .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                    .collect();
                let resp = h(Req {
                    method,
                    target,
                    headers,
                });
                let reason = http::StatusCode::from_u16(resp.status)
                    .ok()
                    .and_then(|s| s.canonical_reason())
                    .unwrap_or("");
                let mut head = format!("HTTP/1.1 {} {reason}\r\n", resp.status);
                for (k, v) in &resp.headers {
                    head.push_str(&format!("{k}: {v}\r\n"));
                }
                if let RespBody::Bytes(b) = &resp.body {
                    head.push_str(&format!("Content-Length: {}\r\n", b.len()));
                }
                head.push_str("Connection: close\r\n\r\n");
                if c.write_all(head.as_bytes()).await.is_err() {
                    return;
                }
                match resp.body {
                    RespBody::Bytes(b) => {
                        let _ = c.write_all(&b).await;
                    }
                    RespBody::Big {
                        prefix,
                        fill,
                        n,
                        suffix,
                    } => {
                        if c.write_all(&prefix).await.is_err() {
                            return;
                        }
                        let block = vec![fill; 1 << 20];
                        let mut left = n;
                        while left > 0 {
                            let k = left.min(block.len());
                            if c.write_all(&block[..k]).await.is_err() {
                                return;
                            }
                            left -= k;
                        }
                        let _ = c.write_all(&suffix).await;
                    }
                }
                let _ = c.shutdown().await;
            });
        }
    });
    addr
}
