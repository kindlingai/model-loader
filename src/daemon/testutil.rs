//! Test helpers the Go tests of the package share: Go's `TestMain` (chunk
//! size 1), HTTP test servers (Go's `httptest`), a fake origin, the pull
//! fleet, and seeding stores.

#![allow(dead_code)] // TODO(tests): helpers land with the tests that use them

use crate::store::FileAt;
use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::{Config, Daemon, lock};
use crate::catalog::{
    ByteRange, Catalog, FileRanges, Model, Pieces, Selection, Source, SourceType,
};
use crate::discovery::{self, Discoverer, Peer};
use crate::server::{self, Handler, Reply, Request, StatusProvider, StatusResponse, serve_request};
use crate::source;
use crate::store::{FileManifest, HashInput, Manifest, RevisionState, Store};

pub(super) use crate::store::testutil::with_chunk;

/// Go's `TestMain`: per-segment bookkeeping (a chunk of one segment) for
/// the tiny segments most tests here use. Tests of other chunk sizes call
/// [`with_chunk`] instead.
pub(super) fn chunk1() -> crate::store::testutil::ChunkGuard {
    with_chunk(1)
}

/// A temporary directory, removed when dropped.
pub(super) fn temp_dir() -> tempfile::TempDir {
    tempfile::tempdir().expect("temp dir")
}

/// A store in a new temporary directory, which lives as long as the
/// returned guard.
pub(super) fn temp_store() -> (tempfile::TempDir, Store) {
    let dir = temp_dir();
    let st = Store::open(dir.path()).expect("open store");
    (dir, st)
}

/// Go's `source.New(nil, "")`.
pub(super) fn sources() -> source::Registry {
    source::Registry::new(false, "").expect("source registry")
}

/// Go's `discovery.NewStatic(addrs)`.
pub(super) fn static_peers(addrs: &[&str]) -> Arc<dyn Discoverer> {
    Arc::new(discovery::Static::new(addrs.iter().map(|s| s.to_string())))
}

/// A Config of the parts every test sets.
pub(super) fn config(
    id: &str,
    roles: &[&str],
    st: &Store,
    models: Vec<Model>,
    sel: Selection,
    disc: Arc<dyn Discoverer>,
) -> Config {
    let mut c = Config::new(st.clone(), Catalog { models }, sel, sources(), disc);
    c.node_id = id.to_string();
    c.roles = roles.iter().map(|r| r.to_string()).collect();
    c
}

/// Go's `allSelection`.
pub(super) fn all_selection() -> Selection {
    Selection {
        wanted: vec!["*".to_string()],
        ..Selection::default()
    }
}

/// A selection wanting the named models whole.
pub(super) fn wanted(names: &[&str]) -> Selection {
    Selection {
        wanted: names.iter().map(|s| s.to_string()).collect(),
        ..Selection::default()
    }
}

/// A model of an HTTP source at url.
pub(super) fn http_model(name: &str, revision: &str, url: &str) -> Model {
    Model {
        name: name.to_string(),
        revision: revision.to_string(),
        source: Source {
            kind: SourceType::Http,
            url: url.to_string(),
            ..Source::default()
        },
        ..Model::default()
    }
}

/// Go's `wanModel`.
pub(super) fn wan_model(name: &str, url: &str) -> Model {
    http_model(name, "r1", url)
}

/// A model name@r1 whose origin nobody can reach.
pub(super) fn unused_model(name: &str) -> Model {
    http_model(name, "r1", "http://unused.invalid")
}

/// Go's `pattern`.
pub(super) fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| seed.wrapping_add((i % 31) as u8)).collect()
}

/// The sha256 of b, in hex.
pub(super) fn sha_hex(b: &[u8]) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(b))
}

/// Go's `fakeStatus`.
pub(super) struct FakeStatus(pub StatusResponse);

impl StatusProvider for FakeStatus {
    fn status(&self) -> StatusResponse {
        self.0.clone()
    }
}

/// A status provider of node id with roles.
pub(super) fn fake_status(id: &str, roles: &[&str]) -> Arc<dyn StatusProvider> {
    Arc::new(FakeStatus(StatusResponse {
        node_id: id.to_string(),
        roles: roles.iter().map(|r| r.to_string()).collect(),
        ..StatusResponse::default()
    }))
}

/// A server of st answering as node id.
pub(super) fn store_server(st: &Store, id: &str, roles: &[&str]) -> Arc<dyn Handler> {
    Arc::new(server::Server::new(st.clone(), fake_status(id, roles)))
}

/// The server a daemon runs: its store, with it as status provider, puller
/// (if `pull`) and relayer (if `relay`).
pub(super) fn daemon_server(
    st: &Store,
    d: &Arc<Daemon>,
    pull: bool,
    relay: bool,
) -> Arc<dyn Handler> {
    let mut srv = server::Server::new(st.clone(), d.clone());
    if pull {
        srv.set_puller(d.clone());
    }
    if relay {
        srv.set_relayer(d.clone());
    }
    Arc::new(srv)
}

/// A handler made of a function (Go's `http.HandlerFunc`).
struct FnHandler<F>(F);

impl<F> Handler for FnHandler<F>
where
    F: Fn(Request) -> BoxFuture<'static, Reply> + Send + Sync + 'static,
{
    fn serve_http(&self, req: Request) -> BoxFuture<'_, Reply> {
        (self.0)(req)
    }
}

/// Go's `http.HandlerFunc`.
pub(super) fn handler<F>(f: F) -> Arc<dyn Handler>
where
    F: Fn(Request) -> BoxFuture<'static, Reply> + Send + Sync + 'static,
{
    Arc::new(FnHandler(f))
}

/// Answers req with h.
pub(super) fn pass(h: &Arc<dyn Handler>, req: Request) -> BoxFuture<'static, Reply> {
    let h = h.clone();
    Box::pin(async move { h.serve_http(req).await })
}

/// Go's `httptest.Server`: serves a handler on a local port until dropped
/// or closed, counting the connections it takes.
pub(super) struct TestServer {
    /// host:port.
    pub(super) addr: String,
    /// http://host:port.
    pub(super) url: String,
    /// Connections opened.
    pub(super) conns: Arc<AtomicI32>,
    stop: CancellationToken,
}

impl TestServer {
    /// Stops serving and drops every connection (Go's `Close`).
    pub(super) fn close(&self) {
        self.stop.cancel();
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Go's `httptest.NewServer(h)`.
pub(super) async fn serve(h: Arc<dyn Handler>) -> TestServer {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let addr = ln.local_addr().expect("addr").to_string();
    let stop = CancellationToken::new();
    let conns = Arc::new(AtomicI32::new(0));
    let (s, c) = (stop.clone(), conns.clone());
    tokio::spawn(async move {
        let mut set = JoinSet::new();
        loop {
            let stream = tokio::select! {
                _ = s.cancelled() => return, // dropping set closes every connection
                Some(_) = set.join_next(), if !set.is_empty() => continue,
                r = ln.accept() => match r {
                    Ok((stream, _)) => stream,
                    Err(_) => continue,
                },
            };
            c.fetch_add(1, Ordering::SeqCst);
            let h = h.clone();
            set.spawn(async move {
                let svc = hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                    let h = h.clone();
                    async move { Ok::<_, std::convert::Infallible>(serve_request(&*h, req).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .title_case_headers(true)
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    TestServer {
        url: format!("http://{addr}"),
        addr,
        conns,
        stop,
    }
}

/// A reply of status with body.
pub(super) fn reply(status: u16, body: impl Into<Bytes>) -> Reply {
    Reply::with_body(http::StatusCode::from_u16(status).expect("status"), body)
}

/// Go's `http.ServeContent` for content, for the ranges tests send: one
/// `bytes=a-b` or `bytes=a-`.
pub(super) fn serve_content(req: &Request, content: &[u8]) -> Reply {
    let size = content.len() as i64;
    let h = req.header("Range");
    let mut r = if h.is_empty() {
        reply(200, content.to_vec())
    } else {
        let spec = h.trim_start_matches("bytes=");
        let (a, b) = spec.split_once('-').unwrap_or((spec, ""));
        let start: i64 = a.parse().unwrap_or(0);
        let end: i64 = if b.is_empty() {
            size - 1
        } else {
            b.parse::<i64>().unwrap_or(size - 1).min(size - 1)
        };
        if start >= size || start > end {
            let mut r = reply(416, "invalid range: failed to overlap\n");
            r.set_header("Content-Range", &format!("bytes */{size}"));
            return r;
        }
        let mut r = reply(206, content[start as usize..=end as usize].to_vec());
        r.set_header("Content-Range", &format!("bytes {start}-{end}/{size}"));
        r
    };
    r.set_header("Accept-Ranges", "bytes");
    r.set_header("Content-Type", "application/octet-stream");
    r
}

/// A reply that says it has `len` bytes, sends `body`, and breaks off the
/// connection (Go's handler writing less than its Content-Length, or
/// panicking with `http.ErrAbortHandler`).
pub(super) fn cut_off(status: u16, len: usize, body: Vec<u8>) -> Reply {
    let s = futures_util::stream::iter(vec![
        Ok(Bytes::from(body)),
        Err(std::io::Error::other("cut off")),
    ]);
    let mut r = Reply::stream(
        http::StatusCode::from_u16(status).expect("status"),
        Box::pin(s),
    );
    r.set_header("Content-Length", &len.to_string());
    r
}

/// Go's `seedPeerModel`: a complete, verified copy of name@r1, one file
/// `a.bin` holding content, in one 64 MiB segment size.
pub(super) fn seed_peer_model(st: &Store, name: &str, content: &[u8]) {
    seed_files(st, name, 0, &[("a.bin", content)]);
}

/// Go's `seedFiles`: a complete, verified copy of name@r1 holding files,
/// in that order, with segments of seg_size bytes (0: the default).
pub(super) fn seed_files(
    st: &Store,
    name: &str,
    seg_size: i64,
    files: &[(&str, &[u8])],
) -> Manifest {
    let mut m = Manifest {
        model: name.to_string(),
        revision: "r1".to_string(),
        files: files
            .iter()
            .map(|(p, c)| FileManifest {
                path: p.to_string(),
                size: c.len() as i64,
                segment_size: seg_size,
                ..FileManifest::default()
            })
            .collect(),
        ..Manifest::default()
    };
    let by_path: BTreeMap<String, Vec<u8>> = files
        .iter()
        .map(|(p, c)| (p.to_string(), c.to_vec()))
        .collect();
    m.build_segment_hashes(|p| Ok(HashInput::Reader(Box::new(Cursor::new(by_path[p].clone())))))
        .expect("segment hashes");
    st.save_manifest(&m).expect("save manifest");
    let rs = RevisionState::new(&m);
    for fm in &m.files {
        let f = st.ensure_file(name, "r1", fm).expect("ensure file");
        f.write_all_at(&by_path[&fm.path], 0).expect("write");
        // Like a completed transfer, flush sparse writes before measuring allocation.
        #[cfg(windows)]
        f.sync_all().expect("sync seeded file");
        let mut fs = rs.file_state(fm);
        fs.segments_done.iter_mut().for_each(|d| *d = true);
        fs.complete = true;
        rs.set_file_state(fs);
    }
    st.save_state(&rs).expect("save state");
    m
}

/// Serves st as node `peer-1` and counts blob requests (Go's
/// `countingPeer`).
pub(super) async fn counting_peer(st: &Store) -> (TestServer, Arc<AtomicI32>) {
    counting_server(store_server(st, "peer-1", &[])).await
}

/// Serves h and counts blob requests (Go's `countingServer`).
pub(super) async fn counting_server(h: Arc<dyn Handler>) -> (TestServer, Arc<AtomicI32>) {
    let blobs = Arc::new(AtomicI32::new(0));
    let b = blobs.clone();
    let ts = serve(handler(move |req| {
        if req.uri.path().starts_with("/blob/") {
            b.fetch_add(1, Ordering::SeqCst);
        }
        pass(&h, req)
    }))
    .await;
    (ts, blobs)
}

/// A discoverer that always fails (Go's `errorDiscoverer`).
pub(super) struct ErrorDiscoverer;

impl Discoverer for ErrorDiscoverer {
    fn peers<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, discovery::Error>> {
        Box::pin(async { Err(discovery::Error::other("context deadline exceeded")) })
    }
}

/// A discoverer whose peers say how they are reached (Go's `linkedPeers`).
pub(super) struct LinkedPeers(pub Vec<Peer>);

impl Discoverer for LinkedPeers {
    fn peers<'a>(
        &'a self,
        _cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, discovery::Error>> {
        let p = self.0.clone();
        Box::pin(async move { Ok(p) })
    }
}

/// A hook called for each file request the fake origin gets, with the path
/// and Range header; the request waits for it.
pub(super) type OnRange = Arc<dyn Fn(String, String) -> BoxFuture<'static, ()> + Send + Sync>;

/// Rewrites a file's sha256 in manifest.json.
pub(super) type Digest = Arc<dyn Fn(&str, &str) -> String + Send + Sync>;

/// What the fake origin serves and counts.
pub(super) struct OriginState {
    pub(super) files: BTreeMap<String, Vec<u8>>,
    /// File bytes served.
    pub(super) bytes: AtomicI64,
    /// File requests.
    pub(super) ranges: AtomicI32,
    /// manifest.json requests.
    pub(super) manifests: AtomicI32,
    pub(super) delay: Mutex<Duration>,
    pub(super) digest: Mutex<Option<Digest>>,
    pub(super) on_range: Mutex<Option<OnRange>>,
    pub(super) on_manifest: Mutex<Option<OnManifest>>,
}

pub(super) type OnManifest = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// Go's `fakeOrigin`: a plain HTTP model source (manifest.json plus files,
/// with Range support) that counts what it serves.
pub(super) struct FakeOrigin {
    pub(super) st: Arc<OriginState>,
    pub(super) ts: TestServer,
}

impl std::ops::Deref for FakeOrigin {
    type Target = OriginState;
    fn deref(&self) -> &OriginState {
        &self.st
    }
}

impl FakeOrigin {
    pub(super) async fn new(files: &[(&str, &[u8])]) -> FakeOrigin {
        let st = Arc::new(OriginState {
            files: files
                .iter()
                .map(|(p, c)| (p.to_string(), c.to_vec()))
                .collect(),
            bytes: AtomicI64::new(0),
            ranges: AtomicI32::new(0),
            manifests: AtomicI32::new(0),
            delay: Mutex::new(Duration::ZERO),
            digest: Mutex::new(None),
            on_range: Mutex::new(None),
            on_manifest: Mutex::new(None),
        });
        let s = st.clone();
        let ts = serve(handler(move |req| {
            let s = s.clone();
            Box::pin(async move { s.serve(req).await })
        }))
        .await;
        FakeOrigin { st, ts }
    }

    pub(super) fn set_on_range(
        &self,
        f: impl Fn(String, String) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) {
        *lock(&self.on_range) = Some(Arc::new(f));
    }

    pub(super) fn set_on_manifest(
        &self,
        f: impl Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    ) {
        *lock(&self.on_manifest) = Some(Arc::new(f));
    }

    pub(super) fn set_digest(&self, f: impl Fn(&str, &str) -> String + Send + Sync + 'static) {
        *lock(&self.digest) = Some(Arc::new(f));
    }

    pub(super) fn set_delay(&self, d: Duration) {
        *lock(&self.delay) = d;
    }
}

impl OriginState {
    async fn serve(&self, req: Request) -> Reply {
        let p = req.uri.path().trim_start_matches('/').to_string();
        if p == "manifest.json" {
            self.manifests.fetch_add(1, Ordering::SeqCst);
            let hook = lock(&self.on_manifest).clone();
            if let Some(f) = hook {
                f().await;
            }
            let digest = lock(&self.digest).clone();
            let files: Vec<serde_json::Value> = self
                .files
                .iter()
                .map(|(name, c)| {
                    let mut d = sha_hex(c);
                    if let Some(f) = &digest {
                        d = f(name, &d);
                    }
                    let mut v = serde_json::json!({"path": name, "size": c.len()});
                    if !d.is_empty() {
                        v["sha256"] = serde_json::Value::String(d);
                    }
                    v
                })
                .collect();
            return reply(
                200,
                serde_json::json!({ "files": files }).to_string() + "\n",
            );
        }
        let Some(content) = self.files.get(&p) else {
            return Reply::not_found();
        };
        self.ranges.fetch_add(1, Ordering::SeqCst);
        let hook = lock(&self.on_range).clone();
        if let Some(f) = hook {
            f(p.clone(), req.header("Range")).await;
        }
        let delay = *lock(&self.delay);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let (mut start, mut end) = (0i64, content.len() as i64 - 1);
        let h = req.header("Range");
        let ranged = !h.is_empty();
        if ranged {
            let spec = h.trim_start_matches("bytes=");
            let (a, b) = spec.split_once('-').unwrap_or((spec, ""));
            start = a.parse().unwrap_or(0);
            if !b.is_empty() {
                end = b.parse().unwrap_or(end);
            }
        }
        let body = if content.is_empty() {
            Vec::new()
        } else {
            content[start as usize..=end as usize].to_vec()
        };
        self.bytes.fetch_add(body.len() as i64, Ordering::SeqCst);
        let mut r = reply(if ranged { 206 } else { 200 }, body);
        if ranged {
            r.set_header(
                "Content-Range",
                &format!("bytes {start}-{end}/{}", content.len()),
            );
        }
        r
    }
}

/// Go's `pullFleet`: a root with no copy of anything, serving
/// pull-through from origin, and a way to make peers that know only the
/// root.
pub(super) struct PullFleet {
    pub(super) origin: FakeOrigin,
    pub(super) model: Model,
    pub(super) root: Arc<Daemon>,
    pub(super) root_st: Store,
    pub(super) root_ts: TestServer,
    dirs: Mutex<Vec<tempfile::TempDir>>,
}

impl PullFleet {
    /// Go's `newPullFleet(t, files, rootSel)`.
    pub(super) async fn new(files: &[(&str, &[u8])], root_sel: Option<Selection>) -> PullFleet {
        PullFleet::with(files, root_sel, |_| {}, |_| {}).await
    }

    /// newPullFleet with the model and the root's config changed first.
    pub(super) async fn with(
        files: &[(&str, &[u8])],
        root_sel: Option<Selection>,
        model: impl FnOnce(&mut Model),
        root: impl FnOnce(&mut Config),
    ) -> PullFleet {
        let origin = FakeOrigin::new(files).await;
        let mut m = http_model("glm", "r1", &origin.ts.url);
        model(&mut m);
        let dir = temp_dir();
        let root_st = Store::open(dir.path()).expect("open store");
        let mut cfg = config(
            "nas",
            &["root"],
            &root_st,
            vec![m.clone()],
            root_sel.unwrap_or_default(),
            static_peers(&[]),
        );
        cfg.segment_size = 10;
        root(&mut cfg);
        let d = Daemon::new(cfg);
        let root_ts = serve(daemon_server(&root_st, &d, true, false)).await;
        PullFleet {
            origin,
            model: m,
            root: d,
            root_st,
            root_ts,
            dirs: Mutex::new(vec![dir]),
        }
    }

    /// A new store that lives as long as the fleet.
    pub(super) fn store(&self) -> Store {
        let dir = temp_dir();
        let st = Store::open(dir.path()).expect("open store");
        lock(&self.dirs).push(dir);
        st
    }

    /// The config of a peer `spark` on st that knows only the root.
    pub(super) fn peer_config(&self, st: &Store, sel: Selection) -> Config {
        let mut c = config(
            "spark",
            &["peer"],
            st,
            vec![self.model.clone()],
            sel,
            static_peers(&[&self.root_ts.addr]),
        );
        c.segment_size = 10;
        c
    }

    /// Go's `f.peer(sel)`.
    pub(super) fn peer(&self, sel: Selection) -> (Arc<Daemon>, Store) {
        self.peer_with(sel, |_| {})
    }

    /// f.peer(sel) with its config changed first.
    pub(super) fn peer_with(
        &self,
        sel: Selection,
        f: impl FnOnce(&mut Config),
    ) -> (Arc<Daemon>, Store) {
        let st = self.store();
        let mut c = self.peer_config(&st, sel);
        f(&mut c);
        (Daemon::new(c), st)
    }
}

/// Go's `rangeSel`: a selection of ranges of path of glm.
pub(super) fn range_sel(path: &str, rs: Vec<ByteRange>) -> Selection {
    Selection {
        partial: vec![Pieces {
            model: "glm".to_string(),
            ranges: vec![FileRanges {
                path: path.to_string(),
                ranges: rs,
            }],
            ..Pieces::default()
        }],
        ..Selection::default()
    }
}

/// A byte range.
pub(super) fn br(offset: i64, length: i64) -> ByteRange {
    ByteRange {
        offset,
        length,
        ..ByteRange::default()
    }
}

/// A byte range with a consumer checksum.
pub(super) fn brx(offset: i64, length: i64, xxh64: &str) -> ByteRange {
    ByteRange {
        offset,
        length,
        xxh64: xxh64.to_string(),
    }
}

/// A selection of pieces of glm.
pub(super) fn pieces_sel(p: Pieces) -> Selection {
    Selection {
        partial: vec![Pieces {
            model: "glm".to_string(),
            ..p
        }],
        ..Selection::default()
    }
}

/// Go's `checkHeld`: which segments of glm@r1's path st holds, with what
/// trust, and that their bytes are content's.
pub(super) fn check_held(st: &Store, path: &str, content: &[u8], want: &[bool], trust: &str) {
    let mf = st.load_manifest("glm", "r1").expect("manifest");
    let fm = mf.find(path).expect("file in manifest").clone();
    let rs = st.load_state(&mf).expect("state");
    let fs = rs.file_state(&fm);
    let got = std::fs::read(st.file_path("glm", "r1", path)).expect("read file");
    for (i, &w) in want.iter().enumerate() {
        assert_eq!(
            fs.segments_done[i], w,
            "{path} segment {i} held = {}, want {w} ({:?})",
            fs.segments_done[i], fs.segments_done
        );
        if !w {
            continue;
        }
        assert_eq!(fs.trust_of(i), trust, "{path} segment {i} trust");
        let (s, e) = fm.segment_bounds(i);
        assert!(
            got[s as usize..e as usize] == content[s as usize..e as usize],
            "{path} segment {i} content mismatch"
        );
    }
}

/// A shared HTTP client for tests (avoids repeated macOS Keychain native-root loads).
pub(super) fn client() -> reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT
        .get_or_init(|| reqwest::Client::builder().build().expect("client"))
        .clone()
}

/// Go's `blobGet`: GETs [start, end) of glm@r1's path from addr, with
/// checks if set, and returns the status code.
pub(super) async fn blob_get(addr: &str, path: &str, start: i64, end: i64, checks: &str) -> u16 {
    let mut req = client()
        .get(format!("http://{addr}/blob/glm/r1/{path}"))
        .header("Range", format!("bytes={start}-{}", end - 1));
    if !checks.is_empty() {
        req = req.header(server::HEADER_RANGE_XXH64, checks);
    }
    let resp = req.send().await.expect("blob GET");
    let code = resp.status().as_u16();
    let _ = resp.bytes().await;
    code
}

/// Polls cond every 5 ms until it holds or `within` passes.
pub(super) async fn eventually(within: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        if cond() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// What a consumer reads of a manifest, by the store contract in
/// docs/design.md, with no model-loader code and no network: only the
/// files under the store (Go's `consumerManifest`).
#[derive(serde::Deserialize, Default, Debug)]
pub(super) struct ConsumerManifest {
    #[serde(default)]
    pub(super) commit: String,
    #[serde(default)]
    pub(super) files: Vec<ConsumerManifestFile>,
}

#[derive(serde::Deserialize, Default, Debug)]
pub(super) struct ConsumerManifestFile {
    #[serde(default)]
    pub(super) path: String,
    #[serde(default)]
    pub(super) size: i64,
    #[serde(default)]
    pub(super) segment_size: i64,
}

/// What a consumer reads of a file's state (Go's `consumerFile`).
#[derive(serde::Deserialize, Default, Debug, Clone)]
pub(super) struct ConsumerFile {
    #[serde(default)]
    pub(super) path: String,
    #[serde(default)]
    pub(super) complete: bool,
    #[serde(default)]
    pub(super) held: Option<Vec<[i64; 2]>>,
    #[serde(default)]
    pub(super) whole_failed: bool,
}

impl ConsumerFile {
    /// Whether segment i is held.
    fn has(&self, i: i64) -> bool {
        self.held.iter().flatten().any(|r| i >= r[0] && i < r[1])
    }
}

#[derive(serde::Deserialize)]
struct ConsumerState {
    #[serde(default)]
    files: Vec<ConsumerFile>,
}

/// Go's `consumerRead`.
pub(super) fn consumer_read(
    store_dir: &std::path::Path,
    model: &str,
    revision: &str,
) -> (ConsumerManifest, BTreeMap<String, ConsumerFile>) {
    let read = |p: std::path::PathBuf| {
        std::fs::read(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
    };
    let mf: ConsumerManifest = serde_json::from_slice(&read(
        store_dir
            .join("manifests")
            .join(model)
            .join(format!("{revision}.json")),
    ))
    .expect("manifest JSON");
    let st: ConsumerState = serde_json::from_slice(&read(
        store_dir
            .join("state")
            .join(model)
            .join(format!("{revision}.json")),
    ))
    .expect("state JSON");
    let files = st.files.into_iter().map(|f| (f.path.clone(), f)).collect();
    (mf, files)
}

/// Go's `consumerComplete`: every file of the manifest is complete.
pub(super) fn consumer_complete(
    mf: &ConsumerManifest,
    files: &BTreeMap<String, ConsumerFile>,
) -> bool {
    mf.files.iter().all(|f| {
        files
            .get(&f.path)
            .is_some_and(|fs| fs.complete && !fs.whole_failed)
    }) && !mf.files.is_empty()
}

/// Go's `consumerVerified`: [off, off+n) of path is verified on disk.
pub(super) fn consumer_verified(
    mf: &ConsumerManifest,
    files: &BTreeMap<String, ConsumerFile>,
    path: &str,
    off: i64,
    n: i64,
) -> bool {
    for f in &mf.files {
        if f.path != path {
            continue;
        }
        let fs = files.get(path).cloned().unwrap_or_default();
        if fs.whole_failed || off < 0 || n <= 0 || off + n > f.size {
            return false;
        }
        if fs.complete {
            return true;
        }
        let segs = (f.size + f.segment_size - 1) / f.segment_size;
        let held = fs.held.clone().unwrap_or_default();
        if held.len() == 1 && held[0][0] == 0 && held[0][1] >= segs {
            return false; // every segment held: waiting on its whole-file check.
        }
        return (off / f.segment_size..=(off + n - 1) / f.segment_size).all(|i| fs.has(i));
    }
    false
}

/// Go's `interleaved`: a synthetic width file laid out as gr8's exlr8
/// release is: expert halves of every rank in turn, so every 64 MiB of it
/// holds halves of every rank. It returns the file and rank 0's halves.
pub(super) fn interleaved(
    halves: usize,
    half_size: usize,
    ranks: usize,
) -> (Vec<u8>, Vec<ByteRange>) {
    let content = pattern(halves * half_size, b'h');
    let mine = (0..halves)
        .filter(|h| h % ranks == 0)
        .map(|h| br((h * half_size) as i64, half_size as i64))
        .collect();
    (content, mine)
}

/// Requests per file path, as Go's `sync.Map` of counters.
pub(super) type Counts = Arc<Mutex<BTreeMap<String, i32>>>;

/// Go's `newCountingWANServer`: serves files as a plain HTTP source, with
/// Range support, and counts GETs per file, so a test can tell which files
/// were actually downloaded.
pub(super) async fn counting_wan_server(files: &[(&str, &[u8])]) -> (TestServer, Counts) {
    let files: BTreeMap<String, Vec<u8>> = files
        .iter()
        .map(|(p, c)| (p.to_string(), c.to_vec()))
        .collect();
    let entries: Vec<serde_json::Value> = files
        .iter()
        .map(|(p, c)| serde_json::json!({"path": p, "size": c.len(), "sha256": sha_hex(c)}))
        .collect();
    let manifest = serde_json::json!({ "files": entries }).to_string() + "\n";
    let counts: Counts = Arc::default();
    let cs = counts.clone();
    let ts = serve(handler(move |req| {
        let p = req.uri.path().trim_start_matches('/').to_string();
        let r = if p == "manifest.json" {
            reply(200, manifest.clone())
        } else if let Some(content) = files.get(&p) {
            *lock(&cs).entry(p).or_default() += 1;
            serve_content(&req, content)
        } else {
            Reply::not_found()
        };
        Box::pin(async move { r })
    }))
    .await;
    (ts, counts)
}

/// Go's `getCount`.
pub(super) fn get_count(counts: &Counts, name: &str) -> i32 {
    lock(counts).get(name).copied().unwrap_or(0)
}

/// Go's `holdOnly`: drops every segment of the file at path from st's
/// state except those in held, as if st had fetched only those.
pub(super) fn hold_only(st: &Store, m: &Manifest, path: &str, held: &[usize]) {
    let rs = st.load_state(m).expect("state");
    let fm = m.find(path).expect("file").clone();
    let mut fs = rs.file_state(&fm);
    fs.complete = false;
    for (i, d) in fs.segments_done.iter_mut().enumerate() {
        *d = held.contains(&i);
    }
    rs.set_file_state(fs);
    st.save_state(&rs).expect("save state");
}

/// Go's `fleetNode`: serves st and records which segments it served, how
/// many blob requests it got, and the most blob requests in flight at once
/// across every node sharing `inflight`.
pub(super) struct FleetNode {
    pub(super) ts: TestServer,
    pub(super) blobs: Arc<AtomicI32>,
    pub(super) served: Arc<Mutex<Vec<String>>>,
}

impl FleetNode {
    /// Go's `newFleetNode`.
    pub(super) async fn new(
        st: &Store,
        id: &str,
        inflight: &Arc<AtomicI32>,
        peak: &Arc<AtomicI32>,
    ) -> FleetNode {
        let roles: &[&str] = if id == "nas" { &["root"] } else { &["peer"] };
        let srv = store_server(st, id, roles);
        let blobs = Arc::new(AtomicI32::new(0));
        let served: Arc<Mutex<Vec<String>>> = Arc::default();
        let (b, s, inf, pk) = (
            blobs.clone(),
            served.clone(),
            inflight.clone(),
            peak.clone(),
        );
        let ts = serve(handler(move |req| {
            let (b, s, inf, pk, srv) = (b.clone(), s.clone(), inf.clone(), pk.clone(), srv.clone());
            Box::pin(async move {
                if req.uri.path().starts_with("/blob/") {
                    b.fetch_add(1, Ordering::SeqCst);
                    let now = inf.fetch_add(1, Ordering::SeqCst) + 1;
                    pk.fetch_max(now, Ordering::SeqCst);
                    // Hold each transfer briefly, so parallel ones overlap.
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    lock(&s).push(req.header("Range"));
                    let r = srv.serve_http(req).await;
                    inf.fetch_sub(1, Ordering::SeqCst);
                    return r;
                }
                srv.serve_http(req).await
            })
        }))
        .await;
        FleetNode { ts, blobs, served }
    }

    /// host:port.
    pub(super) fn addr(&self) -> &str {
        &self.ts.addr
    }
}
