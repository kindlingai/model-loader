//! Port of `requests_test.go`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::requests::sort_by_priority;
use super::testutil::*;
use super::{Daemon, lock};
use crate::catalog::{FileRanges, Model, Pieces, Selection, Source, SourceType};
use crate::request::{self, Request};
use crate::server::{
    self, CatalogModel, CatalogSource, HEADER_PRIORITY, RequestStatus, STATE_DOWNLOADING,
    STATE_INVALID, STATE_PARTIAL, STATE_READY,
};
use crate::store::Store;
use crate::transfer::Ctx;
use crate::want::Want;
use crate::xxh64;

fn bg() -> CancellationToken {
    CancellationToken::new()
}

/// A token cancelled after d (Go's `context.WithTimeout`).
fn deadline(d: Duration) -> CancellationToken {
    let c = CancellationToken::new();
    let c2 = c.clone();
    tokio::spawn(async move {
        tokio::time::sleep(d).await;
        c2.cancel();
    });
    c
}

/// Go's `requestFleet`.
struct RequestFleet {
    root: FleetNode,
    model: Model,
    w_bin: Vec<u8>,
    _dir: tempfile::TempDir,
}

impl RequestFleet {
    async fn new() -> RequestFleet {
        let (w_bin, config_json) = (pattern(100, b'w'), pattern(15, b'c'));
        let (dir, root_store) = temp_store();
        seed_files(
            &root_store,
            "glm",
            10,
            &[("config.json", &config_json), ("w.bin", &w_bin)],
        );
        let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
        RequestFleet {
            root: FleetNode::new(&root_store, "nas", &inflight, &peak).await,
            model: unused_model("glm"),
            w_bin,
            _dir: dir,
        }
    }

    /// Go's `f.node`: a peer daemon over store_dir, with its requests in
    /// store_dir/requests, as a restart would see them.
    fn node(&self, store_dir: &Path) -> Arc<Daemon> {
        let st = Store::open(store_dir).expect("open store");
        let (reqs, _) = request::Registry::open(store_dir.join("requests")).expect("open requests");
        let mut c = config(
            "spark",
            &["peer"],
            &st,
            vec![self.model.clone()],
            Selection::default(),
            static_peers(&[self.root.addr()]),
        );
        c.requests = Some(reqs);
        Daemon::new(c)
    }

    /// Go's `f.reconcile`: blob requests the pass made of the root.
    async fn reconcile(&self, d: &Daemon) -> i32 {
        let before = self.root.blobs.load(Ordering::SeqCst);
        d.reconcile(&bg()).await.expect("Reconcile");
        self.root.blobs.load(Ordering::SeqCst) - before
    }
}

/// Go's `f.ready`.
fn ready(d: &Daemon, name: &str) -> RequestStatus {
    let st = d
        .request_status(name)
        .unwrap_or_else(|| panic!("no request {name}"));
    assert_eq!(
        st.state, STATE_READY,
        "request {name}: state {} ({}), want ready",
        st.state, st.error
    );
    st
}

/// Go's `rankRequest`.
fn rank_request(name: &str, offset: i64, length: i64) -> Request {
    Request {
        name: name.into(),
        pieces: Pieces {
            model: "glm".into(),
            include: vec!["config.json".into()],
            ranges: vec![FileRanges {
                path: "w.bin".into(),
                ranges: vec![br(offset, length)],
            }],
            ..Pieces::default()
        },
        ..Request::default()
    }
}

/// A request for ranges of path of glm.
fn range_request(name: &str, path: &str, ranges: Vec<crate::catalog::ByteRange>) -> Request {
    Request {
        name: name.into(),
        pieces: Pieces {
            model: "glm".into(),
            ranges: vec![FileRanges {
                path: path.into(),
                ranges,
            }],
            ..Pieces::default()
        },
        ..Request::default()
    }
}

/// Replaces the selection (Go assigns `cfg.Selection`).
fn set_selection(d: &Daemon, sel: Selection) {
    lock(&d.mu).selection = Arc::new(sel);
}

/// Replacing a request with an overlapping one fetches only the
/// difference: the pieces both name are kept, not fetched again. This is a
/// live change of a rank's pieces, as in a TP=4 to TP=3 change.
#[tokio::test(flavor = "multi_thread")]
async fn replace_request_fetches_only_difference() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());

    // Rank 0 at TP=4: w.bin bytes 0-29 (segments 0-2), and config.json.
    d.put_request(rank_request("gr8-rank0", 0, 30))
        .expect("PutRequest");
    let n = f.reconcile(&d).await;
    assert_eq!(n, 5, "first request fetched {n} segments, want 5"); // 3 of w.bin, 2 of config.json
    ready(&d, "gr8-rank0");

    // Rank 0 at TP=3: bytes 10-59 (segments 1-5). Only 3, 4 and 5 are new.
    d.put_request(rank_request("gr8-rank0", 10, 50))
        .expect("PutRequest");
    let st = d.request_status("gr8-rank0").unwrap_or_default();
    assert_eq!(
        st.state, STATE_DOWNLOADING,
        "replaced request: state {}, want downloading",
        st.state
    );
    let n = f.reconcile(&d).await;
    assert_eq!(
        n, 3,
        "replaced request fetched {n} segments, want only the 3 new ones"
    );
    let st = ready(&d, "gr8-rank0");
    assert!(
        st.bytes_total == 50 + 15 && st.bytes_done == st.bytes_total,
        "bytes {}/{}, want 65/65",
        st.bytes_done,
        st.bytes_total
    );
    let n = f.reconcile(&d).await;
    assert_eq!(n, 0, "a held request fetched {n} segments again");
}

/// Requests survive a restart: a new daemon over the same store has them,
/// ready, and fetches nothing.
#[tokio::test(flavor = "multi_thread")]
async fn requests_survive_restart() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    d.put_request(rank_request("gr8-rank1", 40, 20))
        .expect("PutRequest");
    f.reconcile(&d).await;

    let again = f.node(dir.path());
    let n = f.reconcile(&again).await;
    assert_eq!(n, 0, "after a restart, fetched {n} segments");
    ready(&again, "gr8-rank1");
    let list = again.list_requests();
    assert!(
        list.len() == 1 && list[0].request.name == "gr8-rank1",
        "ListRequests = {list:?}"
    );
    let r = again.delete_request("gr8-rank1");
    assert!(matches!(r, Ok(true)), "DeleteRequest = {r:?}");
    let list = f.node(dir.path()).list_requests();
    assert!(
        list.is_empty(),
        "released request still there after a restart: {list:?}"
    );
}

/// The selection file and requests both apply on one node.
#[tokio::test(flavor = "multi_thread")]
async fn requests_with_selection() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    set_selection(
        &d,
        pieces_sel(Pieces {
            include: vec!["config.json".into()],
            ..Pieces::default()
        }),
    );
    d.put_request(range_request("r", "w.bin", vec![br(90, 10)]))
        .expect("PutRequest");
    let n = f.reconcile(&d).await;
    assert_eq!(n, 3, "fetched {n} segments, want 3"); // config.json's 2, and w.bin's last
    ready(&d, "r");
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_PARTIAL,
        "status = {ms:?}, want the selection and request both held"
    );
}

/// WaitRequest returns once the request is ready, and a request whose
/// range is past the end of its file is invalid and does not stop the rest
/// of the model.
#[tokio::test(flavor = "multi_thread")]
async fn wait_request_and_invalid() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    d.put_request(rank_request("good", 0, 10))
        .expect("PutRequest");
    d.put_request(rank_request("bad", 95, 10))
        .expect("PutRequest");
    let dd = d.clone();
    let done = tokio::spawn(async move {
        dd.wait_request(&deadline(Duration::from_secs(10)), "good")
            .await
            .unwrap_or_default()
    });
    f.reconcile(&d).await;
    let st = done.await.expect("join");
    assert_eq!(
        st.state, STATE_READY,
        "WaitRequest: state {}, want ready",
        st.state
    );
    let st = d.request_status("bad").unwrap_or_default();
    assert!(
        st.state == STATE_INVALID && !st.error.is_empty(),
        "bad request: {st:?}, want invalid with a reason"
    );
    let st = d
        .wait_request(&deadline(Duration::from_secs(1)), "bad")
        .await
        .unwrap_or_default();
    assert_eq!(
        st.state, STATE_INVALID,
        "WaitRequest(bad) = {}, want invalid at once",
        st.state
    );
}

/// Go's `wantsFor`.
fn wants_for(names: &[&str]) -> Vec<Want> {
    names
        .iter()
        .map(|n| Want {
            model: Model {
                name: n.to_string(),
                revision: "r1".into(),
                ..Model::default()
            },
            ..Want::default()
        })
        .collect()
}

/// Higher-priority requests' models are reconciled first.
#[test]
fn test_sort_by_priority() {
    let mut ws = wants_for(&["a", "b", "c"]);
    sort_by_priority(
        &mut ws,
        &HashMap::from([("c@r1".to_string(), 5), ("b@r1".to_string(), 1)]),
    );
    let got: String = ws.iter().map(|w| w.model.name.as_str()).collect();
    assert_eq!(got, "cba", "order = {got}, want cba");
}

/// Sends method path with body to ts, and decodes a RequestStatus from
/// the answer (the zero one if it is not one).
async fn local_do(url: &str, method: &str, path: &str, body: &str) -> (u16, RequestStatus) {
    let resp = client()
        .request(
            reqwest::Method::from_bytes(method.as_bytes()).expect("method"),
            format!("{url}{path}"),
        )
        .body(body.to_string())
        .send()
        .await
        .expect("request");
    let code = resp.status().as_u16();
    let b = resp.bytes().await.unwrap_or_default();
    (code, serde_json::from_slice(&b).unwrap_or_default())
}

/// The local API end to end: put, read, wait, release.
#[tokio::test(flavor = "multi_thread")]
async fn local_api() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    let ts = serve(server::new_local(d.clone())).await;
    let url = ts.url.clone();
    let body = format!(
        r#"{{"model":"glm","include":["config.json"],"ranges":[{{"path":"w.bin","ranges":[{{"offset":0,"length":20,"xxh64":"{}"}}]}}],"priority":3}}"#,
        xxh64::format(xxh64::sum64(&f.w_bin[..20]))
    );
    let (code, st) = local_do(&url, "PUT", "/requests/rank0", &body).await;
    assert!(
        code == 200 && st.request.pieces.revision == "r1" && st.request.priority == 3,
        "PUT = {code} {st:?}"
    );
    let (code, _) = local_do(&url, "PUT", "/requests/rank0", r#"{"model":"nope"}"#).await;
    assert_eq!(code, 400, "PUT unknown model = {code}, want 400");
    let (code, _) = local_do(
        &url,
        "PUT",
        "/requests/rank0",
        r#"{"model":"glm","bogus":1}"#,
    )
    .await;
    assert_eq!(code, 400, "PUT unknown field = {code}, want 400");
    let (code, st) = local_do(&url, "GET", "/requests/rank0?wait=50ms", "").await;
    assert!(
        code == 504 && st.state != STATE_READY,
        "wait before fetching = {code} {}, want 504",
        st.state
    );
    let dd = d.clone();
    tokio::spawn(async move {
        let _ = dd.reconcile(&bg()).await;
    });
    let (code, st) = local_do(&url, "GET", "/requests/rank0?wait=10s", "").await;
    assert!(
        code == 200 && st.state == STATE_READY && !st.dir.is_empty(),
        "wait = {code} {st:?}, want 200 ready"
    );
    let got = std::fs::read(Path::new(&st.dir).join("w.bin")).unwrap_or_default();
    assert!(
        got.len() >= 20 && got[..20] == f.w_bin[..20],
        "piece not at its offset in dir"
    );
    let (code, _) = local_do(&url, "DELETE", "/requests/rank0", "").await;
    assert_eq!(code, 204, "DELETE = {code}");
    let (code, _) = local_do(&url, "GET", "/requests/rank0", "").await;
    assert_eq!(code, 404, "GET released = {code}, want 404");
}

/// GET /catalog lists every catalog entry's name, revision and source, so
/// a consumer can map a source it knows to the catalog's name for it.
#[tokio::test(flavor = "multi_thread")]
async fn local_api_catalog() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    d.set_catalog(crate::catalog::Catalog {
        models: vec![
            f.model.clone(),
            Model {
                name: "glm-hf".into(),
                revision: "main".into(),
                source: Source {
                    kind: SourceType::HuggingFace,
                    repo: "org/glm".into(),
                    ..Source::default()
                },
                ..Model::default()
            },
        ],
    });
    let ts = serve(server::new_local(d.clone())).await;
    let resp = client()
        .get(format!("{}/catalog", ts.url))
        .send()
        .await
        .expect("GET");
    let code = resp.status().as_u16();
    #[derive(serde::Deserialize)]
    struct Got {
        models: Vec<CatalogModel>,
    }
    let got: Result<Got, _> = serde_json::from_slice(&resp.bytes().await.unwrap_or_default());
    let got = match got {
        Ok(g) if code == 200 => g,
        r => panic!("GET /catalog = {code}, {:?}", r.err()),
    };
    let want = vec![
        CatalogModel {
            name: "glm".into(),
            revision: "r1".into(),
            source: CatalogSource {
                kind: "http".into(),
                url: "http://unused.invalid".into(),
                ..CatalogSource::default()
            },
        },
        CatalogModel {
            name: "glm-hf".into(),
            revision: "main".into(),
            source: CatalogSource {
                kind: "huggingface".into(),
                repo: "org/glm".into(),
                ..CatalogSource::default()
            },
        },
    ];
    assert_eq!(got.models, want, "GET /catalog");
}

/// Trailing content after the JSON object, or a body over the limit, is
/// refused.
#[tokio::test(flavor = "multi_thread")]
async fn local_api_body() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let ts = serve(server::new_local(f.node(dir.path()))).await;
    let huge = format!(r#"{{"model":"glm"}}{}"#, " ".repeat(17 << 20));
    let mut errs = Vec::new();
    for (name, body) in [
        ("trailing", r#"{"model":"glm"} not json"#.to_string()),
        ("two", r#"{"model":"glm"}{"model":"glm"}"#.to_string()),
        ("huge", huge),
    ] {
        let (code, _) = local_do(&ts.url, "PUT", "/requests/r", &body).await;
        if code != 400 {
            errs.push(format!("{name}: PUT = {code}, want 400"));
        }
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
}

/// A request whose checksum is wrong does not stop another request for a
/// different file of the same model.
#[tokio::test(flavor = "multi_thread")]
async fn bad_checksum_does_not_block_other_files() {
    let _c = chunk1();
    // Through a pull-through root, so the manifest has no segment hashes
    // and the checksum applies. a.bin, the bad one, comes first.
    let content = pattern(40, b'q');
    let z = pattern(10, b'z');
    let pf = PullFleet::new(&[("a.bin", &content), ("z.bin", &z)], None).await;
    let rd = temp_dir();
    let (reg, _) = request::Registry::open(rd.path()).expect("open requests");
    let (peer, _) = pf.peer_with(Selection::default(), |c| c.requests = Some(reg));
    peer.put_request(range_request(
        "bad",
        "a.bin",
        vec![brx(0, 10, "0123456789abcdef")],
    ))
    .expect("PutRequest");
    peer.put_request(Request {
        name: "good".into(),
        pieces: Pieces {
            model: "glm".into(),
            include: vec!["z.bin".into()],
            ..Pieces::default()
        },
        ..Request::default()
    })
    .expect("PutRequest");
    assert!(
        peer.reconcile(&bg()).await.is_err(),
        "Reconcile = nil with a bad checksum"
    );
    let st = peer.request_status("good").unwrap_or_default();
    assert_eq!(
        st.state, STATE_READY,
        "good request: {} {}/{}, want ready despite the bad one",
        st.state, st.bytes_done, st.bytes_total
    );
}

/// A request's checksums still apply when the selection wants the whole
/// model.
#[tokio::test(flavor = "multi_thread")]
async fn request_checks_with_whole_selection() {
    let _c = chunk1();
    let content = pattern(40, b'h');
    let pf = PullFleet::new(&[("a.bin", &content)], None).await;
    pf.origin.set_digest(|_, _| String::new()); // no whole-file digest
    let rd = temp_dir();
    let (reg, _) = request::Registry::open(rd.path()).expect("open requests");
    let (peer, _) = pf.peer_with(all_selection(), |c| c.requests = Some(reg));
    let good = xxh64::format(xxh64::sum64(&content[10..20]));
    peer.put_request(range_request("r", "a.bin", vec![brx(10, 10, &good)]))
        .expect("PutRequest");
    for _ in 0..2 {
        peer.reconcile(&bg()).await.expect("Reconcile");
    }
    let st = peer.request_status("r").unwrap_or_default();
    assert_eq!(
        st.state, STATE_READY,
        "request: {}, want ready (its checksum was checked)",
        st.state
    );
}

/// A wait sees a request become ready even when no status changes (another
/// model's transfer can hold the status), and a timed-out wait reports the
/// status as it is then.
#[tokio::test(flavor = "multi_thread")]
async fn wait_sees_state_without_status_change() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    d.put_request(rank_request("r", 0, 10)).expect("PutRequest");
    d.reconcile(&bg()).await.expect("Reconcile");
    d.put_request(rank_request("r", 50, 10))
        .expect("PutRequest"); // not held yet
    let dd = d.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = dd.delete_request("r");
    });
    let st = d.wait_request(&deadline(Duration::from_secs(2)), "r").await;
    assert!(
        st.is_none(),
        "WaitRequest still reports a request released while it waited"
    );
}

/// A request made while a pass is running for its model is reconciled
/// when that pass ends, without waiting for the next tick; passes do not
/// wake each other without end.
#[tokio::test(flavor = "multi_thread")]
async fn kick_during_pass() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    let cancel = CancellationToken::new();
    let _stop = cancel.clone().drop_guard();
    let passes = Arc::new(AtomicI32::new(0));
    let p = passes.clone();
    d.set_on_pass(move || {
        p.fetch_add(1, Ordering::SeqCst);
    });
    let dd = d.clone();
    let c = cancel.clone();
    tokio::spawn(async move { dd.run(c, Duration::from_secs(3600), |_| {}).await });
    d.put_request(rank_request("r", 0, 10)).expect("PutRequest");
    let wctx = deadline(Duration::from_secs(5));
    let st = d.wait_request(&wctx, "r").await.unwrap_or_default();
    assert_eq!(st.state, STATE_READY, "first request: {}", st.state);
    d.put_request(rank_request("r", 50, 30))
        .expect("PutRequest");
    let st = d.wait_request(&wctx, "r").await.unwrap_or_default();
    assert_eq!(
        st.state, STATE_READY,
        "replaced request: {}, want ready before the hourly tick",
        st.state
    );
    let n = passes.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let extra = passes.load(Ordering::SeqCst) - n;
    assert!(
        extra <= 1,
        "{extra} more passes with nothing changed: passes wake each other"
    );
}

/// A bad checksum on one range of a file does not stop another request's
/// range of the same file: the root's 422 is about the range, not the
/// root, so the peer still fetches other segments from it.
#[tokio::test(flavor = "multi_thread")]
async fn bad_checksum_same_file_does_not_block() {
    let _c = chunk1();
    let content = pattern(40, b's');
    let pf = PullFleet::new(&[("a.bin", &content)], None).await;
    let rd = temp_dir();
    let (reg, _) = request::Registry::open(rd.path()).expect("open requests");
    let (peer, _) = pf.peer_with(Selection::default(), |c| {
        c.max_concurrent_transfers = 1;
        c.requests = Some(reg);
    });
    let put = |name: &str, off: i64, sum: &str| {
        peer.put_request(range_request(name, "a.bin", vec![brx(off, 10, sum)]))
            .expect("PutRequest");
    };
    put("bad", 0, "0123456789abcdef");
    put("good", 20, &xxh64::format(xxh64::sum64(&content[20..30])));
    assert!(
        peer.reconcile(&bg()).await.is_err(),
        "Reconcile = nil with a bad checksum"
    );
    let st = peer.request_status("good").unwrap_or_default();
    assert_eq!(
        st.state, STATE_READY,
        "good request: {} {}/{} ({}), want ready",
        st.state, st.bytes_done, st.bytes_total, st.error
    );
    assert!(
        st.error.is_empty(),
        "ready request carries an error: {}",
        st.error
    );
}

/// An invalid request does not stop a selection that wants the model
/// whole, nor a good request.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_request_with_whole_selection() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    set_selection(&d, wanted(&["glm"]));
    d.put_request(rank_request("bad", 95, 10))
        .expect("PutRequest");
    d.put_request(rank_request("good", 0, 10))
        .expect("PutRequest");
    let n = f.reconcile(&d).await;
    assert_eq!(n, 12, "fetched {n} segments, want the whole model's 12"); // all of w.bin and config.json
    ready(&d, "good");
    let st = d.request_status("bad").unwrap_or_default();
    assert_eq!(
        st.state, STATE_INVALID,
        "bad request: {}, want invalid",
        st.state
    );
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "status = {ms:?}, want the whole model ready"
    );
}

/// A root admits queued pull-through fetches by the priority the asking
/// node sends, highest first.
#[tokio::test(flavor = "multi_thread")]
async fn pull_through_priority() {
    let _c = chunk1();
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let content = pattern(40, b'p');
    // Go sets the root's pull limiter to one slot; here the root is made
    // with one pull worker, which gives it that limiter.
    let pf = PullFleet::with(&[("a.bin", &content)], None, |_| {}, |c| c.pull_workers = 1).await;
    let o = order.clone();
    pf.origin.set_on_range(move |_, rng| {
        lock(&o).push(rng);
        Box::pin(async {})
    });
    let ctx = Ctx::new(bg());
    pf.root.manifest(&ctx, "glm", "r1").await.expect("Manifest");
    pf.root.pull_limit.acquire(&ctx, 0).await.expect("acquire"); // every slot busy
    let mut tasks = Vec::new();
    for (idx, (start, prio)) in [(0, "0"), (20, "10")].into_iter().enumerate() {
        let url = format!("{}/blob/glm/r1/a.bin", pf.root_ts.url);
        tasks.push(tokio::spawn(async move {
            let _ = client()
                .get(url)
                .header("Range", format!("bytes={}-{}", start, start + 9))
                .header(HEADER_PRIORITY, prio)
                .send()
                .await;
        }));
        let want_waiters = idx + 1;
        assert!(
            eventually(Duration::from_secs(5), || {
                pf.root.pull_limit.waiting_count() == want_waiters
            })
            .await,
            "timed out waiting for {want_waiters} pull waiters to queue"
        );
    }
    pf.root.pull_limit.release();
    for t in tasks {
        t.await.expect("join");
    }
    let order = lock(&order).clone();
    assert!(
        order.len() == 2 && order[0] == "bytes=20-29",
        "origin fetches in order {order:?}, want the priority-10 range first"
    );
}

/// Deleting a request removes its cached `ResolvedNeed` from `Daemon::needs`.
#[tokio::test(flavor = "multi_thread")]
async fn delete_request_evicts_cached_need() {
    let _c = chunk1();
    let content = pattern(20, b'd');
    let (_dir, st) = temp_store();
    let _mf = seed_files(&st, "glm", 10, &[("a.bin", &content)]);
    let req_dir = temp_dir();
    let (reqs, _) = request::Registry::open(req_dir.path()).expect("open");
    let mut c = config(
        "n1",
        &["peer"],
        &st,
        vec![unused_model("glm")],
        Selection::default(),
        static_peers(&[]),
    );
    c.requests = Some(reqs);
    let d = Daemon::new(c);
    d.put_request(Request {
        name: "ephemeral".into(),
        pieces: Pieces {
            model: "glm".into(),
            include: vec!["a.bin".into()],
            ..Pieces::default()
        },
        ..Request::default()
    })
    .expect("put_request");
    assert!(lock(&d.needs).contains_key("ephemeral"));
    assert!(d.delete_request("ephemeral").expect("delete"));
    assert!(
        !lock(&d.needs).contains_key("ephemeral"),
        "delete_request leaked entry in Daemon::needs"
    );
}

/// Go's `priorityNode`: a peer that wants all of glm@r1 by its selection,
/// from a root that lists big.bin (`segments` segments of 10 bytes) before
/// config.json and holds each of big.bin's blob requests for delay.
/// `served` lists the file of each blob request the root answered, in
/// order.
struct PriorityNode {
    d: Arc<Daemon>,
    paths: Arc<Mutex<Vec<String>>>,
    _root: TestServer,
    _dirs: [tempfile::TempDir; 2],
}

impl PriorityNode {
    async fn new(segments: usize, delay: Duration) -> PriorityNode {
        let (big, config_json) = (pattern(10 * segments, b'b'), pattern(15, b'c'));
        let (rd, root_store) = temp_store();
        seed_files(
            &root_store,
            "glm",
            10,
            &[("big.bin", &big), ("config.json", &config_json)],
        );
        let srv = store_server(&root_store, "nas", &["root"]);
        let paths: Arc<Mutex<Vec<String>>> = Arc::default();
        let ps = paths.clone();
        let root = serve(handler(move |req| {
            let (srv, ps) = (srv.clone(), ps.clone());
            Box::pin(async move {
                if let Some(p) = req.uri.path().strip_prefix("/blob/glm/r1/") {
                    let p = p.to_string();
                    if p == "big.bin" {
                        tokio::time::sleep(delay).await;
                    }
                    lock(&ps).push(p);
                }
                srv.serve_http(req).await
            })
        }))
        .await;

        let (dir, st) = temp_store();
        let (reqs, _) =
            request::Registry::open(dir.path().join("requests")).expect("open requests");
        let mut c = config(
            "spark",
            &["peer"],
            &st,
            vec![unused_model("glm")],
            all_selection(),
            static_peers(&[&root.addr]),
        );
        c.requests = Some(reqs);
        c.max_concurrent_transfers = 2;
        PriorityNode {
            d: Daemon::new(c),
            paths,
            _root: root,
            _dirs: [rd, dir],
        }
    }

    fn served(&self) -> Vec<String> {
        lock(&self.paths).clone()
    }
}

/// Go's `configRequest`.
fn config_request() -> Request {
    Request {
        name: "meta".into(),
        priority: 10,
        pieces: Pieces {
            model: "glm".into(),
            include: vec!["config.json".into()],
            ..Pieces::default()
        },
        ..Request::default()
    }
}

/// The files a request needs come before the rest of a model the
/// selection wants, whatever the manifest's order (#59).
#[tokio::test(flavor = "multi_thread")]
async fn request_files_before_selection() {
    let _c = chunk1();
    let n = PriorityNode::new(20, Duration::ZERO).await;
    n.d.put_request(config_request()).expect("PutRequest");
    n.d.reconcile(&bg()).await.expect("Reconcile");
    let got = n.served();
    assert!(
        got.len() == 22 && got[0] == "config.json" && got[1] == "config.json",
        "root served {got:?}, want config.json's 2 segments first"
    );
}

/// A request made while the selection's download of the model is under
/// way takes the next free transfer slot, rather than waiting for the
/// files queued before it (#59).
#[tokio::test(flavor = "multi_thread")]
async fn request_during_pass_takes_next_slot() {
    let _c = chunk1();
    let n = PriorityNode::new(100, Duration::from_millis(20)).await;
    let cancel = CancellationToken::new();
    let dd = n.d.clone();
    let c = cancel.clone();
    let ran = tokio::spawn(async move { dd.run(c, Duration::from_secs(3600), |_| {}).await });
    while n.served().is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await; // big.bin under way
    }
    n.d.put_request(config_request()).expect("PutRequest");
    let st =
        n.d.wait_request(&deadline(Duration::from_secs(5)), "meta")
            .await
            .unwrap_or_default();
    let got = n.served();
    cancel.cancel();
    ran.await.expect("join");
    assert_eq!(
        st.state, STATE_READY,
        "request: {} ({}), want ready",
        st.state, st.error
    );
    assert!(
        got.len() < 100,
        "request ready only after all {} of big.bin's segments: {got:?}",
        got.len().saturating_sub(2)
    );
}

/// An active `wait_request` keeps a short-TTL leased request alive past its
/// original expiry, and stops extending once the waiter leaves.
#[tokio::test(flavor = "multi_thread")]
async fn wait_request_extends_lease_while_waiting() {
    let _c = chunk1();
    let f = RequestFleet::new().await;
    let dir = temp_dir();
    let d = f.node(dir.path());
    let mut req = rank_request("leased", 0, 10);
    req.ttl_seconds = 1;
    d.put_request(req).expect("PutRequest");

    let wait_cancel = CancellationToken::new();
    let dd = d.clone();
    let wc = wait_cancel.clone();
    let waiter = tokio::spawn(async move { dd.wait_request(&wc, "leased").await });

    // Sleep past the initial 1s TTL while pruning repeatedly; the active waiter must keep it alive.
    for _ in 0..7 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            d.prune_expired_requests(),
            0,
            "active waiter's leased request was pruned"
        );
    }

    wait_cancel.cancel();
    let st = waiter.await.expect("join waiter");
    assert!(
        st.is_some(),
        "request disappeared while wait_request was active"
    );

    // Once no waiter is polling, the lease expires and prunes normally.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        d.prune_expired_requests(),
        1,
        "lease should expire once waiter stops"
    );
    assert!(d.request_status("leased").is_none());
}
