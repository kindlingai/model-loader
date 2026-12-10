//! Port of `daemon_test.go`.

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::testutil::*;
use super::{Daemon, lock};
use crate::server::gohttp::Reply;
use crate::server::{STATE_DOWNLOADING, STATE_ERROR, STATE_PENDING, STATE_READY};
use crate::store::{DEFAULT_SEGMENT_SIZE, Manifest, RevisionState};

/// Go's `newWANTestServer`: serves one file `a.bin` as a plain HTTP
/// source, a manifest.json at the root and the file at its path, with
/// Range support.
pub(super) async fn new_wan_test_server(content: &[u8]) -> TestServer {
    let content = content.to_vec();
    let manifest = serde_json::json!({"files": [
        {"path": "a.bin", "size": content.len(), "sha256": sha_hex(&content)}
    ]})
    .to_string();
    serve(handler(move |req| {
        let r = match req.uri.path() {
            "/manifest.json" => reply(200, manifest.clone()),
            "/a.bin" => serve_content(&req, &content),
            _ => Reply::not_found(),
        };
        Box::pin(async move { r })
    }))
    .await
}

fn bg() -> CancellationToken {
    CancellationToken::new()
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_wan_only_download_reaches_ready() {
    let _c = chunk1();
    let content = b"this is a model file fetched straight from WAN";
    let ts = new_wan_test_server(content).await;
    let m = wan_model("demo", &ts.url);
    let (_dir, st) = temp_store();
    let d = Daemon::new(config(
        "root-1",
        &["root"],
        &st,
        vec![m],
        all_selection(),
        static_peers(&[]),
    ));

    d.reconcile(&bg()).await.expect("Reconcile");

    let resp = d.status();
    assert_eq!(resp.models.len(), 1, "len(Models)");
    let ms = &resp.models[0];
    assert_eq!(ms.state, STATE_READY, "state (err: {})", ms.error);
    assert_eq!(
        (ms.bytes_done, ms.bytes_total),
        (content.len() as i64, content.len() as i64),
        "bytes"
    );
    let got = std::fs::read(st.file_path("demo", "r1", "a.bin")).expect("read");
    assert_eq!(got, content);
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_peer_only_pulls_from_peer() {
    let _c = chunk1();
    let content = b"already synced to one peer, waiting to be mirrored";
    let (_pd, peer_store) = temp_store();
    seed_peer_model(&peer_store, "demo", content);
    let ts = serve(store_server(&peer_store, "peer-1", &[])).await;

    let (_dir, st) = temp_store();
    let d = Daemon::new(config(
        "peer-2",
        &["peer"],
        &st,
        vec![unused_model("demo")],
        all_selection(),
        static_peers(&[&ts.addr]),
    ));
    d.reconcile(&bg()).await.expect("Reconcile");

    let resp = d.status();
    assert!(
        resp.models.len() == 1 && resp.models[0].state == STATE_READY,
        "status = {:?}, want one ready model",
        resp.models
    );
    let got = std::fs::read(st.file_path("demo", "r1", "a.bin")).expect("read");
    assert_eq!(got, content);
}

/// A model whose fetch failed (its source peer restarted) must retry on the
/// next tick even while another model's transfer is still running, rather
/// than sit in error until every other model finishes. See issue #5.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_run_retries_failed_model_while_another_is_busy() {
    let _c = chunk1();
    let content = b"served by a peer that restarts once";
    let (_pd, peer_store) = temp_store();
    seed_peer_model(&peer_store, "slow", content);
    seed_peer_model(&peer_store, "flaky", content);

    let peer_srv = store_server(&peer_store, "peer-1", &[]);
    let release = CancellationToken::new();
    let _release = release.clone().drop_guard();
    let flaky_calls = Arc::new(AtomicI32::new(0));
    let fc = flaky_calls.clone();
    let ts = serve(handler(move |req| {
        let path = req.uri.path().to_string();
        if path.starts_with("/blob/slow/") {
            // A long transfer that outlasts the test.
            let (release, gone) = (release.clone(), req.cancel.clone());
            return Box::pin(async move {
                tokio::select! {
                    _ = release.cancelled() => {}
                    _ = gone.cancelled() => {}
                }
                reply(200, "")
            });
        }
        if path.starts_with("/blob/flaky/") && fc.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
            return Box::pin(async { Reply::error("restarting", http::StatusCode::BAD_GATEWAY) });
        }
        pass(&peer_srv, req)
    }))
    .await;

    let (_dir, st) = temp_store();
    let d = Daemon::new(config(
        "peer-2",
        &["peer"],
        &st,
        vec![unused_model("slow"), unused_model("flaky")],
        all_selection(),
        static_peers(&[&ts.addr]),
    ));

    let cancel = CancellationToken::new();
    let run = {
        let (d, cancel) = (d.clone(), cancel.clone());
        tokio::spawn(async move { d.run(cancel, Duration::from_millis(10), |_| {}).await })
    };

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let states: std::collections::HashMap<String, String> = d
            .status()
            .models
            .into_iter()
            .map(|ms| (ms.model, ms.state))
            .collect();
        if states.get("flaky").map(String::as_str) == Some(STATE_READY) {
            assert_eq!(
                states.get("slow").map(String::as_str),
                Some(STATE_DOWNLOADING),
                "slow, want it still downloading"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "flaky never recovered: states {states:?}, {} blob requests",
            flaky_calls.load(Ordering::SeqCst)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        flaky_calls.load(Ordering::SeqCst) >= 2,
        "flaky blob requests = {}, want a failure and a retry",
        flaky_calls.load(Ordering::SeqCst)
    );
    cancel.cancel();
    drop(_release);
    run.await.expect("run");
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_peer_only_with_no_source_stays_pending() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let d = Daemon::new(config(
        "peer-1",
        &["peer"],
        &st,
        vec![unused_model("demo")],
        all_selection(),
        static_peers(&[]),
    ));
    d.reconcile(&bg())
        .await
        .expect("Reconcile should not fail hard when nobody has the model yet");
    let resp = d.status();
    assert!(
        resp.models.len() == 1 && resp.models[0].state == STATE_PENDING,
        "status = {:?}, want one pending model",
        resp.models
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_reloads_selection_file() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let sel_dir = temp_dir();
    let sel_path = sel_dir.path().join("node.yaml");
    let mut cfg = config(
        "peer-1",
        &["peer"],
        &st,
        vec![unused_model("demo")],
        Default::default(),
        static_peers(&[]),
    );
    cfg.selection_path = sel_path.to_string_lossy().into_owned();
    let d = Daemon::new(cfg);
    let reconcile = |want_models: usize| {
        let d = d.clone();
        async move {
            d.reconcile(&bg()).await.expect("Reconcile");
            let got = d.status().models;
            assert_eq!(got.len(), want_models, "status models = {got:?}");
        }
    };
    let write = |body: &str| std::fs::write(&sel_path, body).expect("write selection");

    reconcile(0).await; // missing file: empty selection, not an error.
    write("wanted: [demo]\n");
    reconcile(1).await;

    write("wanted: [\n");
    assert!(
        d.reconcile(&bg()).await.is_err(),
        "Reconcile with a malformed selection: want an error"
    );
    assert_eq!(
        d.status().models.len(),
        1,
        "malformed selection should keep the last good one"
    );

    write("wanted: []\n");
    reconcile(0).await; // deselected models drop out of /status.
}

#[tokio::test(flavor = "multi_thread")]
async fn daemon_already_complete_skips_transfer() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let content = b"already fully present locally";
    let mut manifest = Manifest {
        model: "demo".into(),
        revision: "r1".into(),
        files: vec![crate::store::FileManifest {
            path: "a.bin".into(),
            size: content.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    manifest
        .build_segment_hashes(|_| {
            Ok(crate::store::HashInput::Reader(Box::new(
                std::io::Cursor::new(content.to_vec()),
            )))
        })
        .expect("hashes");
    st.save_manifest(&manifest).expect("save manifest");
    let rs = RevisionState::new(&manifest);
    let mut fs = rs.file_state(&manifest.files[0]);
    fs.segments_done.iter_mut().for_each(|d| *d = true);
    fs.complete = true;
    rs.set_file_state(fs);
    st.save_state(&rs).expect("save state");

    // A Discoverer that always errors proves Reconcile never needed to
    // consult peers or WAN for an already-complete model.
    let d = Daemon::new(config(
        "peer-1",
        &["peer"],
        &st,
        vec![unused_model("demo")],
        all_selection(),
        Arc::new(ErrorDiscoverer),
    ));
    d.reconcile(&bg()).await.expect("Reconcile");
    let resp = d.status();
    assert!(
        resp.models.len() == 1 && resp.models[0].state == STATE_READY,
        "status = {:?}, want one ready model",
        resp.models
    );
}

/// Go's `newRangeWANServer`: serves content as `a.bin` from a plain HTTP
/// source whose manifest lists digest, recording each request's Range
/// header. serve answers the nth request for the file, counting from 1.
pub(super) async fn new_range_wan_server(
    content: &[u8],
    digest: &str,
    serve_nth: impl Fn(usize, &crate::server::gohttp::Request) -> Reply + Send + Sync + 'static,
) -> (TestServer, Arc<Mutex<Vec<String>>>) {
    let manifest = serde_json::json!({"files": [
        {"path": "a.bin", "size": content.len(), "sha256": digest}
    ]})
    .to_string();
    let ranges: Arc<Mutex<Vec<String>>> = Arc::default();
    let rg = ranges.clone();
    let ts = serve(handler(move |req| {
        let r = match req.uri.path() {
            "/manifest.json" => reply(200, manifest.clone()),
            "/a.bin" => {
                let n = {
                    let mut g = lock(&rg);
                    g.push(req.header("Range"));
                    g.len()
                };
                serve_nth(n, &req)
            }
            _ => Reply::not_found(),
        };
        Box::pin(async move { r })
    }))
    .await;
    (ts, ranges)
}

/// Go's `twoSegments`: content spanning two segments, so a download can be
/// cut off after the first one is saved.
pub(super) fn two_segments() -> Vec<u8> {
    (0..DEFAULT_SEGMENT_SIZE as usize + 1000)
        .map(|i| (i.wrapping_mul(7)) as u8)
        .collect()
}

/// A root cut off partway through a model has published its manifest
/// anyway, and once restarted asks the origin only for the segment it does
/// not hold.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_wan_resumes_cut_off_file() {
    let _c = chunk1();
    let content = Arc::new(two_segments());
    let seg = DEFAULT_SEGMENT_SIZE as usize;
    let first = format!("bytes=0-{}", seg - 1);
    let second = format!("bytes={seg}-{}", content.len() - 1);
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (c2, s2, cut2) = (content.clone(), second.clone(), cut.clone());
    let (ts, ranges) = new_range_wan_server(&content, &sha_hex(&content), move |_, req| {
        if req.header("Range") == s2
            && cut2
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return cut_off(200, 1000, c2[seg..seg + 100].to_vec()); // cut off partway through
        }
        serve_content(req, &c2)
    })
    .await;
    let m = wan_model("demo", &ts.url);
    let (_dir, st) = temp_store();
    let root = || {
        Daemon::new(config(
            "root-1",
            &["root"],
            &st,
            vec![m.clone()],
            all_selection(),
            static_peers(&[]),
        ))
    };

    let d = root();
    assert!(
        d.reconcile(&bg()).await.is_err(),
        "Reconcile after the cut-off: no error"
    );
    let ms = d.status().models[0].clone();
    assert!(
        ms.state == STATE_ERROR && ms.bytes_done == DEFAULT_SEGMENT_SIZE,
        "after the cut-off: {} with {} bytes, want error with the first segment",
        ms.state,
        ms.bytes_done
    );
    st.load_manifest("demo", "r1")
        .expect("manifest not published before the download is done");

    let d = root();
    d.reconcile(&bg()).await.expect("Reconcile");
    let ms = d.status().models[0].clone();
    assert_eq!(ms.state, STATE_READY, "state (err: {})", ms.error);
    let mut got = lock(&ranges).clone();
    got.sort();
    let mut want = vec![first, second.clone(), second];
    want.sort();
    assert_eq!(got, want, "Range headers");
    let file = std::fs::read(st.file_path("demo", "r1", "a.bin")).expect("read");
    assert!(
        file == *content,
        "a.bin does not match the origin's content"
    );
}

/// A pass that panics frees its busy key, so later ticks still run it
/// (review M1).
#[tokio::test]
async fn busy_key_freed_on_panic() {
    let busy: super::Busy = Default::default();
    super::lock(&busy).insert("m@r".into(), None);
    let held = super::BusyKey(busy.clone(), "m@r".into());
    let res = tokio::spawn(async move {
        let _held = held;
        panic!("reconcile");
    })
    .await;
    assert!(res.is_err_and(|e| e.is_panic()));
    assert!(super::lock(&busy).is_empty(), "busy key left after a panic");
}
