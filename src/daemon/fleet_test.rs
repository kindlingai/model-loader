//! Port of `fleet_test.go`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

use futures_util::future::BoxFuture;
use tokio_util::sync::CancellationToken;

use super::testutil::*;
use super::{Daemon, lock};
use crate::discovery::{self, Discoverer, Peer};
use crate::server::gohttp::Reply;
use crate::server::{self, ModelStatus, STATE_READY, StatusResponse};

fn bg() -> CancellationToken {
    CancellationToken::new()
}

/// The segments of one file are spread across three peers. A fourth node
/// builds the whole file from them, fetching different segments from
/// different peers at once, with no traffic to the root that also holds it.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_builds_file_from_segments_spread_across_peers() {
    let _c = chunk1();
    let content = pattern(60, b'x'); // six segments of 10
    let files: [(&str, &[u8]); 1] = [("w.bin", &content)];
    let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));

    let (_rd, root_store) = temp_store();
    let manifest = seed_files(&root_store, "glm", 10, &files);
    let root = FleetNode::new(&root_store, "nas", &inflight, &peak).await;

    let mut peers = Vec::new();
    let mut dirs = Vec::new();
    for (k, held) in [[0, 3], [1, 4], [2, 5]].iter().enumerate() {
        let (dir, st) = temp_store();
        seed_files(&st, "glm", 10, &files);
        hold_only(&st, &manifest, "w.bin", held);
        peers.push(FleetNode::new(&st, &format!("spark-{}", k + 1), &inflight, &peak).await);
        dirs.push(dir);
    }

    let (_sd, st) = temp_store();
    let mut c = config(
        "spark-4",
        &["peer"],
        &st,
        vec![unused_model("glm")],
        all_selection(),
        // The root is listed first: holders must still win.
        static_peers(&[
            root.addr(),
            peers[0].addr(),
            peers[1].addr(),
            peers[2].addr(),
        ]),
    );
    c.max_concurrent_transfers = 3;
    let d = Daemon::new(c);
    d.reconcile(&bg()).await.expect("Reconcile");
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "status = {ms:?}, want ready"
    );
    let got = std::fs::read(st.file_path("glm", "r1", "w.bin")).expect("read");
    assert!(got == content, "file content mismatch");
    let n = root.blobs.load(Ordering::SeqCst);
    assert_eq!(n, 0, "root served {n} blob requests, want 0");
    for (k, p) in peers.iter().enumerate() {
        let n = p.blobs.load(Ordering::SeqCst);
        assert_eq!(
            n,
            2,
            "peer {k} served {n} blob requests ({:?}), want 2 (only its own segments)",
            lock(&p.served)
        );
    }
    let p = peak.load(Ordering::SeqCst);
    assert!(
        p >= 2,
        "at most {p} segment transfers ran at once, want several in parallel"
    );
    assert!(
        p <= 3,
        "{p} segment transfers ran at once, above the limit of 3"
    );
}

/// A peer that held a segment goes away mid-copy: that segment fails over
/// to the next source for it, and the rest of the file still comes from
/// peers.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_segment_fails_over_when_holder_goes_away() {
    let _c = chunk1();
    let content = pattern(40, b'f');
    let files: [(&str, &[u8]); 1] = [("w.bin", &content)];
    let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));

    let (_ad, a_store) = temp_store();
    let manifest = seed_files(&a_store, "glm", 10, &files);
    let a = FleetNode::new(&a_store, "a", &inflight, &peak).await; // holds everything

    let (_bd, b_store) = temp_store();
    seed_files(&b_store, "glm", 10, &files);
    hold_only(&b_store, &manifest, "w.bin", &[0, 1, 2, 3]);
    let b_srv = store_server(&b_store, "b", &[]);
    let b_blobs = Arc::new(AtomicI32::new(0));
    let bb = b_blobs.clone();
    let b = serve(handler(move |req| {
        if req.uri.path().starts_with("/blob/") && bb.fetch_add(1, Ordering::SeqCst) + 1 == 1 {
            // Gone mid-copy: headers, then a cut connection.
            return Box::pin(async { cut_off(206, 10, b"abc".to_vec()) });
        }
        pass(&b_srv, req)
    }))
    .await;

    let (_sd, st) = temp_store();
    let mut c = config(
        "c",
        &["peer"],
        &st,
        vec![unused_model("glm")],
        all_selection(),
        static_peers(&[&b.addr, a.addr()]),
    );
    c.max_concurrent_transfers = 1;
    let d = Daemon::new(c);
    d.reconcile(&bg()).await.expect("Reconcile");
    let got = std::fs::read(st.file_path("glm", "r1", "w.bin")).expect("read");
    assert!(got == content, "file content mismatch");
}

/// A plain peer too old for /segments, whose /status reports the model
/// ready, still comes before a root that holds it.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_prefers_older_ready_peer_over_root() {
    let _c = chunk1();
    let content = pattern(30, b'o');
    let files: [(&str, &[u8]); 1] = [("w.bin", &content)];
    let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
    let (_rd, root_store) = temp_store();
    seed_files(&root_store, "glm", 10, &files);
    let root = FleetNode::new(&root_store, "nas", &inflight, &peak).await;

    let (_od, old_store) = temp_store();
    seed_files(&old_store, "glm", 10, &files);
    let old_srv: Arc<dyn server::gohttp::Handler> = Arc::new(server::Server::new(
        old_store.clone(),
        Arc::new(FakeStatus(StatusResponse {
            node_id: "old".into(),
            roles: vec!["peer".into()],
            models: vec![ModelStatus {
                model: "glm".into(),
                revision: "r1".into(),
                state: STATE_READY.into(),
                ..ModelStatus::default()
            }],
            ..StatusResponse::default()
        })),
    ));
    let old_blobs = Arc::new(AtomicI32::new(0));
    let ob = old_blobs.clone();
    let old = serve(handler(move |req| {
        let p = req.uri.path();
        if p.starts_with("/segments/") {
            return Box::pin(async { Reply::not_found() }); // too old to have it
        }
        if p.starts_with("/blob/") {
            ob.fetch_add(1, Ordering::SeqCst);
        }
        pass(&old_srv, req)
    }))
    .await;

    let (_sd, st) = temp_store();
    let d = Daemon::new(config(
        "new",
        &["peer"],
        &st,
        vec![unused_model("glm")],
        all_selection(),
        static_peers(&[root.addr(), &old.addr]),
    ));
    d.reconcile(&bg()).await.expect("Reconcile");
    let n = root.blobs.load(Ordering::SeqCst);
    assert_eq!(n, 0, "root served {n} blobs, want 0");
    let n = old_blobs.load(Ordering::SeqCst);
    assert_eq!(n, 3, "older peer served {n} blobs, want 3");
}

/// Go's `movingDiscoverer`: finds the peers at addrs[0] the first time it
/// is asked and those at addrs[1] after that, as a root rescheduled to a
/// new address.
struct MovingDiscoverer {
    calls: AtomicI32,
    addrs: [Vec<String>; 2],
}

impl Discoverer for MovingDiscoverer {
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, discovery::Error>> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst).min(1) as usize;
        let s = discovery::Static::new(self.addrs[n].clone());
        Box::pin(async move { s.peers(cancel).await })
    }
}

/// The root a peer copies from goes away mid-pass and comes back at a new
/// address. The files left in the pass come from the new one, not each
/// fail on the old address; the next pass fetches the file that failed
/// (#58).
#[tokio::test(flavor = "multi_thread")]
async fn daemon_rediscovers_when_root_moves_mid_pass() {
    let _c = chunk1();
    let (a_bin, b_bin) = (pattern(30, b'a'), pattern(30, b'b'));
    let files: [(&str, &[u8]); 2] = [("a.bin", &a_bin), ("b.bin", &b_bin)];
    let (_od, old_store) = temp_store();
    let manifest = seed_files(&old_store, "glm", 10, &files);
    let old_srv = store_server(&old_store, "nas", &["root"]);
    let old = serve(handler(move |req| {
        if req.uri.path().starts_with("/blob/") {
            return Box::pin(async { cut_off(206, 10, Vec::new()) }); // gone mid-copy
        }
        pass(&old_srv, req)
    }))
    .await;
    let (_nd, new_store) = temp_store();
    seed_files(&new_store, "glm", 10, &files);
    let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
    let moved = FleetNode::new(&new_store, "nas", &inflight, &peak).await;

    let (_sd, st) = temp_store();
    st.save_manifest(&manifest).expect("save manifest");
    let disc = Arc::new(MovingDiscoverer {
        calls: AtomicI32::new(0),
        addrs: [vec![old.addr.clone()], vec![moved.addr().to_string()]],
    });
    let d = Daemon::new(config(
        "spark-1",
        &["peer"],
        &st,
        vec![unused_model("glm")],
        all_selection(),
        disc,
    ));
    let err = d.reconcile(&bg()).await;
    assert!(
        err.as_ref().is_err_and(|e| e.to_string().contains("a.bin")),
        "Reconcile = {err:?}, want a.bin to fail"
    );
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].error.contains("a.bin"),
        "status = {ms:?}, want a.bin's failure"
    );
    let got = std::fs::read(st.file_path("glm", "r1", "b.bin"));
    assert!(
        got.as_ref().is_ok_and(|g| *g == b_bin),
        "b.bin = {got:?}: want it from the moved root in the same pass"
    );
    d.reconcile(&bg()).await.expect("second Reconcile");
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "status = {ms:?}, want ready"
    );
}
