//! Port of `relay_test.go`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::Daemon;
use super::testutil::*;
use crate::catalog::Selection;
use crate::discovery::{Link, Peer};
use crate::server::gohttp::Handler;
use crate::server::{HEADER_RANGE_XXH64, HEADER_RELAYED, STATE_READY};
use crate::store::{Manifest, RevisionState, Store, TRUST_ORIGIN};

fn bg() -> CancellationToken {
    CancellationToken::new()
}

/// Go's `holderNode`: serves st as node id and counts the blob requests it
/// gets directly and through a relay (`X-Relayed`).
struct HolderNode {
    ts: TestServer,
    direct: Arc<AtomicI32>,
    relayed: Arc<AtomicI32>,
}

impl HolderNode {
    async fn new(st: &Store, id: &str) -> HolderNode {
        let srv = store_server(st, id, &["peer"]);
        let (direct, relayed) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
        let (d, r) = (direct.clone(), relayed.clone());
        let ts = serve(handler(move |req| {
            if req.uri.path().starts_with("/blob/") {
                if req.header(HEADER_RELAYED).is_empty() {
                    d.fetch_add(1, Ordering::SeqCst);
                } else {
                    r.fetch_add(1, Ordering::SeqCst);
                }
            }
            pass(&srv, req)
        }))
        .await;
        HolderNode {
            ts,
            direct,
            relayed,
        }
    }

    fn addr(&self) -> &str {
        &self.ts.addr
    }
}

/// A wrapper of a relay node's handler (Go's `wrap`).
type Wrap = Box<dyn FnOnce(Arc<dyn Handler>) -> Arc<dyn Handler>>;

/// Go's `relayNode`: runs a daemon with an empty store that relays for
/// addrs, and serves its HTTP API through wrap, if set.
async fn relay_node(
    id: &str,
    addrs: &[&str],
    max_transfers: i64,
    wrap: Option<Wrap>,
) -> (TestServer, Store, tempfile::TempDir) {
    let (dir, st) = temp_store();
    let mut c = config(
        id,
        &["peer"],
        &st,
        Vec::new(),
        Selection::default(),
        static_peers(&[]),
    );
    c.relay_for = addrs.iter().map(|a| a.to_string()).collect();
    c.max_concurrent_transfers = max_transfers;
    let d = Daemon::new(c);
    let mut h = daemon_server(&st, &d, false, true);
    if let Some(w) = wrap {
        h = w(h);
    }
    (serve(h).await, st, dir)
}

/// Go's `relayAsker`.
fn relay_asker(peers: Vec<Peer>, max_transfers: i64) -> (Arc<Daemon>, Store, tempfile::TempDir) {
    let (dir, st) = temp_store();
    let mut c = config(
        "spark-1",
        &["peer"],
        &st,
        vec![unused_model("glm")],
        all_selection(),
        Arc::new(LinkedPeers(peers)),
    );
    c.max_concurrent_transfers = max_transfers;
    (Daemon::new(c), st, dir)
}

fn peer(addr: &str, link: Link) -> Peer {
    Peer {
        addr: addr.to_string(),
        link,
    }
}

/// Go's `checkFile`.
fn check_file(st: &Store, want: &[u8]) {
    let got = std::fs::read(st.file_path("glm", "r1", "w.bin")).expect("read");
    assert!(got == want, "file content mismatch");
}

/// Go's `stripSegmentHashes`: rewrites m in st with no segment hashes, as
/// a root that publishes for pull-through does, keeping the segments held
/// with their sha256 recorded, as origin.
fn strip_segment_hashes(st: &Store, m: &Manifest) -> Manifest {
    let mut lazy = Manifest {
        model: m.model.clone(),
        revision: m.revision.clone(),
        ..Manifest::default()
    };
    let mut sums = Vec::new();
    for fm in &m.files {
        let mut fm = fm.clone();
        sums.push(std::mem::take(&mut fm.segment_sha256));
        lazy.files.push(fm);
    }
    st.save_manifest(&lazy).expect("save manifest");
    let ls = RevisionState::new(&lazy);
    for (fm, sums) in lazy.files.iter().zip(&sums) {
        for (i, sum) in sums.iter().enumerate() {
            ls.mark_segment(fm, i, sum, TRUST_ORIGIN);
        }
    }
    st.save_state(&ls).expect("save state");
    lazy
}

/// The layout of kindlingai/model-loader#48: S holds the model and is
/// reached only over the slow LAN; R relays for S. A serving box copies
/// every segment through R, not from S directly, and R stores none of it.
/// That holds for a manifest with segment hashes and one without, whose
/// segments the asker checks against the sha256 S claims through R.
async fn relay_serves_holder_segments(hashed: bool) {
    let _c = chunk1();
    let content = pattern(60, b'r'); // six segments of 10
    let (_sd, s_store) = temp_store();
    let m = seed_files(&s_store, "glm", 10, &[("w.bin", &content)]);
    if !hashed {
        strip_segment_hashes(&s_store, &m);
    }
    let s = HolderNode::new(&s_store, "nas").await;
    let (r, r_store, _rd) = relay_node("relay", &[s.addr()], 0, None).await;

    let (d, st, _dd) = relay_asker(
        vec![peer(s.addr(), Link::Other), peer(&r.addr, Link::Preferred)],
        2,
    );
    d.reconcile(&bg()).await.expect("Reconcile");
    let ms = d.status().models;
    assert!(
        ms.len() == 1 && ms[0].state == STATE_READY,
        "status = {ms:?}, want ready"
    );
    check_file(&st, &content);
    let n = s.direct.load(Ordering::SeqCst);
    assert_eq!(n, 0, "S served {n} blob requests directly, want 0");
    assert_ne!(
        s.relayed.load(Ordering::SeqCst),
        0,
        "S served nothing through the relay"
    );
    assert!(
        r_store.load_manifest("glm", "r1").is_err(),
        "relay saved a manifest; it should hold nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn relay_serves_holder_segments_hashed() {
    relay_serves_holder_segments(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relay_serves_holder_segments_claimed() {
    relay_serves_holder_segments(false).await;
}

/// A holder this node reaches at a preferred address goes before a relay:
/// the box copies from it directly.
#[tokio::test(flavor = "multi_thread")]
async fn relay_ranks_after_preferred_holder() {
    let _c = chunk1();
    let content = pattern(40, b'p');
    let (_sd, s_store) = temp_store();
    seed_files(&s_store, "glm", 10, &[("w.bin", &content)]);
    let s = HolderNode::new(&s_store, "nas").await;
    let (r, _rs, _rd) = relay_node("relay", &[s.addr()], 0, None).await;
    let (d, st, _dd) = relay_asker(
        vec![
            peer(s.addr(), Link::Preferred),
            peer(&r.addr, Link::Preferred),
        ],
        2,
    );
    d.reconcile(&bg()).await.expect("Reconcile");
    check_file(&st, &content);
    let n = s.relayed.load(Ordering::SeqCst);
    assert_eq!(n, 0, "S served {n} blob requests through the relay, want 0");
}

/// A holder named in -peers, so of unknown link, that the relay relays for
/// ranks after the relay too: the relay's operator said it reaches that
/// node on a better path.
#[tokio::test(flavor = "multi_thread")]
async fn relay_ranks_before_relayed_holder_of_unknown_link() {
    let _c = chunk1();
    let content = pattern(40, b'u');
    let (_sd, s_store) = temp_store();
    seed_files(&s_store, "glm", 10, &[("w.bin", &content)]);
    let s = HolderNode::new(&s_store, "nas").await;
    let (r, _rs, _rd) = relay_node("relay", &[s.addr()], 0, None).await;
    let (d, st, _dd) = relay_asker(vec![Peer::new(s.addr()), Peer::new(&r.addr)], 2);
    d.reconcile(&bg()).await.expect("Reconcile");
    check_file(&st, &content);
    let n = s.direct.load(Ordering::SeqCst);
    assert_eq!(n, 0, "S served {n} blob requests directly, want 0");
}

/// A relay that fails mid-copy drops out for the rest of the file: the
/// rest comes from S directly.
#[tokio::test(flavor = "multi_thread")]
async fn relay_fails_over() {
    let _c = chunk1();
    let content = pattern(60, b'f');
    let (_sd, s_store) = temp_store();
    seed_files(&s_store, "glm", 10, &[("w.bin", &content)]);
    let s = HolderNode::new(&s_store, "nas").await;
    let relay_blobs = Arc::new(AtomicI32::new(0));
    let rb = relay_blobs.clone();
    let wrap: Wrap = Box::new(move |h: Arc<dyn Handler>| {
        handler(move |req| {
            if req.uri.path().starts_with("/blob/") {
                rb.fetch_add(1, Ordering::SeqCst);
                return Box::pin(async { cut_off(206, 10, b"abc".to_vec()) });
            }
            pass(&h, req)
        })
    });
    let (r, _rs, _rd) = relay_node("relay", &[s.addr()], 0, Some(wrap)).await;
    let (d, st, _dd) = relay_asker(
        vec![peer(s.addr(), Link::Other), peer(&r.addr, Link::Preferred)],
        1,
    );
    d.reconcile(&bg()).await.expect("Reconcile");
    check_file(&st, &content);
    // FetchFile runs two transfers per slot, so two may be in flight to
    // the relay before it is marked dead; none start after.
    let n = relay_blobs.load(Ordering::SeqCst);
    assert!(
        (1..=2).contains(&n),
        "relay got {n} blob requests, want 1 or 2 (dropped after it failed)"
    );
    let n = s.direct.load(Ordering::SeqCst);
    assert_eq!(n, 6, "S served {n} blob requests directly, want 6");
}

/// A relayed transfer holds one of the relay's -max-concurrent-transfers
/// slots: with one, the holder never sees two relayed requests at once.
#[tokio::test(flavor = "multi_thread")]
async fn relay_holds_transfer_slot() {
    let _c = chunk1();
    let content = pattern(40, b's');
    let (_sd, s_store) = temp_store();
    seed_files(&s_store, "glm", 10, &[("w.bin", &content)]);
    let s_srv = store_server(&s_store, "nas", &["peer"]);
    let (inflight, peak) = (Arc::new(AtomicI32::new(0)), Arc::new(AtomicI32::new(0)));
    let (inf, pk) = (inflight.clone(), peak.clone());
    let s = serve(handler(move |req| {
        let (inf, pk, srv) = (inf.clone(), pk.clone(), s_srv.clone());
        Box::pin(async move {
            if req.uri.path().starts_with("/blob/") {
                let now = inf.fetch_add(1, Ordering::SeqCst) + 1;
                pk.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(30)).await;
                let r = srv.serve_http(req).await;
                inf.fetch_sub(1, Ordering::SeqCst);
                return r;
            }
            srv.serve_http(req).await
        })
    }))
    .await;
    let (r, _rs, _rd) = relay_node("relay", &[&s.addr], 1, None).await;

    let mut tasks = Vec::new();
    for i in 0..4usize {
        let (url, want) = (
            format!("{}/blob/glm/r1/w.bin", r.url),
            content[i * 10..i * 10 + 10].to_vec(),
        );
        tasks.push(tokio::spawn(async move {
            let resp = client()
                .get(url)
                .header("Range", format!("bytes={}-{}", i * 10, i * 10 + 9))
                .send()
                .await
                .expect("GET");
            let code = resp.status();
            let got = resp.bytes().await.unwrap_or_default();
            assert!(
                code.as_u16() == 206 && got[..] == want[..],
                "range {i}: {code} {got:?}"
            );
        }));
    }
    for t in tasks {
        t.await.expect("join");
    }
    let p = peak.load(Ordering::SeqCst);
    assert_eq!(
        p, 1,
        "{p} relayed transfers ran at once, want 1 (-max-concurrent-transfers)"
    );
}

/// A consumer checksum the holder's bytes fail is a 422 through the relay
/// too, so the asker keeps the relay for its other ranges.
#[tokio::test(flavor = "multi_thread")]
async fn relay_passes_check_failure() {
    let _c = chunk1();
    let s = serve(handler(|req| {
        let r = if !req.header(HEADER_RANGE_XXH64).is_empty() {
            crate::server::gohttp::Reply::error(
                "range offset 0 length 10: check failed",
                http::StatusCode::UNPROCESSABLE_ENTITY,
            )
        } else {
            crate::server::gohttp::Reply::not_found()
        };
        Box::pin(async move { r })
    }))
    .await;
    let (r, _rs, _rd) = relay_node("relay", &[&s.addr], 0, None).await;
    let resp = client()
        .get(format!("{}/blob/glm/r1/w.bin", r.url))
        .header("Range", "bytes=0-9")
        .header(HEADER_RANGE_XXH64, "0+10=0123456789abcdef")
        .send()
        .await
        .expect("GET");
    assert_eq!(
        resp.status().as_u16(),
        422,
        "relay = {}, want 422",
        resp.status()
    );
}

/// Two relays that relay for each other do not loop: a request from a
/// relay is answered from what the node holds, so a range neither holds is
/// a 416, and neither lists the other's relayed segments.
#[tokio::test(flavor = "multi_thread")]
async fn relay_does_not_chain() {
    let _c = chunk1();
    let content = pattern(20, b'c');
    let (_sd, s_store) = temp_store();
    seed_files(&s_store, "glm", 10, &[("w.bin", &content)]);
    let s = HolderNode::new(&s_store, "nas").await;

    // R2 relays for S; R1 relays for R2 only.
    let (r2, _r2s, _r2d) = relay_node("r2", &[s.addr()], 0, None).await;
    let (r1, _r1s, _r1d) = relay_node("r1", &[&r2.addr], 0, None).await;

    let resp = client()
        .get(format!("{}/blob/glm/r1/w.bin", r1.url))
        .send()
        .await
        .expect("GET");
    assert_eq!(
        resp.status().as_u16(),
        404,
        "R1 blob = {}, want 404: R2 must not relay a relayed request on",
        resp.status()
    );
    let n = s.relayed.load(Ordering::SeqCst) + s.direct.load(Ordering::SeqCst);
    assert_eq!(n, 0, "S served {n} blob requests, want 0");
    // R2 itself relays.
    let resp = client()
        .get(format!("{}/blob/glm/r1/w.bin", r2.url))
        .send()
        .await
        .expect("GET");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "R2 blob = {}, want 200",
        resp.status()
    );
}
