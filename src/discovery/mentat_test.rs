//! Mentat discovery and record publication unit tests.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use reqwest::Method;
use tokio_util::sync::CancellationToken;

use super::*;

type Handler =
    Arc<dyn Fn(Method, String, Bytes) -> BoxFuture<'static, (u16, Vec<u8>)> + Send + Sync>;

/// A local HTTP/1.1 server (Go `httptest.Server`), closed on drop.
struct TestServer {
    url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(h: Handler) -> TestServer {
    let ln = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}", ln.local_addr().expect("local addr"));
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = ln.accept().await {
            let h = h.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let h = h.clone();
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_owned();
                        let body = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let (code, out) = h(method, path, body).await;
                        let mut resp = hyper::Response::new(Full::new(Bytes::from(out)));
                        *resp.status_mut() = StatusCode::from_u16(code).expect("status code");
                        Ok::<_, Infallible>(resp)
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    TestServer { url, task }
}

/// Serves `body` as mentatd's /status.
async fn fake_mentatd(status: u16, body: impl Into<String>) -> TestServer {
    let body = body.into();
    serve(Arc::new(move |_, path, _| {
        let body = body.clone();
        Box::pin(async move {
            if path != "/status" {
                return (404, b"404 page not found\n".to_vec());
            }
            (status, body.into_bytes())
        })
    }))
    .await
}

/// A Mentat for `url` whose probes connect to nothing, so each box is at its first candidate.
fn new_mentat(url: &str) -> Mentat {
    let mut m = Mentat::new(url, 7762, Vec::new()).expect("NewMentat");
    set_dial(&mut m, HashSet::new(), Arc::new(AtomicUsize::new(0)));
    m
}

fn inner_mut(m: &mut Mentat) -> &mut Inner {
    Arc::get_mut(&mut m.inner).expect("Mentat not shared yet")
}

/// A dial that connects only to the addresses in `ok`, and counts the attempts in `tries`.
fn set_dial(m: &mut Mentat, ok: HashSet<String>, tries: Arc<AtomicUsize>) {
    let ok = Arc::new(ok);
    inner_mut(m).dial = Arc::new(move |addr, _| {
        tries.fetch_add(1, Ordering::SeqCst);
        let r = if ok.contains(&addr) {
            Ok(())
        } else {
            Err(io::Error::other("refused"))
        };
        Box::pin(async move { r })
    });
}

/// Makes the next Peers fetch again (Go `m.at = time.Time{}`).
fn forget_answer(m: &Mentat) {
    lock(&m.inner.state).at = None;
}

fn peer(addr: &str, link: Link) -> Peer {
    Peer {
        addr: addr.to_owned(),
        link,
    }
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

async fn peers_of(m: &Mentat) -> Result<Vec<Peer>, Error> {
    m.peers(&CancellationToken::new()).await
}

/// A box mentatd reaches over one address but that runs model-loader on another is reached at
/// the first candidate that takes a connection: link_ip, node_ip, then addrs. The choice is
/// kept for PROBE_TTL, unless the candidates change.
#[tokio::test]
async fn mentat_fallback() {
    let body = r#"{"node_id": "a", "peers": {"x": {"link_ip": "[fd00::9]", "node_ip": "10.9.9.9", "addrs": ["spark-9", "10.9.9.10", "::ffff:10.9.9.9"], "alive": true}}}"#;
    let ts = fake_mentatd(200, body).await;
    let mut m = new_mentat(&ts.url);
    let tries = Arc::new(AtomicUsize::new(0));
    set_dial(
        &mut m,
        HashSet::from(["10.9.9.10:7762".to_owned()]),
        tries.clone(),
    );
    let want = vec![Peer::new("10.9.9.10:7762")];
    for _ in 0..2 {
        assert_eq!(peers_of(&m).await, Ok(want.clone()));
        forget_answer(&m); // fetch again; the probe stays
    }
    // fd00::9, 10.9.9.9 and spark-9 refused, 10.9.9.10 taken; once.
    assert_eq!(tries.load(Ordering::SeqCst), 4, "connection attempts");

    let p = MentatPeer {
        link_ip: "[fd00::9]".to_owned(),
        node_ip: "::ffff:10.9.9.9".to_owned(),
        addrs: strs(&["10.9.9.9", "bad host", "0.0.0.0", "spark-9"]),
        ..MentatPeer::default()
    };
    assert_eq!(p.candidates(&[]), ["fd00::9", "10.9.9.9", "spark-9"]);
}

/// Not in the Go tests: the probe cache expires after PROBE_TTL, and a changed port is a new
/// key.
#[tokio::test]
async fn mentat_probe_cache_expires() {
    let mut m = new_mentat(DEFAULT_MENTAT_URL);
    let tries = Arc::new(AtomicUsize::new(0));
    set_dial(
        &mut m,
        HashSet::from(["h2:1".to_owned(), "h2:2".to_owned()]),
        tries.clone(),
    );
    let hosts = strs(&["h1", "h2"]);
    assert_eq!(m.inner.choose("x", &hosts, 1).await, "h2");
    assert_eq!(m.inner.choose("x", &hosts, 1).await, "h2");
    assert_eq!(tries.load(Ordering::SeqCst), 2);
    assert_eq!(m.inner.choose("x", &hosts, 2).await, "h2");
    assert_eq!(tries.load(Ordering::SeqCst), 4);
    if let Some(p) = lock(&m.inner.state).probes.get_mut("x") {
        p.at = Instant::now()
            .checked_sub(PROBE_TTL)
            .expect("uptime over 30 s");
    }
    assert_eq!(m.inner.choose("x", &hosts, 2).await, "h2");
    assert_eq!(tries.load(Ordering::SeqCst), 6);
    // One candidate: no dial.
    assert_eq!(m.inner.choose("y", &strs(&["only"]), 2).await, "only");
    assert_eq!(tries.load(Ordering::SeqCst), 6);
    // None connects: the first.
    assert_eq!(m.inner.choose("z", &strs(&["n1", "n2"]), 2).await, "n1");
}

/// A mentatd /status whose peer rows carry addr_tags and probes, as since mentatd tags
/// ConnectX addresses. Box x has two ConnectX addresses, and this box has a direct probe to
/// each. One of those also has a forwarded probe, which does not veto the direct one. Box y has
/// two ConnectX addresses: this box's probe to one failed, and this box never probed the other,
/// as for a direct cable to another box. Box v's ConnectX probes are a forward and an ok with
/// no direct bit. Box z is from an older mentatd, with neither field, and box w has a probes
/// field that is not a table.
const MENTAT_TAGGED_JSON: &str = r#"{
  "node_id": "a",
  "peers": {
    "x": {"node_ip": "10.0.0.5", "link_ip": "10.0.0.5", "alive": true,
      "addrs": ["10.0.2.5", "10.0.1.5", "10.0.0.5"],
      "addr_tags": {"10.0.1.5": ["connectx", "rdma"], "10.0.2.5": ["connectx", "rdma"], "10.0.0.5": ["lan"]},
      "addr_ifaces": {"10.0.1.5": "enp1s0f1np1", "10.0.2.5": "enP2p1s0f1np1"},
      "probes": {
        "10.0.1.1": {"10.0.1.5": {"ok": true, "direct": true, "rtt_ms": 0}},
        "10.0.9.1": {"10.0.1.5": {"ok": true, "direct": false}},
        "10.0.2.1": {"10.0.2.5": {"ok": true, "direct": true, "rtt_ms": 0}},
        "10.0.0.1": {"10.0.0.5": {"ok": true, "rtt_ms": 0}}}},
    "y": {"node_ip": "10.0.0.6", "link_ip": "10.0.0.6", "alive": true,
      "addrs": ["10.0.3.6", "10.0.4.6", "10.0.0.6"],
      "addr_tags": {"10.0.3.6": ["connectx"], "10.0.4.6": ["connectx"], "10.0.0.6": ["lan"]},
      "probes": {"10.0.3.1": {"10.0.3.6": {"ok": false, "error": "timed out"}}, "10.0.0.1": {"10.0.0.6": {"ok": true}}}},
    "v": {"node_ip": "10.0.0.9", "link_ip": "10.0.0.9", "alive": true,
      "addrs": ["10.0.7.9", "10.0.8.9", "10.0.0.9"],
      "addr_tags": {"10.0.7.9": ["connectx"], "10.0.8.9": ["connectx"], "10.0.0.9": ["lan"]},
      "probes": {
        "10.0.7.1": {"10.0.7.9": {"ok": true, "direct": false, "neighbour_mac": "aa:00:00:00:00:02"}},
        "10.0.8.1": {"10.0.8.9": {"ok": true}}}},
    "z": {"node_ip": "10.0.0.7", "link_ip": "10.0.0.7", "addrs": ["10.0.5.7", "10.0.0.7"], "alive": true},
    "w": {"node_ip": "10.0.0.8", "link_ip": "10.0.0.8", "addrs": ["10.0.6.8", "10.0.0.8"], "alive": true,
      "addr_tags": {"10.0.6.8": ["connectx"]}, "probes": "not a table"}
  }
}"#;

/// With preferred tags, a box's candidates start with its tagged addresses that a probe
/// reached directly, in addrs order. A failed, missing, forwarded, or non-direct probe leaves a
/// tagged address in its old place. A box from an older mentatd, or with a malformed probes
/// field, keeps the old order: link_ip first.
#[tokio::test]
async fn mentat_prefer_tags() {
    let ts = fake_mentatd(200, MENTAT_TAGGED_JSON).await;
    let mut m = new_mentat(&ts.url);
    inner_mut(&mut m).prefer = strs(&["connectx"]);
    // Each says how it is reached: x at a preferred address; v and y, whose tagged addresses
    // this box does not reach direct, at another; z (older mentatd) and w (malformed probes)
    // unknown.
    let want = vec![
        peer("10.0.0.9:7762", Link::Other),
        peer("10.0.0.8:7762", Link::Unknown),
        peer("10.0.2.5:7762", Link::Preferred),
        peer("10.0.0.6:7762", Link::Other),
        peer("10.0.0.7:7762", Link::Unknown),
    ];
    assert_eq!(peers_of(&m).await, Ok(want));

    let st: MentatStatus = serde_json::from_str(MENTAT_TAGGED_JSON).expect("parse");
    let table = st.peers.expect("peers");
    let row = |id: &str| table.get(id).cloned().flatten().expect("row");
    for (id, want) in [
        ("x", vec!["10.0.2.5", "10.0.1.5", "10.0.0.5"]),
        ("y", vec!["10.0.0.6", "10.0.3.6", "10.0.4.6"]),
        ("v", vec!["10.0.0.9", "10.0.7.9", "10.0.8.9"]),
        ("z", vec!["10.0.0.7", "10.0.5.7"]),
        ("w", vec!["10.0.0.8", "10.0.6.8"]),
    ] {
        assert_eq!(
            row(id).candidates(&strs(&["rdma", "connectx"])),
            want,
            "{id}: candidates"
        );
    }
    // With a tag on none of the box's addresses, link_ip comes first.
    assert_eq!(
        row("x").candidates(&strs(&["ib"])),
        ["10.0.0.5", "10.0.2.5", "10.0.1.5"],
        "x with tag ib"
    );
}

/// With no preferred tags, tags and probes are ignored: every box is at link_ip first, as
/// before.
#[tokio::test]
async fn mentat_prefer_tags_unset() {
    let ts = fake_mentatd(200, MENTAT_TAGGED_JSON).await;
    let want: Vec<Peer> = [
        "10.0.0.9:7762",
        "10.0.0.8:7762",
        "10.0.0.5:7762",
        "10.0.0.6:7762",
        "10.0.0.7:7762",
    ]
    .into_iter()
    .map(Peer::new)
    .collect();
    assert_eq!(peers_of(&new_mentat(&ts.url)).await, Ok(want));
}

/// A mentatd /status answer, cut down from a real one (status.rs, snapshot and peer_row) to
/// the fields Mentat reads plus a few it must ignore.
const MENTAT_STATUS_JSON: &str = r#"{
  "proto": 7,
  "node_id": "aaaaaaaaaa",
  "node_ip": "10.0.0.1",
  "control_port": 6379,
  "peers": {
    "cccccccccc": {"node_ip": "10.0.0.3", "link_ip": "10.0.0.3", "alive": true, "stale": true, "http_port": 6380, "groups": null},
    "bbbbbbbbbb": {"node_ip": "172.16.0.2", "link_ip": "10.0.0.2", "addrs": ["172.16.0.2", "10.0.0.2"], "alive": true, "stale": false, "probes": {}},
    "dddddddddd": {"node_ip": "10.0.0.4", "link_ip": "10.0.0.4", "alive": false, "dead_since_ms": 1},
    "eeeeeeeeee": {"node_ip": "", "link_ip": "", "addrs": ["not a host", "10.0.0.5"], "alive": true},
    "ffffffffff": {"node_ip": "fd00::6", "link_ip": "", "alive": true},
    "gggggggggg": {"node_ip": "", "link_ip": "", "addrs": [], "alive": true},
    "hhhhhhhhhh": {"node_ip": "10.0.0.8", "link_ip": "10.0.0.2", "alive": true},
    "aaaaaaaaaa": {"node_ip": "10.0.0.1", "alive": true}
  },
  "clients": {}
}"#;

#[tokio::test]
async fn mentat_peers() {
    let ts = fake_mentatd(200, MENTAT_STATUS_JSON).await;
    let got = peers_of(&new_mentat(&format!("{}/", ts.url))).await;
    // Alive peers in node ID order, stale or not, each at its link_ip (the address a working
    // link from this box uses), else node_ip, else the first IP in addrs; once each. Not dead
    // ones, ones with no address, or this box.
    let want: Vec<Peer> = [
        "10.0.0.2:7762",
        "10.0.0.3:7762",
        "10.0.0.5:7762",
        "[fd00::6]:7762",
    ]
    .into_iter()
    .map(Peer::new)
    .collect();
    assert_eq!(got, Ok(want));
}

/// Not in the Go tests: null where mentatd might send one decodes as Go leaves it, a zero
/// value, rather than failing the whole answer.
#[tokio::test]
async fn mentat_nulls() {
    let body = r#"{"node_id": "a", "peers": {"b": null, "c": {"node_ip": null, "link_ip": "10.0.0.3", "addrs": null,
        "alive": true, "records": null, "addr_tags": null, "probes": null}}}"#;
    let ts = fake_mentatd(200, body).await;
    assert_eq!(
        peers_of(&new_mentat(&ts.url)).await,
        Ok(vec![Peer::new("10.0.0.3:7762")])
    );
    let ts = fake_mentatd(200, "null").await;
    let err = peers_of(&new_mentat(&ts.url))
        .await
        .expect_err("null status");
    assert!(err.to_string().contains("not a mentatd status"), "{err}");
}

#[tokio::test]
async fn mentat_errors() {
    let unavailable = fake_mentatd(503, "").await;
    let not_json = fake_mentatd(200, "ok\n").await;
    let no_id = fake_mentatd(200, r#"{"peers": {}}"#).await;
    // model-loader's own /status has a node_id too.
    let model_loader = fake_mentatd(
        200,
        r#"{"node_id": "spark", "roles": ["peer"], "models": []}"#,
    )
    .await;
    let null_peers = fake_mentatd(200, r#"{"node_id": "a", "peers": null}"#).await;
    let too_big = fake_mentatd(
        200,
        format!(
            r#"{{"node_id": "a", "x": "{}"}}"#,
            "x".repeat(MENTAT_STATUS_LIMIT)
        ),
    )
    .await;
    let cases = [
        ("down", "http://127.0.0.1:1".to_owned(), "mentat discovery"),
        ("status", unavailable.url.clone(), "503"),
        ("not json", not_json.url.clone(), "parse"),
        ("no id", no_id.url.clone(), "not a mentatd status"),
        (
            "model-loader",
            model_loader.url.clone(),
            "not a mentatd status",
        ),
        ("null peers", null_peers.url.clone(), "not a mentatd status"),
        ("too big", too_big.url.clone(), "over"),
    ];
    for (name, url, want) in cases {
        let err = peers_of(&new_mentat(&url)).await.expect_err(name);
        assert!(
            err.to_string().contains(want),
            "{name}: Peers error = {err}, want one with {want:?}"
        );
    }
    // The texts in full, as Go prints them.
    let err = peers_of(&new_mentat(&unavailable.url))
        .await
        .expect_err("503");
    assert_eq!(
        err.to_string(),
        format!(
            "mentat discovery: {}/status: 503 Service Unavailable",
            unavailable.url
        )
    );
    let err = peers_of(&new_mentat(&no_id.url)).await.expect_err("no id");
    assert_eq!(
        err.to_string(),
        format!(
            "mentat discovery: {}/status is not a mentatd status (no node_id or peers)",
            no_id.url
        )
    );
    let err = peers_of(&new_mentat(&too_big.url))
        .await
        .expect_err("too big");
    assert_eq!(
        err.to_string(),
        format!(
            "mentat discovery: {}/status: answer over 16777216 bytes",
            too_big.url
        )
    );
    let err = peers_of(&new_mentat("http://127.0.0.1:1"))
        .await
        .expect_err("down");
    assert!(
        err.to_string()
            .starts_with(r#"mentat discovery: Get "http://127.0.0.1:1/status": "#),
        "{err}"
    );
}

/// With no other boxes, mentatd's peer table is empty: no peers, no error.
#[tokio::test]
async fn mentat_alone() {
    let ts = fake_mentatd(200, r#"{"node_id": "a", "peers": {}}"#).await;
    assert_eq!(peers_of(&new_mentat(&ts.url)).await, Ok(Vec::new()));
}

#[tokio::test]
async fn new_mentat_rejects() {
    for u in [
        "",
        "127.0.0.1:6380",
        "ftp://127.0.0.1",
        "http://",
        "http:///status",
        "http://h/?x=1",
        "::",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:0",
        "http://h:6380?",
        "http://u@h:6380",
        "http://h#x",
    ] {
        assert!(
            Mentat::new(u, 7762, Vec::new()).is_err(),
            "NewMentat({u:?}) accepted"
        );
    }
    for port in [0, -1, 65536] {
        assert!(
            Mentat::new(DEFAULT_MENTAT_URL, port, Vec::new()).is_err(),
            "NewMentat port {port} accepted"
        );
    }
    for (input, want) in [
        ("https://[fd00::1]:6380/", "https://[fd00::1]:6380/status"),
        ("http://h:6380/base/", "http://h:6380/base/status"),
        ("http://h", "http://h/status"),
    ] {
        let m = Mentat::new(input, 7762, Vec::new()).expect(input);
        assert_eq!(m.inner.status_url, want, "NewMentat({input:?})");
    }
}

#[test]
fn no_proxy_and_norm_host_edge_cases() {
    for h in [
        "localhost",
        "LOCALHOST",
        "LocalHost",
        "127.0.0.1",
        "127.0.0.2",
        "::1",
        "[::1]",
        "::ffff:127.0.0.1",
    ] {
        assert!(no_proxy(h), "no_proxy({h:?}) should be true");
    }
    for h in ["example.com", "10.0.0.1", "fd00::1", "[fd00::1]"] {
        assert!(!no_proxy(h), "no_proxy({h:?}) should be false");
    }
    assert_eq!(norm_host("[fd00::1]"), Some("fd00::1".to_owned()));
    assert_eq!(norm_host("::ffff:10.0.0.5"), Some("10.0.0.5".to_owned()));
    assert_eq!(norm_host("0.0.0.0"), None);
    assert_eq!(norm_host("::"), None);
    assert_eq!(norm_host("bad host"), None);
    assert_eq!(norm_host("node-1.lan"), Some("node-1.lan".to_owned()));
}

#[tokio::test]
async fn mentat_prunes_dead_probes_and_caps_candidates() {
    let body = Arc::new(Mutex::new(
        r#"{"node_id":"a","peers":{"b":{"link_ip":"10.0.0.2","addrs":["10.0.0.2","10.0.0.3"],"alive":true}}}"#
            .to_owned(),
    ));
    let b = body.clone();
    let ts = serve(Arc::new(move |_, path, _| {
        let data = b.lock().expect("lock").clone();
        Box::pin(async move {
            if path != "/status" {
                return (404, Vec::new());
            }
            (200, data.into_bytes())
        })
    }))
    .await;
    let mut m = new_mentat(&ts.url);
    let tries = Arc::new(AtomicUsize::new(0));
    set_dial(
        &mut m,
        HashSet::from(["10.0.0.3:7762".to_owned()]),
        tries.clone(),
    );
    assert_eq!(peers_of(&m).await, Ok(vec![Peer::new("10.0.0.3:7762")]));
    assert!(lock(&m.inner.state).probes.contains_key("b"));

    // Mark node b dead; next fetch must prune its probe cache entry.
    *body.lock().expect("lock") =
        r#"{"node_id":"a","peers":{"b":{"link_ip":"10.0.0.2","alive":false}}}"#.to_owned();
    forget_answer(&m);
    assert_eq!(peers_of(&m).await, Ok(Vec::new()));
    assert!(!lock(&m.inner.state).probes.contains_key("b"));

    // Candidate probing is capped at MAX_PROBE_CANDIDATES.
    tries.store(0, Ordering::SeqCst);
    let many: Vec<String> = (1..=20).map(|i| format!("10.1.0.{i}")).collect();
    assert_eq!(m.inner.choose("big", &many, 7762).await, "10.1.0.1");
    assert_eq!(tries.load(Ordering::SeqCst), MAX_PROBE_CANDIDATES);
}

#[tokio::test]
async fn mentat_send_preserves_cancel_on_non_204_body() {
    use tokio::io::AsyncWriteExt;
    let ln = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = ln.local_addr().expect("addr");
    tokio::spawn(async move {
        if let Ok((mut s, _)) = ln.accept().await {
            let _ = s
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 100\r\n\r\npart")
                .await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
    let m = new_mentat(&format!("http://{addr}"));
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        trigger.cancel();
    });
    let err = m.publish(&cancel, None).await.expect_err("cancelled");
    assert!(err.is_canceled(), "expected canceled error, got: {err}");
}

/// Callers that overlap share one fetch, and its answer serves for MENTAT_TTL; a caller whose
/// token fires stops waiting without ending the fetch the others wait on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mentat_shares_fetches() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (release, released) = tokio::sync::watch::channel(false);
    let ts = {
        let calls = calls.clone();
        serve(Arc::new(move |_, _, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            let mut released = released.clone();
            Box::pin(async move {
                let _ = released.wait_for(|r| *r).await;
                (200, MENTAT_STATUS_JSON.as_bytes().to_vec())
            })
        }))
        .await
    };
    let m = new_mentat(&ts.url);

    let cancel = CancellationToken::new();
    let quit = {
        let (m, cancel) = (m.clone(), cancel.clone());
        tokio::spawn(async move { m.peers(&cancel).await })
    };
    let mut waiters = Vec::new();
    for _ in 0..64 {
        let m = m.clone();
        waiters.push(tokio::spawn(async move {
            match peers_of(&m).await {
                Ok(p) if p.len() != 4 => Err("wrong peers".to_owned()),
                Ok(_) => Ok(()),
                Err(e) => Err(e.to_string()),
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    cancel.cancel();
    let err = quit.await.expect("join").expect_err("cancelled caller");
    assert!(err.is_canceled(), "cancelled caller: {err}");
    release.send_replace(true);
    for w in waiters {
        w.await.expect("join").expect("waiter");
    }
    peers_of(&m).await.expect("cached");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "mentatd asked, want once");
    lock(&m.inner.state).at = Instant::now().checked_sub(MENTAT_TTL);
    peers_of(&m).await.expect("after the TTL");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "after the TTL: want a second fetch"
    );
}

/// A box's model-loader record gives the port to reach it at. A box with none, or with a
/// record that does not give a valid port, is reached at the default, and a malformed record
/// costs only that box its port.
#[tokio::test]
async fn mentat_record_port() {
    let body = r#"{"node_id": "a", "peers": {
      "b": {"node_ip": "10.0.0.2", "alive": true, "records": {"model-loader": {"port": 9000}, "gr8": "x"}},
      "c": {"node_ip": "10.0.0.3", "alive": true, "records": {"model-loader": "not an object"}},
      "d": {"node_ip": "10.0.0.4", "alive": true, "records": {"model-loader": {"port": 70000}}},
      "e": {"node_ip": "10.0.0.5", "alive": true}}}"#;
    let ts = fake_mentatd(200, body).await;
    let want: Vec<Peer> = [
        "10.0.0.2:9000",
        "10.0.0.3:7762",
        "10.0.0.4:7762",
        "10.0.0.5:7762",
    ]
    .into_iter()
    .map(Peer::new)
    .collect();
    assert_eq!(peers_of(&new_mentat(&ts.url)).await, Ok(want));
}

fn holding(model: &str, revision: &str, state: &str) -> MentatHolding {
    MentatHolding {
        model: model.to_owned(),
        revision: revision.to_owned(),
        state: state.to_owned(),
    }
}

/// Publish sends the record sorted, halves its holdings while mentatd has no room (413) and
/// says it did, and deletes it for None.
#[tokio::test]
async fn mentat_publish() {
    const ROOM: usize = 200;
    let seen: Arc<Mutex<Vec<(Method, String)>>> = Arc::default();
    let ts = {
        let seen = seen.clone();
        serve(Arc::new(move |method, path, body| {
            let seen = seen.clone();
            Box::pin(async move {
                if path != "/records/model-loader" {
                    return (404, b"404 page not found\n".to_vec());
                }
                let len = body.len();
                let body = String::from_utf8_lossy(&body).into_owned();
                seen.lock().expect("lock").push((method, body));
                if len > ROOM {
                    return (413, Vec::new());
                }
                (204, Vec::new())
            })
        }))
        .await
    };
    let last = || {
        seen.lock()
            .expect("lock")
            .last()
            .cloned()
            .expect("a request")
    };
    let m = new_mentat(&ts.url);
    let cancel = CancellationToken::new();

    let small = MentatRecord {
        port: 7762,
        roles: Some(strs(&["peer"])),
        holdings: vec![
            holding("b/m", "r1", "ready"),
            holding("a/m", "r2", "partial"),
            holding("a/m", "r1", "ready"),
        ],
        truncated: false,
    };
    m.publish(&cancel, Some(&small)).await.expect("publish");
    let want = r#"{"port":7762,"roles":["peer"],"holdings":[{"model":"a/m","revision":"r1","state":"ready"},{"model":"a/m","revision":"r2","state":"partial"},{"model":"b/m","revision":"r1","state":"ready"}]}"#;
    assert_eq!(last(), (Method::PUT, want.to_owned()));
    assert_eq!(
        small.holdings[0].model, "b/m",
        "Publish reordered the caller's holdings"
    );

    let big = MentatRecord {
        port: 7762,
        holdings: (0..8u8)
            .map(|i| {
                holding(
                    "org/model",
                    &format!("{}{}", "r".repeat(10), char::from(b'a' + i)),
                    "ready",
                )
            })
            .collect(),
        ..MentatRecord::default()
    };
    seen.lock().expect("lock").clear();
    m.publish(&cancel, Some(&big)).await.expect("publish big");
    let tries = seen.lock().expect("lock").len();
    let (_, sent_body) = last();
    let sent: MentatRecord = serde_json::from_str(&sent_body).expect("sent record");
    assert!(
        sent_body.len() <= ROOM && sent.truncated && !sent.holdings.is_empty(),
        "after {tries} tries sent {sent_body}; want one under {ROOM} bytes, truncated, with holdings"
    );

    // No holdings is an empty list, not null; Go's nil roles are null.
    m.publish(
        &cancel,
        Some(&MentatRecord {
            port: 1,
            ..MentatRecord::default()
        }),
    )
    .await
    .expect("publish with no holdings");
    assert_eq!(last().1, r#"{"port":1,"roles":null,"holdings":[]}"#);

    // A record that does not fit with no holdings is an error.
    let huge = MentatRecord {
        port: 7762,
        roles: Some(vec!["x".repeat(ROOM)]),
        ..MentatRecord::default()
    };
    let err = m.publish(&cancel, Some(&huge)).await.expect_err("no room");
    assert_eq!(
        err.to_string(),
        format!(
            "mentat record: PUT {}/records/model-loader: 413 Payload Too Large: ",
            ts.url
        )
    );

    m.publish(&cancel, None).await.expect("Publish(None)");
    assert_eq!(last(), (Method::DELETE, String::new()));

    // Not in the Go tests: a fired token ends the request.
    cancel.cancel();
    let err = m.publish(&cancel, None).await.expect_err("cancelled");
    assert!(err.is_canceled(), "{err}");
}
