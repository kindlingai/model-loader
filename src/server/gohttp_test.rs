//! Tests of the Go `net/http` behaviour in gohttp.rs, and of server paths
//! the Go tests do not reach: use tracking, the state source, a state that
//! could not be saved, unix sockets and shutdown.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::gohttp::{clean_path, parse_duration, path_clean, query_get};
use super::testutil::{CONTENT, fake, get, parse, send, setup_store, start, with_chunk};
use super::*;
use crate::store::{FileManifest, Manifest, RevisionState};

/// Values Go's `time.ParseDuration` gives.
#[test]
fn parse_duration_as_go() {
    let ok: &[(&str, i64)] = &[
        ("0", 0),
        ("-0", 0),
        ("+0", 0),
        ("5s", 5_000_000_000),
        ("5m", 300_000_000_000),
        ("1h30m", 5_400_000_000_000),
        ("1.5s", 1_500_000_000),
        (".5s", 500_000_000),
        ("1.s", 1_000_000_000),
        ("300ms", 300_000_000),
        ("-1s", -1_000_000_000),
        ("1us", 1_000),
        ("1µs", 1_000),
        ("1μs", 1_000),
        ("1ns", 1),
        ("1.0000000001s", 1_000_000_000),
        ("9223372036854775807ns", i64::MAX),
        ("-9223372036854775808ns", i64::MIN),
        ("2562047h", 2_562_047 * 3_600_000_000_000),
        ("1h1h", 7_200_000_000_000),
    ];
    for (s, want) in ok {
        assert_eq!(parse_duration(s), Ok(*want), "{s}");
    }
    for s in [
        "",
        "5",
        "-",
        ".s",
        "s",
        "1d",
        "1 s",
        "9223372036854775808ns",
        "2562048h",
        "1.5",
        "0s5",
    ] {
        assert!(parse_duration(s).is_err(), "{s:?} parsed");
    }
}

/// `url.ParseQuery(raw).Get(key)`.
#[test]
fn query_get_as_go() {
    assert_eq!(query_get("a=1&a=2", "a"), "1");
    assert_eq!(query_get("a;b=1&a=2", "a"), "2");
    assert_eq!(query_get("a=%zz&a=3", "a"), "3");
    assert_eq!(query_get("+a=b+c%2B", " a"), "b c+");
    assert_eq!(query_get("a", "a"), "");
    assert_eq!(query_get("&&a=1", "a"), "1");
    assert_eq!(query_get("b=1", "a"), "");
}

#[test]
fn clean_paths_as_go() {
    for (p, want) in [
        ("", "."),
        ("/", "/"),
        ("a/../..", ".."),
        ("/a/../..", "/"),
        ("/a//b/./c/", "/a/b/c"),
        ("a/b/../../../c", "../c"),
    ] {
        assert_eq!(path_clean(p), want, "path.Clean({p:?})");
    }
    for (p, want) in [
        ("", "/"),
        ("a", "/a"),
        ("/a/", "/a/"),
        ("/a//", "/a/"),
        ("/a/./b/..", "/a"),
    ] {
        assert_eq!(clean_path(p), want, "cleanPath({p:?})");
    }
}

/// The local API on a unix socket, and a server that shuts down once its
/// connections finish.
#[tokio::test]
async fn serves_unix_socket_and_shuts_down() {
    let _c = with_chunk(1);
    let d = tempfile::tempdir().unwrap();
    let (st, _) = setup_store(d.path());
    let sock = d.path().join("ml.sock");
    let ln = tokio::net::UnixListener::bind(&sock).unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let srv = tokio::spawn(serve_unix(
        ln,
        Arc::new(Server::new(st, fake())),
        stop.clone(),
    ));

    let mut c = tokio::net::UnixStream::connect(&sock).await.unwrap();
    c.write_all(b"GET /blob/m/r1/a.txt HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    c.read_to_end(&mut out).await.unwrap();
    let r = parse(&out);
    assert_eq!(r.status, 200);
    assert_eq!(r.body, CONTENT);

    // An idle keep-alive connection does not hold shutdown up.
    let _idle = tokio::net::UnixStream::connect(&sock).await.unwrap();
    stop.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(5), srv)
        .await
        .expect("serve returns after shutdown")
        .unwrap()
        .unwrap();
}

#[derive(Default)]
struct Tracking {
    begun: Mutex<Vec<(String, i64, i64)>>,
    done: Arc<AtomicUsize>,
    states: AtomicUsize,
    state: Mutex<Option<Arc<RevisionState>>>,
}

impl StatusProvider for Tracking {
    fn status(&self) -> StatusResponse {
        StatusResponse::default()
    }
    fn as_use_tracker(&self) -> Option<&dyn UseTracker> {
        Some(self)
    }
    fn as_state_source(&self) -> Option<&dyn StateSource> {
        Some(self)
    }
}

impl UseTracker for Tracking {
    fn begin_use(
        &self,
        model: &str,
        revision: &str,
        fm: &FileManifest,
        start: i64,
        end: i64,
    ) -> DoneFn {
        self.begun
            .lock()
            .unwrap()
            .push((format!("{model}@{revision}/{}", fm.path), start, end));
        let done = self.done.clone();
        Box::new(move || {
            done.fetch_add(1, Ordering::SeqCst);
        })
    }
}

impl StateSource for Tracking {
    fn revision_state(&self, m: &Manifest) -> std::io::Result<Arc<RevisionState>> {
        self.states.fetch_add(1, Ordering::SeqCst);
        let mut s = self.state.lock().unwrap();
        Ok(s.get_or_insert_with(|| Arc::new(RevisionState::new(m)))
            .clone())
    }
}

/// A blob request marks its range in use until the body is written, and
/// reads what is held from the provider's state, not the state file.
#[tokio::test]
async fn blob_tracks_use_and_reads_state_source() {
    let _c = with_chunk(1);
    let d = tempfile::tempdir().unwrap();
    let (st, m) = setup_store(d.path());
    let t = Arc::new(Tracking::default());
    let (addr, _stop) = start(Arc::new(Server::new(st, t.clone()))).await;

    // The state file holds a.txt; the provider's state holds nothing.
    let r = send(
        addr,
        "GET",
        "/blob/m/r1/a.txt",
        &[("Range", "bytes=3-")],
        b"",
    )
    .await;
    assert_eq!(r.status, 416);
    assert_eq!(t.states.load(Ordering::SeqCst), 1);
    assert_eq!(
        *t.begun.lock().unwrap(),
        vec![("m@r1/a.txt".to_string(), 3, 32)]
    );
    assert_eq!(t.done.load(Ordering::SeqCst), 1);

    let rs = t.state.lock().unwrap().clone().unwrap();
    rs.mark_segment(&m.files[0], 0, "", crate::store::TRUST_ORIGIN);
    let r = get(addr, "/blob/m/r1/a.txt").await;
    assert_eq!((r.status, r.body.as_slice()), (200, CONTENT));
    assert_eq!(r.header(HEADER_SEGMENT_TRUST), "origin");
    assert_eq!(t.done.load(Ordering::SeqCst), 2);
}

/// A revision whose state could not be saved serves nothing.
#[tokio::test]
async fn blob_unsaved_state_is_503() {
    let _c = with_chunk(1);
    let d = tempfile::tempdir().unwrap();
    let (st, m) = setup_store(d.path());
    let rs = st.load_state(&m).unwrap();
    let path = st.state_path("m", "r1");
    std::fs::create_dir(format!("{path}.tmp")).unwrap();
    assert!(st.save_state(&rs).is_err());
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, "/blob/m/r1/a.txt").await;
    assert_eq!(r.status, 503);
    assert_eq!(r.text(), "state could not be saved\n");
}

/// A large blob streams in pieces with its Content-Length, and a body over
/// 2048 bytes the handler wrote whole goes out chunked, as Go sends them.
#[tokio::test]
async fn large_bodies() {
    let _c = with_chunk(1);
    let d = tempfile::tempdir().unwrap();
    let st = crate::store::Store::open(d.path()).unwrap();
    let big: Vec<u8> = (0..3 << 20).map(|i: u32| (i % 251) as u8).collect();
    let mut m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "big".into(),
            size: big.len() as i64,
            segment_size: 1 << 20,
            ..Default::default()
        }],
        ..Default::default()
    };
    let b2 = big.clone();
    m.build_segment_hashes(move |_| {
        Ok(crate::store::HashInput::Reader(Box::new(
            std::io::Cursor::new(b2.clone()),
        )))
    })
    .unwrap();
    st.save_manifest(&m).unwrap();
    std::os::unix::fs::FileExt::write_all_at(
        &st.ensure_file("m", "r1", &m.files[0]).unwrap(),
        &big,
        0,
    )
    .unwrap();
    let rs = RevisionState::new(&m);
    for i in 0..3 {
        rs.mark_segment(&m.files[0], i, "", crate::store::TRUST_MANIFEST);
    }
    st.save_state(&rs).unwrap();
    let models = (0..40)
        .map(|i| ModelStatus {
            model: format!("model-{i}"),
            ..Default::default()
        })
        .collect();
    let status = testutil::FakeStatus(StatusResponse {
        models,
        ..Default::default()
    });
    let (addr, _stop) = start(Arc::new(Server::new(st, Arc::new(status)))).await;

    let r = send(
        addr,
        "GET",
        "/blob/m/r1/big",
        &[("Range", "bytes=1000-")],
        b"",
    )
    .await;
    assert_eq!(r.status, 206);
    assert_eq!(r.header("Content-Length"), (big.len() - 1000).to_string());
    assert_eq!(r.header("Content-Type"), "application/octet-stream");
    assert_eq!(r.body, &big[1000..]);
    // Whole segments 1 and 2: claimed from the manifest.
    let r = send(
        addr,
        "GET",
        "/blob/m/r1/big",
        &[("Range", "bytes=1048576-")],
        b"",
    )
    .await;
    assert_eq!(r.header(HEADER_SEGMENT_TRUST), "manifest,manifest");

    let r = get(addr, "/status").await;
    assert!(r.chunked && r.header("Content-Length").is_empty());
    let s: StatusResponse = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(s.models.len(), 40);
    let r = send(addr, "HEAD", "/status", &[], b"").await;
    assert!(!r.chunked && r.header("Content-Length").is_empty() && r.body.is_empty());
}

/// Go's server answers 400 to a target with a bad escape before any
/// handler sees it.
#[tokio::test]
async fn bad_escape_is_400() {
    let d = tempfile::tempdir().unwrap();
    let (st, _) = setup_store(d.path());
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, "/blob/m/r1/a%zz").await;
    assert_eq!(r.status, 400);
    assert_eq!(r.text(), "400 Bad Request");
}

/// Priority set with `with_priority` is seen by `priority` within it.
#[tokio::test]
async fn priority_scope() {
    assert_eq!(priority(), 0);
    let p = with_priority(7, async { priority() }).await;
    assert_eq!(p, 7);
    let nested = with_priority(1, async { with_priority(2, async { priority() }).await }).await;
    assert_eq!(nested, 2);
}

/// What the other porters decode: JSON as Go reads it (null as empty,
/// unknown fields ignored, a `[2]int` read leniently).
#[test]
fn decodes_as_go() {
    let s: SegmentsResponse = serde_json::from_str(
        r#"{"model":"m","revision":null,"roles":null,"files":{"a":{"segments":3,"held":[[0,1,9],[2]],"x":1},"b":{"segments":2,"bits":"Aw=="}},"relayed":null,"extra":true}"#,
    )
    .unwrap();
    assert_eq!(s.files["a"].held, vec![[0, 1], [2, 0]]);
    assert_eq!(s.files["b"].bits, Some(vec![3]));
    assert!(s.files["b"].has(1) && !s.files["b"].has(2));
    assert_eq!(s.cataloged, None);
    let st: StatusResponse = serde_json::from_str(
        r#"{"node_id":"n","roles":["root"],"models":[{"model":"m","updated_at":"2026-10-02T12:00:00.5+02:00"}]}"#,
    )
    .unwrap();
    assert_eq!(st.models[0].updated_at.nanosecond(), 500_000_000);
    assert!(st.disk.is_none());
    let rs: RequestStatus = serde_json::from_str(
        r#"{"name":"x","model":"m","priority":3,"created":"2026-10-24T15:00:00Z","updated":null,"state":"ready","bytes_total":1,"dir":"/d"}"#,
    )
    .unwrap();
    assert_eq!(
        (rs.name.as_str(), rs.priority, rs.state.as_str()),
        ("x", 3, "ready")
    );
    let back = String::from_utf8(crate::store::to_go_json(&rs, false).unwrap()).unwrap();
    assert_eq!(
        back,
        r#"{"name":"x","model":"m","priority":3,"created":"2026-10-24T15:00:00Z","updated":"0001-01-01T00:00:00Z","state":"ready","bytes_total":1,"bytes_done":0,"dir":"/d"}"#
    );
}
