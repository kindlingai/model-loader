//! Port of `peerclient_test.go`. Go serves the peer with a real
//! `internal/server` instance; until the Rust server port lands these
//! tests use `fake_peer`, a stand-in that answers /status, /manifest and
//! /blob from a store as the server does.

use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

use tokio::io::AsyncReadExt;

use super::peerclient::MAX_SEGMENTS_BODY;
use super::testutil::{Req, Resp, RespBody, build_manifest_file, serve, temp_store};
use super::*;
use crate::server::StatusResponse;
use crate::store::{Manifest, RevisionState, Store};

/// Answers requests as a node's LAN API does, from `st`: GET /status,
/// /manifest/{model}/{revision} and /blob/{model}/{revision}/{path} with
/// Range, 404 for what it has no manifest for and 416 for a range not
/// held. Stand-in for `server.New(st, ...)`.
fn fake_peer(st: Store, status: StatusResponse) -> impl Fn(Req) -> Resp + Send + Sync + 'static {
    move |r: Req| {
        if r.method != "GET" {
            return Resp::new(405, Vec::new());
        }
        if r.target == "/status" {
            return Resp::new(200, serde_json::to_vec(&status).expect("json"));
        }
        if let Some(rest) = r.target.strip_prefix("/manifest/") {
            let Some((model, revision)) = rest.split_once('/') else {
                return Resp::new(404, Vec::new());
            };
            return match st.load_manifest(model, revision) {
                Ok(m) => Resp::new(200, serde_json::to_vec(&m).expect("json")),
                Err(_) => Resp::new(404, b"404 page not found\n".to_vec()),
            };
        }
        if let Some(rest) = r.target.strip_prefix("/blob/") {
            let mut parts = rest.splitn(3, '/');
            let (Some(model), Some(revision), Some(path)) =
                (parts.next(), parts.next(), parts.next())
            else {
                return Resp::new(404, Vec::new());
            };
            let path = percent_encoding::percent_decode_str(path)
                .decode_utf8_lossy()
                .into_owned();
            let Ok(m) = st.load_manifest(model, revision) else {
                return Resp::new(404, Vec::new());
            };
            let Some(fm) = m.find(&path) else {
                return Resp::new(404, Vec::new());
            };
            let rs = st.load_state(&m).expect("state");
            let (mut start, mut end, mut partial) = (0, fm.size - 1, false);
            if let Some(v) = r.header("Range").and_then(|v| v.strip_prefix("bytes=")) {
                let (a, b) = v.split_once('-').expect("range");
                start = a.parse().expect("range start");
                if !b.is_empty() {
                    end = b.parse::<i64>().expect("range end").min(fm.size - 1);
                }
                partial = true;
            }
            if !rs.range_ready(fm, start, end + 1) {
                return Resp::new(416, Vec::new());
            }
            let f = std::fs::File::open(st.file_path(model, revision, &path)).expect("open");
            let mut b = vec![0u8; (end + 1 - start) as usize];
            f.read_exact_at(&mut b, start as u64).expect("read");
            return Resp::new(if partial { 206 } else { 200 }, b);
        }
        Resp::new(404, Vec::new())
    }
}

/// A store holding one complete file, served by a fake peer.
async fn new_test_peer() -> (tempfile::TempDir, String, Manifest) {
    let (d, st) = temp_store();
    let content = b"hello world, this is a peer-served test file";
    let fm = build_manifest_file("a.txt", content, content.len() as i64);
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Manifest::default()
    };
    hold(&st, &m, content);
    let status = StatusResponse {
        node_id: "peer-1".into(),
        roles: vec!["peer".into()],
        ..StatusResponse::default()
    };
    let addr = serve(fake_peer(st, status)).await;
    (d, addr, m)
}

/// Saves m and its one file, `content`, complete.
fn hold(st: &Store, m: &Manifest, content: &[u8]) {
    let fm = &m.files[0];
    st.save_manifest(m).expect("save manifest");
    let f = st.ensure_file(&m.model, &m.revision, fm).expect("ensure");
    f.write_all_at(content, 0).expect("write");
    drop(f);
    let rs = RevisionState::new(m);
    let mut fs = rs.file_state(fm);
    fs.segments_done.iter_mut().for_each(|d| *d = true);
    fs.complete = true;
    rs.set_file_state(fs);
    st.save_state(&rs).expect("save state");
}

async fn read_all(f: Fetched) -> Vec<u8> {
    let mut b = Vec::new();
    let mut body = f.body;
    body.read_to_end(&mut b).await.expect("read body");
    b
}

#[tokio::test]
async fn peer_client_status() {
    let (_d, addr, _) = new_test_peer().await;
    let resp = PeerClient::new(None)
        .status(&Ctx::default(), &addr)
        .await
        .expect("status");
    assert_eq!(resp.node_id, "peer-1", "NodeID");
}

#[tokio::test]
async fn peer_client_manifest() {
    let (_d, addr, m) = new_test_peer().await;
    let got = PeerClient::new(None)
        .manifest(&Ctx::default(), &addr, &m.model, &m.revision)
        .await
        .expect("manifest");
    assert!(
        got.model == m.model && got.revision == m.revision,
        "got {got:?}, want model/revision {}/{}",
        m.model,
        m.revision
    );
}

#[tokio::test]
async fn peer_client_manifest_not_found() {
    let (_d, addr, _) = new_test_peer().await;
    let err = PeerClient::new(None)
        .manifest(&Ctx::default(), &addr, "nope", "nope")
        .await
        .expect_err("manifest of nope");
    assert!(
        err.is(ErrorKind::RangeUnavailable) && err.to_string() == ERR_RANGE_UNAVAILABLE,
        "err = {err}, want ErrRangeUnavailable"
    );
}

#[tokio::test]
async fn peer_client_open_blob_full_file() {
    let (_d, addr, m) = new_test_peer().await;
    let f = PeerClient::new(None)
        .open_blob(
            &Ctx::default(),
            &addr,
            &m.model,
            &m.revision,
            "a.txt",
            0,
            0,
            &[],
        )
        .await
        .expect("open blob");
    assert_eq!(
        read_all(f).await,
        b"hello world, this is a peer-served test file"
    );
}

#[tokio::test]
async fn peer_client_open_blob_range() {
    let (_d, addr, m) = new_test_peer().await;
    let f = PeerClient::new(None)
        .open_blob(
            &Ctx::default(),
            &addr,
            &m.model,
            &m.revision,
            "a.txt",
            0,
            5,
            &[],
        )
        .await
        .expect("open blob");
    assert_eq!(read_all(f).await, b"hello");
}

#[tokio::test]
async fn peer_client_open_blob_unready_range() {
    let (_d, st) = temp_store();
    let content = b"0123456789";
    let fm = build_manifest_file("a.bin", content, 4);
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Manifest::default()
    };
    st.save_manifest(&m).expect("save manifest");
    st.ensure_file("m", "r1", &fm).expect("ensure");
    // Deliberately leave state empty: nothing has been verified yet.
    let addr = serve(fake_peer(st, StatusResponse::default())).await;
    let err = PeerClient::new(None)
        .open_blob(&Ctx::default(), &addr, "m", "r1", "a.bin", 0, 4, &[])
        .await
        .expect_err("open blob of an unready range");
    assert!(
        err.is(ErrorKind::RangeUnavailable),
        "err = {err}, want ErrRangeUnavailable"
    );
}

#[tokio::test]
async fn peer_client_open_blob_escapes_path() {
    let (_d, st) = temp_store();
    let content = b"data";
    let fm = build_manifest_file("dir with space/file.bin", content, content.len() as i64);
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm],
        ..Manifest::default()
    };
    hold(&st, &m, content);
    let seen = Arc::new(Mutex::new(String::new()));
    let peer = fake_peer(st, StatusResponse::default());
    let addr = serve({
        let seen = Arc::clone(&seen);
        move |r: Req| {
            *seen.lock().expect("lock") = r.target.clone();
            peer(r)
        }
    })
    .await;
    let f = PeerClient::new(None)
        .open_blob(
            &Ctx::default(),
            &addr,
            "m",
            "r1",
            "dir with space/file.bin",
            0,
            0,
            &[],
        )
        .await
        .expect("open blob");
    assert_eq!(read_all(f).await, b"data");
    assert_eq!(
        *seen.lock().expect("lock"),
        "/blob/m/r1/dir%20with%20space/file.bin"
    );
}

// A peer's /segments answer is read only up to a bound.
#[tokio::test]
async fn segments_body_limited() {
    let addr = serve(|_r: Req| Resp {
        status: 200,
        headers: Vec::new(),
        body: RespBody::Big {
            prefix: br#"{"model":"m","roles":[""#.to_vec(),
            fill: b'x',
            n: MAX_SEGMENTS_BODY + 1,
            suffix: br#""]}"#.to_vec(),
        },
    })
    .await;
    let r = PeerClient::new(None)
        .segments(&Ctx::default(), &addr, "m", "r1")
        .await;
    assert!(r.is_err(), "segments = ok for an answer past the limit");
}

// A blob request made for work with a priority sends it to the peer.
#[tokio::test]
async fn open_blob_sends_priority() {
    let got = Arc::new(Mutex::new(None));
    let addr = serve({
        let got = Arc::clone(&got);
        move |r: Req| {
            *got.lock().expect("lock") = Some(r.header("X-Priority").unwrap_or("").to_string());
            Resp::new(200, b"x".to_vec())
        }
    })
    .await;
    let ctx = Ctx::default().with_priority(7);
    let f = PeerClient::new(None)
        .open_blob(&ctx, &addr, "m", "r", "f", 0, 1, &[])
        .await
        .expect("open blob");
    drop(f);
    let p = got.lock().expect("lock").clone();
    assert_eq!(p.as_deref(), Some("7"), "X-Priority");
}

// Segments asks for bitmaps, escapes model and revision, and marks a
// relayed request; a peer too old for /segments is NoSegments.
#[tokio::test]
async fn segments_request_and_no_segments() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let addr = serve({
        let seen = Arc::clone(&seen);
        move |r: Req| {
            seen.lock()
                .expect("lock")
                .push((r.target.clone(), r.header("X-Relayed").map(str::to_string)));
            if r.target.starts_with("/segments/old/") {
                return Resp::new(404, Vec::new());
            }
            let body = br#"{"model":"m","revision":"refs/pr/1","roles":["root"],"files":{"a":{"segments":9,"bits":"AQ=="}}}"#;
            Resp::new(200, body.to_vec())
        }
    })
    .await;
    let c = PeerClient::new(None);
    let ctx = Ctx::default().with_relayed();
    let resp = c
        .segments(&ctx, &addr, "m", "refs/pr/1")
        .await
        .expect("segments");
    assert_eq!(resp.revision, "refs/pr/1");
    assert_eq!(resp.files["a"].bits, Some(vec![1u8]));
    let err = c
        .segments(&Ctx::default(), &addr, "old", "r")
        .await
        .expect_err("old peer");
    assert!(err.is(ErrorKind::NoSegments), "err = {err}");
    let seen = seen.lock().expect("lock").clone();
    assert_eq!(
        seen[0],
        (
            "/segments/m/refs%2Fpr%2F1?bits=1".to_string(),
            Some("1".to_string())
        )
    );
    assert_eq!(seen[1].1, None, "X-Relayed sent without the mark");
}

// A 422 from a peer is a failed consumer checksum, with the peer's text.
#[tokio::test]
async fn open_blob_check_failed() {
    let addr = serve(|_r: Req| {
        Resp::new(
            422,
            b"range offset 0 length 2: consumer checksum does not match\n".to_vec(),
        )
    })
    .await;
    let err = PeerClient::new(None)
        .open_blob(&Ctx::default(), &addr, "m", "r", "f", 0, 1, &[])
        .await
        .expect_err("422");
    assert!(err.is(ErrorKind::CheckFailed), "err = {err}");
    assert_eq!(
        err.to_string(),
        format!("peer {addr}: blob f: range offset 0 length 2: consumer checksum does not match")
    );
}

// Slash revisions (e.g. refs/pr/1) are percent-escaped in manifest, open_blob,
// and relay_blob so they do not split across route segments.
#[tokio::test]
async fn peer_client_escapes_slash_revisions() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let addr = serve({
        let seen = Arc::clone(&seen);
        move |r: Req| {
            seen.lock().expect("lock").push(r.target.clone());
            if r.target.starts_with("/manifest/") {
                let body = br#"{"model":"org/m","revision":"refs/pr/1","files":[]}"#;
                return Resp::new(200, body.to_vec());
            }
            if r.target.starts_with("/blob/") {
                return Resp::new(200, b"ok".to_vec());
            }
            Resp::new(404, Vec::new())
        }
    })
    .await;
    let c = PeerClient::new(None);
    let m = c
        .manifest(&Ctx::default(), &addr, "org/m", "refs/pr/1")
        .await
        .expect("manifest");
    assert_eq!(
        (m.model.as_str(), m.revision.as_str()),
        ("org/m", "refs/pr/1")
    );
    let f = c
        .open_blob(
            &Ctx::default(),
            &addr,
            "org/m",
            "refs/pr/1",
            "sub/a.bin",
            0,
            0,
            &[],
        )
        .await
        .expect("open_blob");
    assert_eq!(read_all(f).await, b"ok");
    let resp = c
        .relay_blob(
            &Ctx::default(),
            &addr,
            "org/m",
            "refs/pr/1",
            "sub/a.bin",
            &reqwest::Method::GET,
            &reqwest::header::HeaderMap::new(),
        )
        .await
        .expect("relay_blob");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let seen = seen.lock().expect("lock").clone();
    assert_eq!(
        seen,
        vec![
            "/manifest/org%2Fm/refs%2Fpr%2F1",
            "/blob/org%2Fm/refs%2Fpr%2F1/sub/a.bin",
            "/blob/org%2Fm/refs%2Fpr%2F1/sub/a.bin",
        ]
    );
}
