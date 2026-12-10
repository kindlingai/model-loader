//! Port of `server_test.go`.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use super::blob::parse_range;
use super::segments::held_segments;
use super::testutil::{
    CONTENT, FakeStatus, fake, get, record, send, setup_store, start, with_chunk,
};
use super::*;
use crate::store::{FileManifest, HashInput, Manifest, Store};

fn tmp() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

#[tokio::test]
async fn handle_status() {
    let _c = with_chunk(1);
    let d = tmp();
    let st = Store::open(d.path()).unwrap();
    let resp = StatusResponse {
        node_id: "n1".into(),
        roles: vec!["peer".into()],
        ..Default::default()
    };
    let srv = Server::new(st, Arc::new(FakeStatus(resp)));
    let (addr, _stop) = start(Arc::new(srv)).await;
    let r = get(addr, "/status").await;
    assert_eq!(r.status, 200);
    assert_eq!(
        r.text(),
        "{\"node_id\":\"n1\",\"roles\":[\"peer\"],\"models\":[]}\n"
    );
    assert_eq!(r.header("Content-Type"), "application/json");
}

#[tokio::test]
async fn handle_manifest_found() {
    let _c = with_chunk(1);
    let d = tmp();
    let (st, m) = setup_store(d.path());
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, &format!("/manifest/{}/{}", m.model, m.revision)).await;
    assert_eq!(r.status, 200);
    let got: Manifest = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(got, m);
}

#[tokio::test]
async fn handle_manifest_not_found() {
    let _c = with_chunk(1);
    let d = tmp();
    let st = Store::open(d.path()).unwrap();
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, "/manifest/nope/nope").await;
    assert_eq!(r.status, 404);
    assert_eq!(r.text(), "404 page not found\n");
}

#[tokio::test]
async fn handle_blob_full_file() {
    let _c = with_chunk(1);
    let d = tmp();
    let (st, m) = setup_store(d.path());
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, &format!("/blob/{}/{}/a.txt", m.model, m.revision)).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.body, CONTENT);
    assert_eq!(r.header("Content-Type"), "application/octet-stream");
    assert_eq!(r.header("Accept-Ranges"), "bytes");
}

#[tokio::test]
async fn handle_blob_range() {
    let _c = with_chunk(1);
    let d = tmp();
    let (st, m) = setup_store(d.path());
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let target = format!("/blob/{}/{}/a.txt", m.model, m.revision);
    let r = send(addr, "GET", &target, &[("Range", "bytes=0-4")], b"").await;
    assert_eq!(r.status, 206);
    assert_eq!(r.body, b"hello");
    assert_eq!(r.header("Content-Range"), "bytes 0-4/32");
    assert_eq!(r.header("Content-Length"), "5");
}

#[tokio::test]
async fn handle_blob_unready_range_rejected() {
    let _c = with_chunk(1);
    let d = tmp();
    let st = Store::open(d.path()).unwrap();
    let content = b"0123456789";
    let mut m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a.bin".into(),
            size: content.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(|_| Ok(HashInput::Reader(Box::new(Cursor::new(content)))))
        .unwrap();
    st.save_manifest(&m).unwrap();
    drop(st.ensure_file("m", "r1", &m.files[0]).unwrap());
    // Deliberately leave state at "nothing downloaded yet" (load_state
    // returns fresh empty state when none has been saved).
    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, "/blob/m/r1/a.bin").await;
    assert_eq!(r.status, 416);
    assert_eq!(r.header("Content-Range"), "bytes */10");
}

#[test]
fn parse_range_cases() {
    // (header, size, start, end, has_range, want_err)
    let cases: &[(&str, i64, i64, i64, bool, bool)] = &[
        ("", 100, 0, 99, false, false),
        ("bytes=0-9", 100, 0, 9, true, false),
        ("bytes=10-", 100, 10, 99, true, false),
        ("bytes=-10", 100, 90, 99, true, false),
        ("bytes=90-200", 100, 90, 99, true, false),
        ("bytes=abc-def", 100, 0, 0, false, true),
        ("items=0-9", 100, 0, 0, false, true),
        ("bytes=0-9,20-29", 100, 0, 0, false, true),
        // Suffix range on 0-byte file must be rejected as 416.
        ("bytes=-10", 0, 0, 0, false, true),
        ("bytes=0-0", 0, 0, 0, false, true),
        ("", 0, 0, -1, false, false),
    ];
    for &(header, size, start, end, has_range, want_err) in cases {
        match parse_range(header, size) {
            Err(e) => assert!(want_err, "parse_range({header:?}): err = {e}"),
            Ok(got) => {
                assert!(
                    !want_err,
                    "parse_range({header:?}) = {got:?}, want an error"
                );
                assert_eq!(got, (start, end, has_range), "parse_range({header:?})");
            }
        }
    }
}

#[test]
fn file_path_parent_dirs_exist() {
    let d = tmp();
    let st = Store::open(d.path()).unwrap();
    let fm = FileManifest {
        path: "nested/dir/file.bin".into(),
        size: 1,
        ..Default::default()
    };
    drop(st.ensure_file("m", "r1", &fm).unwrap());
    assert!(st.file_path("m", "r1", "nested/dir/file.bin").exists());
}

#[test]
fn held_ranges_and_has() {
    let done = [true, true, false, false, true, false, true];
    let got = held_ranges(&done);
    assert_eq!(got, vec![[0, 2], [4, 5], [6, 7]]);
    let fs = FileSegments {
        segments: 7,
        held: got,
        bits: None,
    };
    for (i, want) in done.iter().enumerate() {
        assert_eq!(fs.has(i as i64), *want, "has({i})");
    }
    assert!(held_ranges(&[]).is_empty() && held_ranges(&[false]).is_empty());
}

/// An asker that takes bitmaps gets one for a file of many runs, and runs
/// for a file of few; either says the same over JSON.
#[test]
fn held_segments_bits() {
    const N: usize = 200;
    let many: Vec<bool> = (0..N).map(|i| (i / 3) % 4 == 0).collect();
    let few: Vec<bool> = (0..N).map(|i| (10..50).contains(&i)).collect();
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a".into(),
            size: N as i64,
            segment_size: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    for (done, bits, want_bits) in [
        (&many, true, true),
        (&many, false, false),
        (&few, true, false),
    ] {
        let fs = held_segments(done, N, bits).expect("held");
        assert_eq!(fs.bits.is_some(), want_bits, "bits {bits}: {fs:?}");
        let resp = SegmentsResponse {
            model: "m".into(),
            revision: "r1".into(),
            files: BTreeMap::from([("a".to_string(), fs)]),
            ..Default::default()
        };
        let b = crate::store::to_go_json(&resp, false).unwrap();
        let r: SegmentsResponse = serde_json::from_slice(&b).unwrap();
        assert!(
            r.valid(&m),
            "bits {bits}: {} does not read back valid",
            String::from_utf8_lossy(&b)
        );
        for (i, want) in done.iter().enumerate() {
            assert_eq!(r.files["a"].has(i as i64), *want, "bits {bits}: has({i})");
        }
    }
    assert!(
        held_segments(&[false; N], N, true).is_none(),
        "a file with nothing held is answered"
    );
    let fs = FileSegments {
        segments: 3,
        held: Vec::new(),
        bits: Some(vec![0xff]),
    };
    assert!(!fs.has(5), "a bit past the file's segments is held");
}

#[tokio::test]
async fn handle_segments() {
    let _c = with_chunk(1);
    let d = tmp();
    let (st, m) = setup_store(d.path());
    let srv = Server::new(st.clone(), fake());

    let (code, _, body) = record(&srv, "GET", "/segments/m/r1", &[]).await;
    assert_eq!(code, 200);
    let resp: SegmentsResponse = serde_json::from_slice(&body).unwrap();
    let fs = resp.files.get("a.txt").expect("a.txt");
    assert!(
        fs.segments == 1 && fs.has(0),
        "segments = {resp:?}, want a.txt with its one segment held"
    );

    let rs = st.load_state(&m).unwrap();
    let mut f = rs.file_state(&m.files[0]);
    f.segments_done[0] = false;
    f.complete = false;
    rs.set_file_state(f);
    st.save_state(&rs).unwrap();
    let (_, _, body) = record(&srv, "GET", "/segments/m/r1", &[]).await;
    let resp: SegmentsResponse = serde_json::from_slice(&body).unwrap();
    assert!(
        !resp.files.contains_key("a.txt"),
        "segments = {resp:?}, want a file with nothing held left out"
    );

    let (code, _, body) = record(&srv, "GET", "/segments/m/nope", &[]).await;
    let resp: SegmentsResponse = serde_json::from_slice(&body).unwrap();
    assert!(
        code == 200 && resp.files.is_empty(),
        "unknown revision: status = {code}, {resp:?}; want 200 with no files (404 means an older node)"
    );
}

#[test]
fn segments_response_valid() {
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a".into(),
            size: 30,
            segment_size: 10,
            segment_sha256: vec!["x".into(), "y".into(), "z".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let resp = |model: &str, rev: &str, files: Vec<(&str, FileSegments)>| SegmentsResponse {
        model: model.into(),
        revision: rev.into(),
        files: files.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        ..Default::default()
    };
    let fs = |segments: i64, held: Vec<[i64; 2]>, bits: Option<Vec<u8>>| FileSegments {
        segments,
        held,
        bits,
    };
    let good = resp("m", "r1", vec![("a", fs(3, vec![[0, 3]], None))]);
    assert!(good.valid(&m), "a good answer is not valid");
    let bad = [
        ("model", resp("x", "r1", vec![])),
        ("revision", resp("m", "r2", vec![])),
        ("file", resp("m", "r1", vec![("b", fs(3, vec![], None))])),
        ("count", resp("m", "r1", vec![("a", fs(-1, vec![], None))])),
        (
            "range",
            resp("m", "r1", vec![("a", fs(3, vec![[-100, 999999999]], None))]),
        ),
        (
            "empty",
            resp("m", "r1", vec![("a", fs(3, vec![[2, 2]], None))]),
        ),
        (
            "bits",
            resp("m", "r1", vec![("a", fs(3, vec![], Some(vec![7, 0])))]),
        ),
        (
            "both",
            resp("m", "r1", vec![("a", fs(3, vec![[0, 3]], Some(vec![7])))]),
        ),
    ];
    for (name, r) in bad {
        assert!(!r.valid(&m), "{name}: a bad answer is valid");
    }
}

/// Path traversal via percent-encoded `..%2F`, backslashes, NULs, `/` in
/// model, and mismatched manifests must be rejected on /manifest, /segments,
/// and /blob before touching Store.
#[tokio::test]
async fn reject_path_traversal_and_mismatched_manifest() {
    let _c = with_chunk(1);
    let d = tmp();
    let (st, _m) = setup_store(d.path());

    // Place a secret file outside the revision and a spoofed manifest+state
    // inside models/ to reproduce the arbitrary-file-read chain.
    let secret = d.path().join("secret.txt");
    std::fs::write(&secret, b"TOP_SECRET").unwrap();
    let outside_json = d.path().join("probe.json");
    std::fs::write(&outside_json, br#"{"model":"x","revision":"y","files":[]}"#).unwrap();

    // Also craft a manifest inside manifests/evil/rev.json whose metadata does
    // not match its path or contains a traversal file path.
    let evil_dir = d.path().join("manifests").join("evil");
    std::fs::create_dir_all(&evil_dir).unwrap();
    std::fs::write(
        evil_dir.join("mismatch.json"),
        br#"{"model":"other","revision":"mismatch","files":[{"path":"a.txt","size":1,"segment_size":1}]}"#,
    )
    .unwrap();
    std::fs::write(
        evil_dir.join("badpath.json"),
        br#"{"model":"evil","revision":"badpath","files":[{"path":"../../secret.txt","size":10,"segment_size":10}]}"#,
    )
    .unwrap();

    let srv = Server::new(st, fake());
    let (addr, _stop) = start(Arc::new(srv)).await;

    let traversal_targets = [
        // ..%2F traversal on /manifest
        "/manifest/..%2F..%2Fprobe/x",
        "/manifest/m/..%2F..%2Fprobe",
        "/manifest/a%2Fb/r1",
        "/manifest/./r1",
        "/manifest/../r1",
        "/manifest/m/a%5Cb",
        "/manifest/m/a%00b",
        // ..%2F traversal on /segments
        "/segments/..%2Fmodels/r1",
        "/segments/m/..%2Fr1",
        "/segments/a%2Fb/r1",
        "/segments/m/.",
        "/segments/m/..",
        // ..%2F traversal on /blob
        "/blob/..%2Fmodels%2Fm%2Fr1/evil/..%2F..%2Fsecret.txt",
        "/blob/m/..%2Fr1/a.txt",
        "/blob/m/r1/..%2F..%2Fsecret.txt",
        "/blob/m/r1/../../secret.txt",
        "/blob/m/r1/dir/..%2Fsecret.txt",
        "/blob/a%2Fb/r1/a.txt",
        "/blob/m/r1/a%5Cb",
        "/blob/m/r1/a%00b",
    ];
    for target in traversal_targets {
        let r = get(addr, target).await;
        assert_eq!(
            r.status,
            400,
            "GET {target}: status {}, body {:?}, want 400",
            r.status,
            r.text()
        );
    }

    // Mismatched model/revision or invalid manifest file path must not be served.
    for target in [
        "/manifest/evil/mismatch",
        "/manifest/evil/badpath",
        "/blob/evil/mismatch/a.txt",
        "/blob/evil/badpath/a.txt",
    ] {
        let r = get(addr, target).await;
        assert_eq!(r.status, 404, "GET {target}: status {}, want 404", r.status);
    }
}

/// Slash revisions (e.g. `refs/pr/1` percent-encoded as `refs%2Fpr%2F1`) work
/// end-to-end across /manifest, /segments, and /blob.
#[tokio::test]
async fn slash_revision_endpoints() {
    let _c = with_chunk(1);
    let d = tmp();
    let st = Store::open(d.path()).unwrap();
    let mut m = Manifest {
        model: "m".into(),
        revision: "refs/pr/1".into(),
        files: vec![FileManifest {
            path: "sub/a.txt".into(),
            size: CONTENT.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(|_| Ok(HashInput::Reader(Box::new(Cursor::new(CONTENT)))))
        .unwrap();
    st.save_manifest(&m).unwrap();
    let f = st.ensure_file("m", "refs/pr/1", &m.files[0]).unwrap();
    std::os::unix::fs::FileExt::write_all_at(&f, CONTENT, 0).unwrap();
    drop(f);
    let rs = st.load_state(&m).unwrap();
    let mut fs = rs.file_state(&m.files[0]);
    fs.segments_done.iter_mut().for_each(|d| *d = true);
    fs.complete = true;
    rs.set_file_state(fs);
    st.save_state(&rs).unwrap();

    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let rm = get(addr, "/manifest/m/refs%2Fpr%2F1").await;
    assert_eq!(rm.status, 200);
    let got_m: Manifest = serde_json::from_slice(&rm.body).unwrap();
    assert_eq!(got_m.revision, "refs/pr/1");

    let rs_resp = get(addr, "/segments/m/refs%2Fpr%2F1?bits=1").await;
    assert_eq!(rs_resp.status, 200);
    let got_s: SegmentsResponse = serde_json::from_slice(&rs_resp.body).unwrap();
    assert!(got_s.files["sub/a.txt"].has(0));

    let rb = get(addr, "/blob/m/refs%2Fpr%2F1/sub/a.txt").await;
    assert_eq!(rb.status, 200);
    assert_eq!(rb.body, CONTENT);
    assert_eq!(rb.header("Content-Type"), "application/octet-stream");
}

/// A 0-byte file serves 200 with 0 bytes on a plain GET, and 416 on suffix
/// range `bytes=-10`.
#[tokio::test]
async fn empty_file_suffix_range_is_416() {
    let _c = with_chunk(1);
    let d = tmp();
    let st = Store::open(d.path()).unwrap();
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "empty.bin".into(),
            size: 0,
            ..Default::default()
        }],
        ..Default::default()
    };
    st.save_manifest(&m).unwrap();
    drop(st.ensure_file("m", "r1", &m.files[0]).unwrap());
    let rs = st.load_state(&m).unwrap();
    let mut fs = rs.file_state(&m.files[0]);
    fs.complete = true;
    rs.set_file_state(fs);
    st.save_state(&rs).unwrap();

    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let ok = get(addr, "/blob/m/r1/empty.bin").await;
    assert_eq!(ok.status, 200);
    assert!(ok.body.is_empty());
    assert_eq!(ok.header("Content-Length"), "0");

    let bad = send(
        addr,
        "GET",
        "/blob/m/r1/empty.bin",
        &[("Range", "bytes=-10")],
        b"",
    )
    .await;
    assert_eq!(bad.status, 416);
    assert_eq!(bad.header("Content-Range"), "bytes */0");
}

/// A revision whose state could not be saved serves nothing.
#[tokio::test]
async fn blob_unsaved_state_is_503() {
    let _c = with_chunk(1);
    let d = tmp();
    let (st, m) = setup_store(d.path());
    let rs = st.load_state(&m).unwrap();
    let path = st.state_path("m", "r1");
    let _ = std::fs::remove_file(&path);
    std::fs::create_dir(&path).unwrap();
    assert!(st.save_state(&rs).is_err());

    let (addr, _stop) = start(Arc::new(Server::new(st, fake()))).await;
    let r = get(addr, "/blob/m/r1/a.txt").await;
    assert_eq!(r.status, 503);
    assert_eq!(r.text(), "state could not be saved\n");
}
