//! The store files the Go package writes and the ones this port writes are
//! the same bytes, both ways.
//!
//! `testdata/go-store` was written by the Go package with
//! `testdata/storefix/main.go` (`go run ./cmd gen <dir>`, see its header).
//! [`rust_writes_what_go_writes`] builds the same store with the same
//! operations and compares every file; [`go_fixture_round_trip`] reads the
//! Go store and writes it back. Set `MODEL_LOADER_STORE_OUT` to keep the
//! store the Rust test builds, for `go run ./cmd check <dir> <scratch>`,
//! which loads it with the Go package and checks Go writes it back the
//! same.

use std::fs;
use std::path::{Path, PathBuf};

use super::testutil::{temp_dir, with_chunk};
use super::*;

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src/store/testdata/go-store")
}

const REVISIONS: [(&str, &str); 3] = [("glm", "main"), ("glm", "refs/pr/1"), ("empty", "v1")];

/// `b` with the value of every `"updated_at"` replaced, as it is the time
/// of the save.
fn normal(b: &[u8]) -> String {
    let s = String::from_utf8(b.to_vec()).unwrap();
    let key = "\"updated_at\":";
    let mut out = String::new();
    let mut rest = s.as_str();
    while let Some(i) = rest.find(key) {
        out.push_str(&rest[..i + key.len()]);
        let after = rest[i + key.len()..].trim_start_matches(' ');
        let after = after.strip_prefix('"').unwrap();
        let end = after.find('"').unwrap();
        out.push_str("\"-\"");
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let t = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &t);
        } else {
            fs::copy(e.path(), t).unwrap();
        }
    }
}

fn state_file(dir: &Path, model: &str, revision: &str) -> Vec<u8> {
    fs::read(dir.join(format!("state/{model}/{revision}.json"))).unwrap()
}

fn manifest_file(dir: &Path, model: &str, revision: &str) -> Vec<u8> {
    fs::read(dir.join(format!("manifests/{model}/{revision}.json"))).unwrap()
}

// The Go store loads, and writes back the same bytes: manifests exactly,
// state exactly but for the time of the save.
#[test]
fn go_fixture_round_trip() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let dir = temp_dir();
    copy_tree(&fixture(), dir.path());
    let s = Store::open(dir.path()).unwrap();
    let mut refs = s.revisions().unwrap();
    refs.sort();
    let mut want: Vec<RevisionRef> = REVISIONS
        .iter()
        .map(|(m, r)| RevisionRef::new(*m, *r))
        .collect();
    want.sort();
    assert_eq!(refs, want);
    for (model, revision) in REVISIONS {
        let m = s.load_manifest(model, revision).unwrap();
        m.validate().unwrap();
        let go_manifest = manifest_file(dir.path(), model, revision);
        assert_eq!(
            String::from_utf8(to_go_json(&m, true).unwrap()).unwrap(),
            String::from_utf8(go_manifest).unwrap(),
            "manifest {model}@{revision}"
        );
        let go_state = state_file(dir.path(), model, revision);
        let rs = s.load_state(&m).unwrap();
        let (snap, small) = rs.json_copy();
        assert_eq!(
            String::from_utf8(to_go_json(&snap, !small).unwrap()).unwrap(),
            String::from_utf8(go_state.clone()).unwrap(),
            "state {model}@{revision}, as loaded"
        );
        s.save_manifest(&m).unwrap();
        s.save_state(&rs).unwrap();
        assert_eq!(
            manifest_file(dir.path(), model, revision),
            manifest_file(&fixture(), model, revision)
        );
        assert_eq!(
            normal(&state_file(dir.path(), model, revision)),
            normal(&go_state)
        );
    }

    // What the Go state says, read through this port.
    let m = s.load_manifest("glm", "main").unwrap();
    let rs = s.load_state(&m).unwrap();
    assert_eq!(rs.last_source(), "peer:10.0.0.2:7762");
    let fs = rs.file_state(&m.files[1]);
    assert_eq!(fs.segments_done, vec![true, true, false, true]);
    assert_eq!(
        (0..4).map(|i| fs.trust_of(i)).collect::<Vec<_>>(),
        vec![TRUST_ORIGIN, TRUST_MANIFEST, "", TRUST_REQUESTER]
    );
    assert_eq!(fs.segment_hash(&m.files[1], 3), "d".repeat(64));
    let c = RangeCheck {
        offset: 5,
        length: 10,
        xxh64: 0xdeadbeef,
    };
    assert!(fs.has_checked(&c));
    assert!(rs.whole(&m.files[0]).0 && rs.whole(&m.files[2]).0 && !rs.whole(&m.files[1]).0);
    assert!(rs.range_ready(&m.files[1], 0, 2 * DEFAULT_SEGMENT_SIZE));
    assert!(!rs.range_ready(&m.files[1], 0, 2 * DEFAULT_SEGMENT_SIZE + 1));

    let m = s.load_manifest("glm", "refs/pr/1").unwrap();
    let rs = s.load_state(&m).unwrap();
    let small = &m.files[0];
    let fs = rs.file_state(small);
    assert_eq!(fs.segments_done.len(), 25);
    assert_eq!(
        runs(&fs.segments_done),
        vec![[0, 1], [2, 4], [7, 9], [24, 25]]
    );
    assert_eq!(fs.trust_of(3), TRUST_MANIFEST);
    assert_eq!(fs.trust_of(8), TRUST_REQUESTER);
    assert_eq!(fs.trust_of(7), TRUST_ORIGIN);
    let sums = s.segment_sums("glm", "refs/pr/1", small, 1, 3);
    assert_eq!(sums[0], "");
    assert_eq!(sums[1], hex::encode(Sha256::digest(b"2")));
    assert_eq!(sums[2], hex::encode(Sha256::digest(b"3")));
    assert!(rs.file_state(&m.files[1]).whole_failed);
    assert!(
        !rs.range_ready(&m.files[1], 0, 1),
        "whole_failed is not served"
    );
}

/// Sets every file's use times to fixed values, as the Go generator does.
fn fix_used(rs: &RevisionState, m: &Manifest) {
    for (k, fm) in m.files.iter().enumerate() {
        let mut fs = rs.file_state(fm);
        if fs.used.is_empty() {
            continue;
        }
        for (c, u) in fs.used.iter_mut().enumerate() {
            if *u != 0 {
                *u = 1_700_000_000 + 100 * k as i64 + c as i64;
            }
        }
        rs.set_file_state(fs);
    }
}

/// The store `storefix gen` writes, written by this port.
fn build(dir: &Path) {
    let s = Store::open(dir).unwrap();
    let cfg = b"{\"a\": 1}\n\n";
    let cfg_sum = hex::encode(Sha256::digest(cfg));
    let big = FileManifest {
        path: "config.json".into(),
        size: cfg.len() as i64,
        sha256: cfg_sum.clone(),
        segment_size: DEFAULT_SEGMENT_SIZE,
        segment_sha256: vec![cfg_sum],
    };
    let hashless = FileManifest {
        path: "model-00001.safetensors".into(),
        size: 3 * DEFAULT_SEGMENT_SIZE + 5,
        sha256: "f".repeat(64),
        segment_size: DEFAULT_SEGMENT_SIZE,
        ..Default::default()
    };
    let empty = FileManifest {
        path: "a&b/<x>.txt".into(),
        size: 0,
        sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into(),
        ..Default::default()
    };
    let m1 = Manifest {
        model: "glm".into(),
        revision: "main".into(),
        commit: "0123456789abcdef0123456789abcdef01234567".into(),
        files: vec![big.clone(), hashless.clone(), empty.clone()],
    };
    m1.validate().unwrap();
    s.save_manifest(&m1).unwrap();
    let rs = RevisionState::new(&m1);
    rs.set_last_source("peer:10.0.0.2:7762");
    rs.mark_segment(&big, 0, "", TRUST_MANIFEST);
    rs.set_complete(&big);
    rs.mark_segment(&hashless, 0, &"a".repeat(64), TRUST_ORIGIN);
    rs.mark_segment(&hashless, 1, &"b".repeat(64), TRUST_MANIFEST);
    rs.mark_segment(&hashless, 3, &"d".repeat(64), TRUST_ORIGIN);
    rs.set_trust(&hashless, 3, TRUST_REQUESTER);
    rs.add_checked(
        &hashless,
        &RangeCheck {
            offset: 5,
            length: 10,
            xxh64: 0xdeadbeef,
        },
    );
    rs.add_checked(
        &hashless,
        &RangeCheck {
            offset: 3 * DEFAULT_SEGMENT_SIZE,
            length: 5,
            xxh64: 1,
        },
    );
    rs.set_complete(&empty);
    fix_used(&rs, &m1);
    s.save_state(&rs).unwrap();

    let small = FileManifest {
        path: "experts/w.k4".into(),
        size: 100 << 10,
        sha256: "e".repeat(64),
        segment_size: 4 << 10,
        ..Default::default()
    };
    let m2 = Manifest {
        model: "glm".into(),
        revision: "refs/pr/1".into(),
        files: vec![small.clone(), big.clone()],
        ..Default::default()
    };
    m2.validate().unwrap();
    s.save_manifest(&m2).unwrap();
    let rs2 = RevisionState::new(&m2);
    for i in [0, 1, 2, 7, 8, 24] {
        rs2.mark_segment(&small, i, "", TRUST_ORIGIN);
    }
    rs2.set_trust(&small, 8, TRUST_REQUESTER);
    rs2.mark_segment(&small, 3, "", TRUST_MANIFEST);
    rs2.drop_segment(&small, 1);
    rs2.add_checked(
        &small,
        &RangeCheck {
            offset: 7 << 12,
            length: 8 << 10,
            xxh64: 0x0123456789abcdef,
        },
    );
    rs2.mark_segment(&big, 0, "", TRUST_MANIFEST);
    rs2.set_whole_failed(&big);
    fix_used(&rs2, &m2);
    let sums: [[u8; 32]; 2] = [Sha256::digest(b"2").into(), Sha256::digest(b"3").into()];
    s.write_segment_hashes("glm", "refs/pr/1", &small, 2, &sums)
        .unwrap();
    s.save_state(&rs2).unwrap();

    let m3 = Manifest {
        model: "empty".into(),
        revision: "v1".into(),
        ..Default::default()
    };
    s.save_manifest(&m3).unwrap();
    s.save_state(&RevisionState::new(&m3)).unwrap();
}

// The same operations write the same files as the Go package.
#[test]
fn rust_writes_what_go_writes() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    let tmp = temp_dir();
    let dir = match std::env::var_os("MODEL_LOADER_STORE_OUT") {
        Some(d) => PathBuf::from(d),
        None => tmp.path().to_path_buf(),
    };
    build(&dir);
    for (model, revision) in REVISIONS {
        assert_eq!(
            String::from_utf8(manifest_file(&dir, model, revision)).unwrap(),
            String::from_utf8(manifest_file(&fixture(), model, revision)).unwrap(),
            "manifest {model}@{revision}"
        );
        assert_eq!(
            normal(&state_file(&dir, model, revision)),
            normal(&state_file(&fixture(), model, revision)),
            "state {model}@{revision}"
        );
    }
    let side = "hashes/glm/refs/pr/1.d/experts/w.k4.sha256";
    assert_eq!(
        fs::read(dir.join(side)).unwrap(),
        fs::read(fixture().join(side)).unwrap()
    );
}
