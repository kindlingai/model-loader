//! Small-segment encoding, side-file hash, and debounced save tests.

use crate::store::FileAt;
use std::fs;
use std::time::Duration;

use serde_json::Value;

use super::testutil::{temp_dir, with_chunk};
use super::*;

// A file of small segments is saved as held ranges and trust ranges, with
// no segments_done; a file of 64 MiB segments keeps segments_done as
// well. Both load back the same.
#[test]
fn state_encoding() {
    let _c = with_chunk(1 << 20);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let small = FileManifest {
        path: "experts/w.k4".into(),
        size: 100 << 10,
        segment_size: 4 << 10,
        ..Default::default()
    }; // 25 segments
    let big = FileManifest {
        path: "config.json".into(),
        size: 10,
        segment_size: DEFAULT_SEGMENT_SIZE,
        segment_sha256: vec!["x".into()],
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![small.clone(), big.clone()],
        ..Default::default()
    };
    let rs = RevisionState::new(&m);
    for i in [0, 1, 2, 7, 8, 24] {
        rs.mark_segment(&small, i, "", TRUST_ORIGIN);
    }
    rs.set_trust(&small, 8, TRUST_REQUESTER);
    rs.mark_segment(&big, 0, "", TRUST_MANIFEST);
    s.save_state(&rs).unwrap();
    let data = fs::read(dir.path().join("state/m/r1.json")).unwrap();
    let raw: Value = serde_json::from_slice(&data).unwrap();
    for f in raw["files"].as_array().unwrap() {
        let held: Vec<[usize; 2]> = serde_json::from_value(f["held"].clone()).unwrap();
        let done = f.get("segments_done").is_some();
        match f["path"].as_str().unwrap() {
            "experts/w.k4" => {
                assert!(
                    !done && held == vec![[0, 3], [7, 9], [24, 25]],
                    "small file on disk: held {held:?}, segments_done {done}"
                );
                assert!(
                    f.get("trust").is_none(),
                    "small file has a trust entry per segment"
                );
                let tr = serde_json::to_string(&f["trust_runs"]).unwrap();
                assert!(tr.contains(r#""requester":[[8,9]]"#), "trust_runs = {tr}");
            }
            "config.json" => {
                assert!(
                    done && held.len() == 1,
                    "64 MiB file on disk: held {held:?}, segments_done {done}"
                );
            }
            p => panic!("unexpected file {p}"),
        }
    }
    let got = s.load_state(&m).unwrap();
    let fs = got.file_state(&small);
    assert_eq!(fs.segments_done.len(), 25);
    for i in 0..25 {
        let want = match i {
            0 | 1 | 2 | 7 | 24 => TRUST_ORIGIN,
            8 => TRUST_REQUESTER,
            _ => "",
        };
        assert_eq!(fs.trust_of(i), want, "segment {i}");
    }
    assert_ne!(fs.last_used(0), 0, "chunk 0 has no use time");
    assert_eq!(fs.used.len(), 1, "use times: want one per 1 MiB chunk");
}

// State an older version wrote (segments_done, trust per segment, a
// sha256 per segment) loads as before.
#[test]
fn state_legacy() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let fm = FileManifest {
        path: "a".into(),
        size: 30,
        segment_size: 10,
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    let legacy = r#"{"model":"m","revision":"r1","files":[{"path":"a","complete":false,"segments_done":[true,false,true],"segment_sha256":["h0","","h2"],"trust":["origin","","requester"],"used":[5,0,7]}]}"#;
    fs::create_dir_all(dir.path().join("state/m")).unwrap();
    fs::write(dir.path().join("state/m/r1.json"), legacy).unwrap();
    let rs = s.load_state(&m).unwrap();
    let fs = rs.file_state(&fm);
    assert!(
        fs.segments_done == vec![true, false, true]
            && fs.trust_of(0) == TRUST_ORIGIN
            && fs.trust_of(2) == TRUST_REQUESTER
            && fs.segment_hash(&fm, 2) == "h2"
            && fs.last_used(2) == 7,
        "legacy state = {fs:?}"
    );
    // And saves back with what an older consumer reads.
    s.save_state(&rs).unwrap();
    let data = fs::read_to_string(dir.path().join("state/m/r1.json")).unwrap();
    for want in [
        r#""segments_done": ["#,
        r#""held": ["#,
        r#""trust": ["#,
        r#""segment_sha256": ["#,
    ] {
        assert!(data.contains(want), "saved state has no {want}: {data}");
    }
}

// Side-file segment hashes round-trip, read back as "" where none was
// written, and go with the revision.
#[test]
fn segment_hashes_side_file() {
    let _c = with_chunk(1 << 20);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let fm = FileManifest {
        path: "dir/w.k4".into(),
        size: 64 << 10,
        segment_size: 4 << 10,
        ..Default::default()
    };
    let a: [u8; 32] = Sha256::digest(b"a").into();
    let b: [u8; 32] = Sha256::digest(b"b").into();
    s.write_segment_hashes("m", "refs/pr/1", &fm, 3, &[a, b])
        .unwrap();
    let got = s.segment_sums("m", "refs/pr/1", &fm, 2, 4);
    assert!(
        got[0].is_empty() && !got[1].is_empty() && !got[2].is_empty() && got[3].is_empty(),
        "SegmentSums = {got:?}"
    );
    assert_eq!(got[1], hex::encode(a));
    s.remove_revision("m", "refs/pr/1", &[fm.path.as_str()])
        .unwrap();
    // The top directory stays, as for models/.
    fs::metadata(dir.path().join("hashes")).expect("hashes dir");
    let left: Vec<_> = fs::read_dir(dir.path().join("hashes")).unwrap().collect();
    assert!(
        left.is_empty(),
        "hash files left after removing the revision: {left:?}"
    );
}

// Reverify checks each held small segment against its side-file sha256.
#[test]
fn reverify_small_segments() {
    let _c = with_chunk(1 << 20);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    const SEG: usize = 4 << 10;
    let data: Vec<u8> = (0..4 * SEG).map(|i| (i % 253) as u8).collect();
    let fm = FileManifest {
        path: "w".into(),
        size: data.len() as i64,
        segment_size: SEG as i64,
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    let f = s.ensure_file("m", "r1", &fm).unwrap();
    f.write_all_at(&data, 0).unwrap();
    let sums = hash_segments(&f, &fm, 0, 4).unwrap();
    f.write_all_at(b"bad", (2 * SEG + 1) as u64).unwrap(); // segment 2 goes bad
    drop(f);
    s.write_segment_hashes("m", "r1", &fm, 0, &sums).unwrap();
    let rs = RevisionState::new(&m);
    for i in 0..4 {
        rs.mark_segment(&fm, i, "", TRUST_ORIGIN);
    }
    let (dropped, err) = s.reverify(&m, &rs);
    err.unwrap();
    assert_eq!(dropped, 1);
    let fs = rs.file_state(&fm);
    assert!(
        !fs.segments_done[2] && fs.segments_done[3],
        "after reverify: {:?}",
        fs.segments_done
    );
}

fn one_file() -> (FileManifest, Manifest) {
    let fm = FileManifest {
        path: "a".into(),
        size: 30,
        segment_size: 10,
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    (fm, m)
}

// SaveStateSoon writes at most once a second, but always after a failed
// save.
#[test]
fn save_state_soon() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let (fm, m) = one_file();
    let rs = Arc::new(RevisionState::new(&m));
    rs.mark_segment(&fm, 0, "", TRUST_MANIFEST);
    s.save_state_soon(&rs).unwrap();
    rs.mark_segment(&fm, 1, "", TRUST_MANIFEST);
    s.save_state_soon(&rs).unwrap();
    let got = s.load_state(&m).unwrap();
    let fs = got.file_state(&fm);
    assert!(
        fs.segments_done[0] && !fs.segments_done[1],
        "saved {:?}, want only segment 0 (second save within a second)",
        fs.segments_done
    );
    s.save_state(&rs).unwrap();
    let got = s.load_state(&m).unwrap();
    assert!(
        got.file_state(&fm).segments_done[1],
        "SaveState did not write"
    );
}

// A save SaveStateSoon put off is written once the second is up, unless
// the state is closed (its revision removed) first.
#[test]
fn save_state_soon_flush_and_close() {
    // Each queued save holds a revision reference until the flusher finishes.
    let wait_for_flusher = |rs: &Arc<RevisionState>| {
        let deadline = Instant::now() + STATE_SAVE_EVERY + Duration::from_secs(5);
        while Arc::strong_count(rs) > 1 {
            assert!(Instant::now() < deadline, "deferred save did not finish");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let (fm, m) = one_file();
    let rs = Arc::new(RevisionState::new(&m));
    rs.mark_segment(&fm, 0, "", TRUST_MANIFEST);
    s.save_state_soon(&rs).unwrap();
    rs.mark_segment(&fm, 1, "", TRUST_MANIFEST);
    s.save_state_soon(&rs).unwrap(); // put off
    wait_for_flusher(&rs);
    let got = s.load_state(&m).unwrap();
    assert!(
        got.file_state(&fm).segments_done[1],
        "the save put off was not written"
    );

    rs.mark_segment(&fm, 2, "", TRUST_MANIFEST);
    s.save_state_soon(&rs).unwrap();
    rs.mark_segment(&fm, 0, "", TRUST_MANIFEST);
    s.save_state_soon(&rs).unwrap(); // put off
    rs.close();
    s.remove_revision("m", "r1", &["a"]).unwrap();
    wait_for_flusher(&rs);
    assert!(
        fs::metadata(dir.path().join("state/m/r1.json"))
            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound),
        "state of a removed revision written back"
    );
}

#[test]
fn reverify_no_double_count_partial_side_hashes() {
    let _c = with_chunk(1 << 20);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    const SEG: usize = 4 << 10;
    let data: Vec<u8> = (0..4 * SEG).map(|i| (i % 251) as u8).collect();
    let fm = FileManifest {
        path: "w".into(),
        size: data.len() as i64,
        segment_size: SEG as i64,
        sha256: hex::encode(Sha256::digest(&data)),
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    let f = s.ensure_file("m", "r1", &fm).unwrap();
    f.write_all_at(&data, 0).unwrap();
    let sums = hash_segments(&f, &fm, 0, 2).unwrap(); // only segments 0 and 1 have side hashes
    f.write_all_at(b"corrupt", 1).unwrap(); // corrupt segment 0 (also breaks whole-file hash)
    drop(f);
    s.write_segment_hashes("m", "r1", &fm, 0, &sums).unwrap();
    let rs = RevisionState::new(&m);
    for i in 0..4 {
        rs.mark_segment(&fm, i, "", TRUST_ORIGIN);
    }
    assert!(rs.set_complete(&fm));
    let (dropped, err) = s.reverify(&m, &rs);
    err.unwrap();
    assert_eq!(dropped, 4, "must count each dropped segment once");
    assert!(!rs.file_state(&fm).complete);
}

#[test]
fn set_file_state_tracks_lost_and_evict_ignores_corrupt_check_keys() {
    let _c = with_chunk(1);
    let (fm, m) = one_file();
    let rs = RevisionState::new(&m);
    for i in 0..3 {
        rs.mark_segment(&fm, i, "", TRUST_MANIFEST);
    }
    assert!(rs.set_complete(&fm));
    assert_eq!(rs.whole(&fm), (true, 0));

    let mut fs = rs.file_state(&fm);
    fs.complete = false;
    fs.checked.push(format!("{}+10=0000000000000000", i64::MAX));
    fs.checked.push("-5+10=0000000000000000".into());
    fs.checked.push("0+0=0000000000000000".into());
    rs.set_file_state(fs);
    assert_eq!(rs.whole(&fm), (false, 1));

    // Must not panic or overflow on malformed check keys during eviction.
    rs.evict_segment(&fm, 0);
}
