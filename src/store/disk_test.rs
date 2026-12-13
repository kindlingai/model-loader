//! Disk accounting and eviction unit tests.

use crate::store::FileAt;
use std::fs;

use super::testutil::{temp_dir, with_chunk};
use super::*;

#[test]
fn parse_budget_values() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    for (input, want) in [
        ("", 0i64),
        ("0", 0),
        ("1000", 1000),
        ("500G", 500 << 30),
        ("2T", 2 << 40),
        ("1.5GiB", 3 << 29),
        ("64m", 64 << 20),
        ("10KB", 10 << 10),
    ] {
        assert_eq!(
            parse_budget(input, dir.path()),
            Ok(want),
            "ParseBudget({input:?})"
        );
    }
    let half = parse_budget("50%", dir.path()).unwrap();
    assert!(half > 0, "ParseBudget(50%) = {half}");
    for bad in ["-1", "x", "0%", "101%", "5Q", "%"] {
        assert!(
            parse_budget(bad, dir.path()).is_err(),
            "ParseBudget({bad:?}) = nil error"
        );
    }
    assert_eq!(
        parse_budget("5Q", dir.path()).unwrap_err(),
        r#"disk budget "5Q": want bytes (such as 500G) or a percentage (such as 80%)"#
    );
    assert_eq!(
        parse_budget("0%", dir.path()).unwrap_err(),
        r#"disk budget "0%": want a percentage above 0 and at most 100"#
    );
    assert_eq!(
        parse_bytes("x").unwrap_err(),
        r#""x" is not a byte count (such as 500G)"#
    );
}

// Evicting a segment forgets only the checks over it, and frees its
// blocks while the rest of the file reads the same.
#[test]
fn evict_segment() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let st = Store::open(dir.path()).unwrap();
    const SEG: usize = 64 << 10;
    let fm = FileManifest {
        path: "f".into(),
        size: 3 * SEG as i64,
        segment_size: SEG as i64,
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "refs/pr/1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    let rs = RevisionState::new(&m);
    for i in 0..3 {
        rs.mark_segment(&fm, i, "", TRUST_MANIFEST);
    }
    let c0 = RangeCheck {
        offset: 0,
        length: 5,
        xxh64: 0,
    };
    let c1 = RangeCheck {
        offset: SEG as i64 + 5,
        length: 10,
        xxh64: 0,
    };
    rs.add_checked(&fm, &c0);
    rs.add_checked(&fm, &c1);
    rs.evict_segment(&fm, 0);
    let fs = rs.file_state(&fm);
    assert!(
        !fs.segments_done[0] && fs.segments_done[1] && !fs.has_checked(&c0) && fs.has_checked(&c1),
        "state after evicting segment 0 = {fs:?}"
    );
    assert_ne!(fs.last_used(1), 0, "a fetched segment has no use time");

    let f = st.ensure_file(&m.model, &m.revision, &fm).unwrap();
    let data: Vec<u8> = (0..3 * SEG).map(|i| (i % 251) as u8 + 1).collect();
    f.write_all_at(&data, 0).unwrap();
    f.sync_all().unwrap();
    drop(f);
    let before = st.file_allocated(&m.model, &m.revision, "f");
    let r = st.free_segment(&m.model, &m.revision, &fm, 0, false);
    if !cfg!(any(target_os = "linux", target_os = "macos", windows)) {
        assert!(
            r.is_err(),
            "FreeSegment says it freed space it cannot free here"
        );
        return;
    }
    r.unwrap();
    let got = fs::read(st.file_path(&m.model, &m.revision, "f")).unwrap();
    assert!(
        got.len() == 3 * SEG && got[SEG..] == data[SEG..] && got[..SEG].iter().all(|b| *b == 0),
        "after freeing segment 0 the file does not read zeros, then the rest"
    );
    let after = st.file_allocated(&m.model, &m.revision, "f");
    assert!(
        after <= before - SEG as i64,
        "allocated {before} bytes before freeing a {SEG} byte segment, {after} after"
    );
    st.free_segment(&m.model, &m.revision, &fm, 1, true)
        .unwrap();
    assert!(
        fs::metadata(st.file_path(&m.model, &m.revision, "f")).is_err(),
        "file with nothing held left on disk"
    );
    assert_eq!(st.allocated().unwrap(), 0);
    assert_eq!(
        st.revisions().unwrap(),
        vec![],
        "want none (no manifest or state saved)"
    );
    st.save_manifest(&m).unwrap();
    st.save_state(&rs).unwrap();
    // A revision with a slash in it is named as its manifest names it.
    assert_eq!(
        st.revisions().unwrap(),
        vec![RevisionRef::new("m", "refs/pr/1")]
    );
    // Removing revision "refs" leaves "refs/pr/1", under its directory.
    let outer = Manifest {
        model: "m".into(),
        revision: "refs".into(),
        files: vec![FileManifest {
            path: "o".into(),
            size: 1,
            segment_size: SEG as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    st.save_manifest(&outer).unwrap();
    drop(st.ensure_file("m", "refs", &outer.files[0]).unwrap());
    drop(st.ensure_file(&m.model, &m.revision, &fm).unwrap());
    st.remove_revision("m", "refs", &["o"]).unwrap();
    fs::metadata(st.file_path(&m.model, &m.revision, "f"))
        .expect("removing m@refs removed m@refs/pr/1");
    let refs = st.revisions().unwrap();
    assert!(
        refs.len() == 1 && refs[0].revision == "refs/pr/1",
        "Revisions = {refs:?}, want only refs/pr/1"
    );
    st.remove_revision(&m.model, &m.revision, &["f"]).unwrap();
    assert_eq!(st.revisions().unwrap(), vec![], "Revisions after remove");
    let left: Vec<_> = fs::read_dir(dir.path().join("models")).unwrap().collect();
    assert!(left.is_empty(), "directories left under models: {left:?}");
}

// Not in the Go tests: the walk names an error, and a missing models
// directory is no use.
#[test]
fn revisions_and_allocated_errors() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let st = Store::open(dir.path()).unwrap();
    fs::remove_dir(dir.path().join("models")).unwrap();
    assert_eq!(st.allocated().unwrap(), 0);
    fs::remove_dir(dir.path().join("state")).unwrap();
    let err = st.revisions().unwrap_err();
    assert!(
        err.to_string().starts_with("list revisions: lstat ")
            && err
                .to_string()
                .ends_with(&format!("state: {}", crate::catalog::gofmt::NOT_FOUND)),
        "{err}"
    );
    assert!(st.block_size() > 0);
}

#[test]
fn trailing_slash_store_prunes_dirs() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let root_with_slash = format!("{}/", dir.path().display());
    let st = Store::open(&root_with_slash).unwrap();
    let fm = FileManifest {
        path: "sub/a.bin".into(),
        size: 16,
        segment_size: 16,
        ..Default::default()
    };
    let m = Manifest {
        model: "m".into(),
        revision: "refs/pr/1".into(),
        files: vec![fm.clone()],
        ..Default::default()
    };
    st.save_manifest(&m).unwrap();
    drop(st.ensure_file(&m.model, &m.revision, &fm).unwrap());
    st.remove_revision(&m.model, &m.revision, &["sub/a.bin"])
        .unwrap();
    for sub in ["models", "manifests"] {
        let left: Vec<_> = fs::read_dir(dir.path().join(sub)).unwrap().collect();
        assert!(left.is_empty(), "directories left under {sub}: {left:?}");
    }
}

#[test]
fn remove_revision_rejects_traversal() {
    let _c = with_chunk(1);
    let parent = temp_dir();
    let store_dir = parent.path().join("store");
    let victim = parent.path().join("victim.txt");
    fs::write(&victim, "keep").unwrap();
    let st = Store::open(&store_dir).unwrap();

    for (model, rev, paths) in [
        ("..", "r1", vec!["victim.txt"]),
        ("m", "../..", vec!["victim.txt"]),
        ("m", "r1", vec!["../../../../victim.txt"]),
        ("m", "r1", vec!["."]),
    ] {
        let err = st.remove_revision(model, rev, &paths).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
    assert_eq!(fs::read_to_string(&victim).unwrap(), "keep");
}

#[test]
fn parse_min_free_values() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(parse_min_free("", dir.path()), Ok(0));
    assert_eq!(parse_min_free("0", dir.path()), Ok(0));
    assert_eq!(parse_min_free("50G", dir.path()), Ok(50 << 30));
    assert!(parse_min_free("5%", dir.path()).unwrap() > 0);
    assert_eq!(
        parse_min_free("0%", dir.path()).unwrap_err(),
        r#"min free "0%": want a percentage above 0 and at most 100"#
    );
    assert_eq!(
        parse_min_free("5Q", dir.path()).unwrap_err(),
        r#"min free "5Q": want bytes (such as 500G) or a percentage (such as 80%)"#
    );
}
