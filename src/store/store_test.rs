//! Store unit tests.

use crate::store::FileAt;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Cursor, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};

use super::testutil::{temp_dir, with_chunk};
use super::*;

fn open_rel(dir: &Path) -> impl FnMut(&str) -> io::Result<HashInput> + '_ {
    move |rel| Ok(HashInput::File(File::open(dir.join(rel))?))
}

fn from_bytes(content: &[u8]) -> impl FnMut(&str) -> io::Result<HashInput> + '_ {
    move |_| Ok(HashInput::Reader(Box::new(Cursor::new(content.to_vec()))))
}

#[test]
fn manifest_build_segment_hashes_and_verify() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let content = vec![b'a'; DEFAULT_SEGMENT_SIZE as usize + 100]; // spans two segments
    fs::write(dir.path().join("weights.bin"), &content).unwrap();
    let mut m = Manifest {
        model: "m".into(),
        revision: "r".into(),
        files: vec![FileManifest {
            path: "weights.bin".into(),
            size: content.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(open_rel(dir.path())).unwrap();
    let fm = &m.files[0];
    assert_eq!(fm.num_segments(), 2);
    assert_eq!(fm.segment_sha256.len(), 2);
    let f = File::open(dir.path().join("weights.bin")).unwrap();
    for i in 0..fm.num_segments() {
        assert!(verify_segment(&f, fm, i).unwrap(), "VerifySegment({i})");
    }
    assert!(verify_whole_file(&f, fm).unwrap());
}

#[test]
fn verify_segment_detects_corruption() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let content = vec![b'b'; 1024];
    let path = dir.path().join("f.bin");
    fs::write(&path, &content).unwrap();
    let mut m = Manifest {
        model: "m".into(),
        revision: "r".into(),
        files: vec![FileManifest {
            path: "f.bin".into(),
            size: content.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(open_rel(dir.path())).unwrap();
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    f.write_all_at(b"X", 0).unwrap();
    assert!(
        !verify_segment(&f, &m.files[0], 0).unwrap(),
        "corrupted data verified"
    );
}

// A file holding the right bytes followed by stale extra bytes is not the
// manifest's file, even though its first fm.size bytes hash correctly.
#[test]
fn verify_whole_file_rejects_trailing_bytes() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let content = vec![b'c'; 1024];
    let path = dir.path().join("f.bin");
    fs::write(&path, &content).unwrap();
    let mut m = Manifest {
        model: "m".into(),
        revision: "r".into(),
        files: vec![FileManifest {
            path: "f.bin".into(),
            size: content.len() as i64,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(open_rel(dir.path())).unwrap();
    let mut longer = content.clone();
    longer.extend_from_slice(b"stale tail");
    fs::write(&path, &longer).unwrap();
    let f = File::open(&path).unwrap();
    assert!(
        !verify_whole_file(&f, &m.files[0]).unwrap(),
        "a file with trailing bytes verified"
    );
}

#[test]
fn store_manifest_round_trip() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a.bin".into(),
            size: 10,
            sha256: "deadbeef".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(!s.has_manifest("m", "r1"), "HasManifest true before save");
    s.save_manifest(&m).unwrap();
    assert!(s.has_manifest("m", "r1"), "HasManifest false after save");
    let got = s.load_manifest("m", "r1").unwrap();
    assert_eq!(got, m);
    let err = s.load_manifest("m", "r2").unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    assert!(
        err.to_string()
            .ends_with(&format!("r2.json: {}", crate::catalog::gofmt::NOT_FOUND)),
        "{err}"
    );
}

#[test]
fn store_state_round_trip() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a.bin".into(),
            size: DEFAULT_SEGMENT_SIZE * 2,
            segment_size: DEFAULT_SEGMENT_SIZE,
            segment_sha256: vec!["h0".into(), "h1".into()],
            ..Default::default()
        }],
        ..Default::default()
    };
    let rs = s.load_state(&m).unwrap();
    assert!(!rs.complete(), "fresh state reports Complete");
    let mut fs = rs.file_state(&m.files[0]);
    fs.segments_done[0] = true;
    fs.segments_done[1] = true;
    fs.complete = true;
    rs.set_file_state(fs);
    s.save_state(&rs).unwrap();

    let got = s.load_state(&m).unwrap();
    assert!(got.complete(), "saved state does not report Complete");
    assert_eq!(got.bytes_done(&m), DEFAULT_SEGMENT_SIZE * 2);
}

#[test]
fn ready_ranges_coalesces() {
    let _c = with_chunk(1);
    let fm = FileManifest {
        path: "a.bin".into(),
        size: 300,
        segment_size: 100,
        segment_sha256: vec!["h0".into(), "h1".into(), "h2".into()],
        ..Default::default()
    };
    let fs = FileState::new("a.bin", vec![true, true, false]);
    assert_eq!(fs.ready_ranges(&fm), vec![Range { start: 0, end: 200 }]);
    let fs2 = FileState::new("a.bin", vec![true, false, true]);
    assert_eq!(
        fs2.ready_ranges(&fm),
        vec![
            Range { start: 0, end: 100 },
            Range {
                start: 200,
                end: 300
            }
        ]
    );
}

#[test]
fn ensure_file_truncates_to_size() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let fm = FileManifest {
        path: "sub/dir/a.bin".into(),
        size: 4096,
        ..Default::default()
    };
    let f = s.ensure_file("m", "r1", &fm).unwrap();
    assert_eq!(f.metadata().unwrap().len(), 4096);

    #[cfg(unix)]
    check_created_modes(&s, &dir, &f);
}

/// Compares the modes of the store's directories and files against a
/// reference dir/file created with the same modes under the current process
/// umask, without mutating process-global umask.
#[cfg(unix)]
fn check_created_modes(s: &Store, dir: &tempfile::TempDir, f: &fs::File) {
    let ref_dir = dir.path().join("ref_dir");
    fs::DirBuilder::new().mode(0o755).create(&ref_dir).unwrap();
    let want_dir_mode = fs::metadata(&ref_dir).unwrap().permissions().mode() & 0o777;
    let ref_file = dir.path().join("ref_file");
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o644)
        .open(&ref_file)
        .unwrap();
    let want_file_mode = fs::metadata(&ref_file).unwrap().permissions().mode() & 0o777;

    let mode = fs::metadata(s.file_path("m", "r1", "sub/dir"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, want_dir_mode);
    let mode = f.metadata().unwrap().permissions().mode();
    assert_eq!(mode & 0o777, want_file_mode);
}

#[cfg(unix)]
#[test]
fn ensure_file_rejects_symlink() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let other = temp_dir();
    let outside = other.path().join("outside.bin");
    fs::write(&outside, b"keep").unwrap();
    let dest = s.file_path("m", "r1", "a.bin");
    fs::create_dir_all(dest.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&outside, &dest).unwrap();

    let fm = FileManifest {
        path: "a.bin".into(),
        size: 4096,
        ..Default::default()
    };
    assert!(
        s.ensure_file("m", "r1", &fm).is_err(),
        "ensure_file followed symlink"
    );
    assert_eq!(fs::read(&outside).unwrap(), b"keep");
}

#[test]
fn store_rejects_path_traversal() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let fm = FileManifest {
        path: "a.bin".into(),
        size: 10,
        ..Default::default()
    };
    for bad_model in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
        assert!(!Store::valid_model(bad_model), "{bad_model:?}");
        assert!(s.load_manifest(bad_model, "r1").is_err());
        assert!(!s.has_manifest(bad_model, "r1"));
        assert!(s.ensure_file(bad_model, "r1", &fm).is_err());
        assert_eq!(s.model_dir(bad_model, "r1"), PathBuf::new());
        assert_eq!(s.file_path(bad_model, "r1", "a.bin"), PathBuf::new());
    }
    for bad_rev in [
        "", ".", "..", "/r1", "r1/", "a/../b", "a/./b", "a//b", "a\\b", "r1\0x",
    ] {
        assert!(!Store::valid_revision(bad_rev), "{bad_rev:?}");
        assert!(s.load_manifest("m", bad_rev).is_err());
        assert!(!s.has_manifest("m", bad_rev));
        assert!(s.ensure_file("m", bad_rev, &fm).is_err());
        assert_eq!(s.model_dir("m", bad_rev), PathBuf::new());
    }
    for bad_path in [
        "",
        ".",
        "..",
        "/etc/passwd",
        "a/",
        "../a",
        "a/../b",
        "a/./b",
        "a//b",
        "a\\b",
        "a\0b",
    ] {
        assert!(!Store::valid_rel_path(bad_path), "{bad_path:?}");
        let bad_fm = FileManifest {
            path: bad_path.into(),
            size: 10,
            ..Default::default()
        };
        assert!(s.ensure_file("m", "r1", &bad_fm).is_err());
        assert_eq!(s.file_path("m", "r1", bad_path), PathBuf::new());
    }
}

// Reverify drops a held segment whose bytes on disk no longer match, and
// keeps the rest.
#[test]
fn reverify_drops_corrupt_segment() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let content = vec![b'q'; 30];
    let mut m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "w.bin".into(),
            size: 30,
            segment_size: 10,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.build_segment_hashes(from_bytes(&content)).unwrap();
    assert_eq!(
        m.files[0].num_segments(),
        3,
        "BuildSegmentHashes keeps a preset SegmentSize"
    );
    let f = s.ensure_file("m", "r1", &m.files[0]).unwrap();
    f.write_all_at(&content, 0).unwrap();
    f.write_all_at(b"X", 15).unwrap(); // corrupt segment 1
    drop(f);
    let rs = RevisionState::new(&m);
    let mut fs = rs.file_state(&m.files[0]);
    fs.segments_done = vec![true, true, true];
    fs.complete = true;
    rs.set_file_state(fs);

    let (dropped, err) = s.reverify(&m, &rs);
    err.unwrap();
    assert_eq!(dropped, 1);
    let got = s.load_state(&m).unwrap();
    let fs = got.file_state(&m.files[0]);
    assert!(
        !fs.complete && fs.segments_done == vec![true, false, true],
        "saved state = {fs:?}, want only segment 1 dropped and not complete"
    );

    fs::remove_file(s.file_path("m", "r1", "w.bin")).unwrap();
    let (dropped, err) = s.reverify(&m, &got);
    err.unwrap();
    assert_eq!(dropped, 2, "Reverify of a deleted file");
}

#[test]
fn manifest_validate() {
    let _c = with_chunk(1);
    let ok = FileManifest {
        path: "dir/a.bin".into(),
        size: 25,
        segment_size: 10,
        segment_sha256: vec!["h0".into(), "h1".into(), "h2".into()],
        ..Default::default()
    };
    let man = |files: Vec<FileManifest>, commit: &str| Manifest {
        model: "m".into(),
        revision: "r1".into(),
        commit: commit.into(),
        files,
    };
    let empty = FileManifest {
        path: "empty".into(),
        ..Default::default()
    };
    man(vec![ok.clone(), empty], "").validate().unwrap();
    let fm = |path: &str, size: i64, seg: i64, hashes: &[&str]| FileManifest {
        path: path.into(),
        size,
        segment_size: seg,
        segment_sha256: hashes.iter().map(|h| h.to_string()).collect(),
        ..Default::default()
    };
    for (name, f) in [
        ("too few hashes", fm("a", 25, 10, &["h0", "h1"])),
        ("no seg size", fm("a", 25, 0, &["h0"])),
        ("negative size", fm("a", -1, 0, &[])),
        ("dot", fm(".", 0, 0, &[])),
        ("dotdot", fm("../etc/passwd", 0, 0, &[])),
        ("inner dotdot", fm("a/../../b", 0, 0, &[])),
        ("absolute", fm("/etc/passwd", 0, 0, &[])),
        ("unclean", fm("a//b", 0, 0, &[])),
        ("empty path", fm("", 0, 0, &[])),
        ("backslash", fm("a\\..\\b", 0, 0, &[])),
        ("nul byte", fm("a\0b", 0, 0, &[])),
    ] {
        assert!(
            man(vec![f], "").validate().is_err(),
            "{name}: Validate = nil"
        );
    }
    for bad_model in ["", ".", "..", "a/b", "a\\b", "a\0b"] {
        let mut m = man(vec![ok.clone()], "");
        m.model = bad_model.into();
        assert!(m.validate().is_err(), "model {bad_model:?}");
    }
    for bad_rev in ["", ".", "..", "/r1", "r1/", "a/../b", "a\\b", "r1\0x"] {
        let mut m = man(vec![ok.clone()], "");
        m.revision = bad_rev.into();
        assert!(m.validate().is_err(), "revision {bad_rev:?}");
    }
    assert_eq!(
        man(vec![ok.clone(), ok.clone()], "")
            .validate()
            .unwrap_err(),
        r#"manifest m@r1: duplicate path "dir/a.bin""#
    );
    for c in [
        "0123456789abcdef0123456789abcdef01234567".to_string(),
        "ab".repeat(32),
    ] {
        man(vec![ok.clone()], &c).validate().unwrap();
    }
    for c in [
        "main".to_string(),
        "../../other/resolve/main".into(),
        "0123456789abcdef0123456789abcdef0123456".into(),
        "zz".repeat(20),
    ] {
        assert!(
            man(vec![ok.clone()], &c).validate().is_err(),
            "commit {c:?}"
        );
    }
    assert_eq!(
        man(vec![ok.clone()], "main").validate().unwrap_err(),
        r#"manifest m@r1: invalid commit "main""#
    );
}

// Sizes near i64::MAX must not overflow the segment count, and a file may
// not have so many segments that per-segment state has no bound.
#[test]
fn manifest_validate_overflow() {
    let _c = with_chunk(1);
    let max = i64::MAX;
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a".into(),
            size: max,
            segment_size: max,
            ..Default::default()
        }],
        ..Default::default()
    };
    m.validate().unwrap();
    assert_eq!(m.files[0].num_segments(), 1);
    let m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        files: vec![FileManifest {
            path: "a".into(),
            size: max,
            segment_size: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(
        m.validate().is_err(),
        "Validate = nil for a file with i64::MAX segments"
    );
}

fn seed_held(
    s: &Store,
    files: &HashMap<&str, Vec<u8>>,
    order: &[&str],
) -> (Manifest, RevisionState) {
    let mut m = Manifest {
        model: "m".into(),
        revision: "r1".into(),
        ..Default::default()
    };
    for p in order {
        m.files.push(FileManifest {
            path: p.to_string(),
            size: files[p].len() as i64,
            segment_size: 10,
            ..Default::default()
        });
    }
    m.build_segment_hashes(|p| Ok(HashInput::Reader(Box::new(Cursor::new(files[p].clone())))))
        .unwrap();
    let rs = RevisionState::new(&m);
    for fm in &m.files {
        let f = s.ensure_file("m", "r1", fm).unwrap();
        f.write_all_at(&files[fm.path.as_str()], 0).unwrap();
        let mut fs = rs.file_state(fm);
        fs.segments_done.iter_mut().for_each(|d| *d = true);
        fs.complete = true;
        rs.set_file_state(fs);
    }
    (m, rs)
}

// A file that cannot be opened must not stop Reverify from saving what it
// found bad in the files before it.
#[cfg(unix)]
#[test]
fn reverify_saves_before_later_failure() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let files = HashMap::from([("a.bin", vec![b'a'; 20]), ("b.bin", vec![b'b'; 20])]);
    let (m, rs) = seed_held(&s, &files, &["a.bin", "b.bin"]);
    let f = OpenOptions::new()
        .write(true)
        .open(s.file_path("m", "r1", "a.bin"))
        .unwrap();
    f.write_all_at(b"X", 3).unwrap();
    drop(f);
    let bp = s.file_path("m", "r1", "b.bin");
    fs::remove_file(&bp).unwrap();
    std::os::unix::fs::symlink(&bp, &bp).unwrap(); // a loop: open fails, not with ENOENT
    let (_, err) = s.reverify(&m, &rs);
    err.unwrap();
    let got = s.load_state(&m).unwrap();
    let fs = got.file_state(&m.files[0]);
    assert!(
        !fs.complete && !fs.segments_done[0],
        "a.bin state {fs:?}: the corrupt segment is still held"
    );
    let fs = got.file_state(&m.files[1]);
    assert!(
        !fs.complete && !fs.segments_done[0] && !fs.segments_done[1],
        "b.bin state {fs:?}: an unreadable file is still held"
    );
}

// A file that grew or shrank on disk is no longer complete, and is put
// back to its manifest size.
#[test]
fn reverify_file_size_changed() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let files = HashMap::from([("a.bin", vec![b'a'; 30])]);
    let (m, rs) = seed_held(&s, &files, &["a.bin"]);
    let p = s.file_path("m", "r1", "a.bin");
    let mut f = OpenOptions::new().append(true).open(&p).unwrap();
    f.write_all(b"extra").unwrap();
    drop(f);
    s.reverify(&m, &rs).1.unwrap();
    assert!(
        !rs.file_state(&m.files[0]).complete,
        "a grown file is still complete"
    );
    assert_eq!(fs::metadata(&p).unwrap().len(), 30);

    File::options()
        .write(true)
        .open(&p)
        .unwrap()
        .set_len(10)
        .unwrap();
    s.reverify(&m, &rs).1.unwrap();
    let fs = rs.file_state(&m.files[0]);
    assert_eq!(
        fs.segments_done,
        vec![true, false, false],
        "want only segment 0 kept after truncation"
    );
    assert_eq!(fs::metadata(&p).unwrap().len(), 30, "sparse, full size");
}

// Reverify does not follow a symlink out of the store, so it neither reads
// nor truncates what it points to.
#[cfg(unix)]
#[test]
fn reverify_ignores_symlink() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let files = HashMap::from([("a.bin", vec![b'a'; 30])]);
    let (m, rs) = seed_held(&s, &files, &["a.bin"]);
    let other = temp_dir();
    let outside = other.path().join("important");
    let text = "0123456789IMPORTANT0123456789IMPORTANT";
    fs::write(&outside, text).unwrap();
    let p = s.file_path("m", "r1", "a.bin");
    fs::remove_file(&p).unwrap();
    std::os::unix::fs::symlink(&outside, &p).unwrap();
    s.reverify(&m, &rs).1.unwrap();
    assert_eq!(
        fs::read_to_string(&outside).unwrap(),
        text,
        "outside file changed"
    );
    let fs = rs.file_state(&m.files[0]);
    assert!(
        !fs.complete && !fs.segments_done[0],
        "a symlinked file is still held: {fs:?}"
    );
}

// Segment bounds never overflow, even for sizes near i64::MAX.
#[test]
fn segment_bounds_no_overflow() {
    let _c = with_chunk(1);
    let max = i64::MAX;
    let fm = FileManifest {
        size: max,
        segment_size: max - 1,
        segment_sha256: vec!["a".into(), "b".into()],
        ..Default::default()
    };
    assert_eq!(fm.segment_bounds(1), (max - 1, max));
    assert_eq!(fm.segment_bounds(usize::MAX), (max, max));
}

// A failed state save is remembered until a save succeeds, and leaves no
// state file behind.
#[cfg(unix)]
#[test]
fn state_saved() {
    let _c = with_chunk(1);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let files = HashMap::from([("a.bin", b"aaaa".to_vec())]);
    let (m, rs) = seed_held(&s, &files, &["a.bin"]);
    assert!(
        s.state_saved("m", "r1"),
        "StateSaved = false before any failure"
    );
    let sd = dir.path().join("state");
    fs::set_permissions(&sd, fs::Permissions::from_mode(0o500)).unwrap();
    let _ = fs::remove_dir_all(sd.join("m"));
    if s.save_state(&rs).is_ok() {
        fs::set_permissions(&sd, fs::Permissions::from_mode(0o755)).unwrap();
        eprintln!("state dir still writable (running as root?): skipped");
        return;
    }
    assert!(
        !s.state_saved("m", "r1"),
        "StateSaved = true after a failed save"
    );
    fs::set_permissions(&sd, fs::Permissions::from_mode(0o755)).unwrap();
    s.save_state(&rs).unwrap();
    assert!(
        s.state_saved("m", "r1"),
        "StateSaved = false after a good save"
    );

    // A save that fails removes the old file, which may mark held a
    // segment since found bad: a consumer reading the store then sees
    // nothing held. The next good save writes it again.
    let path = s.checked_state_path("m", "r1").unwrap();
    s.fail_state_write
        .store(true, std::sync::atomic::Ordering::SeqCst);
    rs.drop_segment(&m.files[0], 0);
    assert!(
        s.save_state(&rs).is_err(),
        "SaveState = nil with injected write failure"
    );
    assert!(
        fs::metadata(&path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound),
        "stale state file still there after a failed save"
    );
    s.fail_state_write
        .store(false, std::sync::atomic::Ordering::SeqCst);
    s.save_state(&rs).unwrap();
    fs::metadata(&path).expect("state file not written again");
}

// A segment of a hashless file keeps its sha256 whatever its trust, so a
// copier or a re-verify can check it.
#[test]
fn mark_segment_keeps_hash_for_manifest_trust() {
    let _c = with_chunk(1);
    let fm = FileManifest {
        path: "a".into(),
        size: 20,
        segment_size: 10,
        ..Default::default()
    };
    let rs = RevisionState::new(&Manifest {
        files: vec![fm.clone()],
        ..Default::default()
    });
    rs.mark_segment(&fm, 1, "abc", TRUST_MANIFEST);
    assert_eq!(rs.file_state(&fm).segment_hash(&fm, 1), "abc");
}

// Not in the Go tests: CopyFile and CopySegmentHashes, which the Go
// package covers through the daemon's dedup tests.
#[test]
fn copy_file_and_segment_hashes() {
    let _c = with_chunk(1 << 20);
    let dir = temp_dir();
    let s = Store::open(dir.path()).unwrap();
    let fm = FileManifest {
        path: "w".into(),
        size: 3 * 4096 + 7,
        segment_size: 4096,
        ..Default::default()
    };
    let data: Vec<u8> = (0..fm.size).map(|i| (i % 251) as u8).collect();
    let f = s.ensure_file("m", "a", &fm).unwrap();
    f.write_all_at(&data, 0).unwrap();
    let sums = hash_segments(&f, &fm, 0, fm.num_segments()).unwrap();
    s.write_segment_hashes("m", "a", &fm, 0, &sums).unwrap();
    // The destination held more before: it is cut to size.
    let g = s.ensure_file("m", "b", &fm).unwrap();
    g.set_len(fm.size as u64 + 100).unwrap();
    let from = RevisionRef::new("m", "a");
    let mut seen = Vec::new();
    s.copy_file(
        &CancellationToken::new(),
        "m",
        "b",
        &fm,
        &from,
        "w",
        &mut |n| seen.push(n),
    )
    .unwrap();
    assert_eq!(seen, vec![fm.size]);
    assert_eq!(fs::read(s.file_path("m", "b", "w")).unwrap(), data);
    s.copy_segment_hashes("m", "b", &fm, &from, "w").unwrap();
    assert_eq!(
        s.segment_sums("m", "b", &fm, 0, 4),
        s.segment_sums("m", "a", &fm, 0, 4)
    );
    assert!(
        s.segment_sums("m", "b", &fm, 0, 4)
            .iter()
            .all(|h| h.len() == 64)
    );
    let fs = FileState::new("w", vec![true; 4]);
    assert_eq!(
        s.segment_hash_of("m", "b", &fm, &fs, 2),
        hex::encode(sums[2])
    );

    // A source of the wrong size is refused.
    let short = FileManifest {
        size: 5,
        ..fm.clone()
    };
    let err = s
        .copy_file(
            &CancellationToken::new(),
            "m",
            "c",
            &short,
            &from,
            "w",
            &mut |_| {},
        )
        .unwrap_err();
    assert_eq!(err.to_string(), "m@a w: not a regular file of 5 bytes");
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = s
        .copy_file(&cancel, "m", "c", &fm, &from, "w", &mut |_| {})
        .unwrap_err();
    assert_eq!(err.to_string(), "context canceled");
}
