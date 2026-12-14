//! Port of `partial_test.go`.

use crate::store::FileAt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio_util::sync::CancellationToken;

use super::Daemon;
use super::testutil::*;
use crate::catalog::{ByteRange, FileRanges, Pieces, Selection};
use crate::server::{ModelStatus, SELECTION_PARTIAL, STATE_PARTIAL, STATE_READY};
use crate::store::Store;

fn bg() -> CancellationToken {
    CancellationToken::new()
}

/// A node with a partial selection fetches only the files and ranges it
/// names, into sparse files; /status reports it as partial, never ready. A
/// restart with a wider selection fetches only what is new, and a restart
/// with -verify-on-start fetches again a held segment that went bad on disk.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_partial_selection() {
    let _c = chunk1();
    let config_json = pattern(7, b'a');
    let vision = pattern(40, b'v');
    let experts = pattern(55, b'e'); // six segments of 10
    let files: [(&str, &[u8]); 3] = [
        ("config.json", &config_json),
        ("dense/vision.bin", &vision),
        ("experts/e.safetensors", &experts),
    ];
    let (_pd, peer_store) = temp_store();
    let manifest = seed_files(&peer_store, "glm", 10, &files);
    let (ts, blobs) = counting_peer(&peer_store).await;

    let dir = temp_dir();
    let local = Store::open(dir.path()).expect("open store");
    let new_daemon = |sel: Selection, verify: bool| -> Arc<Daemon> {
        let st = Store::open(dir.path()).expect("open store");
        let mut c = config(
            "peer-2",
            &["peer"],
            &st,
            vec![unused_model("glm")],
            sel,
            static_peers(&[&ts.addr]),
        );
        c.verify_on_start = verify;
        Daemon::new(c)
    };
    let ranges = |rs: Vec<ByteRange>| Selection {
        partial: vec![Pieces {
            model: "glm".into(),
            include: vec!["*.json".into()],
            ranges: vec![FileRanges {
                path: "experts/e.safetensors".into(),
                ranges: rs,
            }],
            ..Pieces::default()
        }],
        ..Selection::default()
    };
    let read = |path: &str| std::fs::read(local.file_path("glm", "r1", path)).expect("read");
    let status = |d: &Daemon| -> ModelStatus {
        let ms = d.status().models;
        assert_eq!(ms.len(), 1, "status models = {ms:?}, want one");
        ms[0].clone()
    };

    // Segments 0 and 3 of the expert file, and config.json whole.
    let d = new_daemon(ranges(vec![br(2, 3), br(31, 9)]), false);
    d.reconcile(&bg()).await.expect("Reconcile");
    let ms = status(&d);
    assert!(
        ms.state == STATE_PARTIAL && ms.selection == SELECTION_PARTIAL,
        "status = {ms:?}, want state partial"
    );
    assert!(
        ms.bytes_total == 7 + 20 && ms.bytes_done == ms.bytes_total,
        "bytes = {}/{}, want 27/27 (the wanted part only)",
        ms.bytes_done,
        ms.bytes_total
    );
    assert_eq!(
        blobs.load(Ordering::SeqCst),
        3,
        "blob requests, want 3 (config.json, two expert segments)"
    );
    assert!(
        read("config.json") == config_json,
        "config.json content mismatch"
    );
    let vision_path = local.file_path("glm", "r1", "dense/vision.bin");
    assert!(
        matches!(std::fs::metadata(&vision_path), Err(e) if e.kind() == std::io::ErrorKind::NotFound),
        "dense/vision.bin was created; it is not selected"
    );
    let e = read("experts/e.safetensors");
    assert_eq!(
        e.len(),
        experts.len(),
        "expert file length (sparse, full size)"
    );
    for (i, &b) in e.iter().enumerate() {
        let held = i < 10 || (30..40).contains(&i);
        assert!(
            if held { b == experts[i] } else { b == 0 },
            "expert byte {i} = {b}; held={held}"
        );
    }

    // A restart with a wider selection: segment 4 too. Only it is fetched.
    blobs.store(0, Ordering::SeqCst);
    let d = new_daemon(ranges(vec![br(2, 3), br(31, 15)]), false);
    d.reconcile(&bg()).await.expect("Reconcile (wider)");
    assert_eq!(
        blobs.load(Ordering::SeqCst),
        1,
        "blob requests after widening"
    );
    let ms = status(&d);
    assert!(
        ms.state == STATE_PARTIAL && ms.bytes_done == 7 + 30,
        "status = {ms:?}, want partial with 37 bytes"
    );

    // A held segment goes bad on disk. -verify-on-start finds it and
    // fetches it again; without it the state is trusted.
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(local.file_path("glm", "r1", "experts/e.safetensors"))
        .expect("open");
    f.write_all_at(&[0xff], 35).expect("write");
    drop(f);
    blobs.store(0, Ordering::SeqCst);
    let d = new_daemon(ranges(vec![br(2, 3), br(31, 15)]), true);
    d.reconcile(&bg()).await.expect("Reconcile (verify)");
    assert_eq!(
        blobs.load(Ordering::SeqCst),
        1,
        "blob requests after re-verify, want 1 (the bad segment)"
    );
    let e = read("experts/e.safetensors");
    assert!(e[30..50] == experts[30..50], "bad segment not repaired");

    // Selecting the whole model fills in the rest and reports ready.
    let d = new_daemon(
        Selection {
            wanted: vec!["glm".into()],
            partial: ranges(Vec::new()).partial,
            ..Selection::default()
        },
        false,
    );
    d.reconcile(&bg()).await.expect("Reconcile (whole)");
    let ms = status(&d);
    assert!(
        ms.state == STATE_READY
            && ms.selection.is_empty()
            && ms.bytes_done == manifest.total_size(),
        "status = {ms:?}, want ready with every byte"
    );
    for (p, c) in files {
        assert!(read(p) == c, "{p} content mismatch");
    }
}

/// A partial entry for a model the catalog does not have is an error for
/// that entry only.
#[tokio::test(flavor = "multi_thread")]
async fn daemon_partial_selection_unknown_model() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let d = Daemon::new(config(
        "peer-1",
        &["peer"],
        &st,
        vec![unused_model("demo")],
        Selection {
            wanted: vec!["demo".into()],
            partial: vec![Pieces {
                model: "nope".into(),
                ..Pieces::default()
            }],
            ..Selection::default()
        },
        static_peers(&[]),
    ));
    let err = d.reconcile(&bg()).await;
    assert!(
        err.as_ref().is_err_and(|e| e.to_string().contains("nope")),
        "Reconcile = {err:?}, want an error naming the unknown model"
    );
    assert_eq!(
        d.status().models.len(),
        1,
        "status models, want 1 (demo is still wanted)"
    );
}
