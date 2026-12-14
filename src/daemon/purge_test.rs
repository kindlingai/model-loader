//! Tests of explicit `[[remove]]` purges and the held-revision inventory.

use std::fs;
use std::sync::Arc;

use super::Daemon;
use super::testutil::*;
use crate::catalog::{Pieces, Removal, Selection};
use crate::request::{self, Request};
use crate::server::{REMOVAL_BLOCKED, REMOVAL_REMOVED, STATE_READY};
use crate::store::Store;

fn removal(id: &str, model: &str) -> Removal {
    Removal {
        id: id.into(),
        model: model.into(),
        revision: "r1".into(),
    }
}

/// A node over `st` that knows `models` and removes `rm`; selects `sel`.
fn node(
    st: &Store,
    models: &[&str],
    sel: Selection,
    rm: Vec<Removal>,
) -> (Arc<Daemon>, tempfile::TempDir) {
    let dir = temp_dir();
    let (reqs, _) = request::Registry::open(dir.path()).expect("open requests");
    let mut c = config(
        "spark-m",
        &["peer"],
        st,
        models.iter().map(|m| unused_model(m)).collect(),
        Selection { remove: rm, ..sel },
        static_peers(&[]),
    );
    c.requests = Some(reqs);
    (Daemon::new(c), dir)
}

fn gone(st: &Store, model: &str) -> bool {
    !st.has_manifest(model, "r1")
        && !st.model_dir(model, "r1").exists()
        && !st.dir().join("state").join(model).join("r1.json").exists()
}

fn states(d: &Daemon) -> Vec<(String, String)> {
    d.status()
        .removals
        .into_iter()
        .map(|r| (r.id, r.state))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn purge_deletes_held_and_orphaned_revisions() {
    let _c = chunk1();
    let (dir, st) = temp_store();
    seed_files(&st, "held", 0, &[("a.bin", &pattern(64, b'a'))]);
    seed_files(&st, "keep", 0, &[("a.bin", &pattern(64, b'k'))]);
    // An orphan nothing names: files and hashes with no manifest or state,
    // and a temporary file an interrupted write left.
    let orphan = dir.path().join("models/orphan/r1/sub");
    fs::create_dir_all(&orphan).unwrap();
    fs::write(orphan.join("w.bin"), b"stale").unwrap();
    let hashes = dir.path().join("hashes/orphan/r1.d");
    fs::create_dir_all(&hashes).unwrap();
    fs::write(hashes.join("w.bin.sha256"), b"x").unwrap();
    let tmp_dir = dir.path().join("state/orphan");
    fs::create_dir_all(&tmp_dir).unwrap();
    fs::write(tmp_dir.join(".r1.json.1.2.tmp"), b"{}").unwrap();
    let (d, _r) = node(
        &st,
        &["held"],
        Selection::default(),
        vec![
            removal("aaaaaaaaaaaa", "held"),
            removal("bbbbbbbbbbbb", "orphan"),
        ],
    );

    d.purge_pass().await;
    assert_eq!(
        states(&d),
        [
            ("aaaaaaaaaaaa".to_string(), REMOVAL_REMOVED.to_string()),
            ("bbbbbbbbbbbb".to_string(), REMOVAL_REMOVED.to_string())
        ]
    );
    assert!(gone(&st, "held"));
    assert!(!dir.path().join("models/orphan").exists());
    assert!(!dir.path().join("hashes/orphan").exists());
    assert!(!dir.path().join("state/orphan").exists());
    assert!(st.has_manifest("keep", "r1"), "an unnamed revision stays");

    // Already absent still reports removed.
    d.purge_pass().await;
    assert_eq!(states(&d)[0].1, REMOVAL_REMOVED);
}

#[tokio::test(flavor = "multi_thread")]
async fn purge_waits_for_selection_requests_and_use() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let m = seed_files(&st, "held", 0, &[("a.bin", &pattern(64, b'a'))]);
    let rm = || vec![removal("aaaaaaaaaaaa", "held")];

    // The selection still names it, by glob or by partial entry.
    for sel in [
        wanted(&["h*"]),
        Selection {
            partial: vec![Pieces {
                model: "held".into(),
                revision: "r1".into(),
                ..Pieces::default()
            }],
            ..Selection::default()
        },
    ] {
        let (d, _r) = node(&st, &["held"], sel, rm());
        d.purge_pass().await;
        assert_eq!(states(&d)[0].1, REMOVAL_BLOCKED);
        assert!(st.has_manifest("held", "r1"));
    }

    // A consumer request names it.
    let (d, _r) = node(&st, &["held"], Selection::default(), rm());
    d.requests
        .as_ref()
        .expect("requests")
        .put(Request {
            name: "ask".into(),
            pieces: Pieces {
                model: "held".into(),
                revision: "r1".into(),
                ..Pieces::default()
            },
            ..Request::default()
        })
        .expect("put");
    d.purge_pass().await;
    assert_eq!(states(&d)[0].1, REMOVAL_BLOCKED);

    // A reader holds a segment.
    let (d, _r) = node(&st, &["held"], Selection::default(), rm());
    let fm = m.find("a.bin").expect("file").clone();
    let reading = d.begin_use("held", "r1", &fm, 0, 8);
    d.purge_pass().await;
    assert_eq!(states(&d)[0].1, REMOVAL_BLOCKED);
    assert!(st.has_manifest("held", "r1"));

    // A reconcile pass is running.
    drop(reading);
    let running = d.begin_reconcile("held", "r1").expect("not being removed");
    d.purge_pass().await;
    assert_eq!(states(&d)[0].1, REMOVAL_BLOCKED);
    drop(running);

    // Nothing wants or uses it any more.
    d.purge_pass().await;
    assert_eq!(states(&d)[0].1, REMOVAL_REMOVED);
    assert!(gone(&st, "held"));
}

/// A revision under removal accepts neither new reconcile passes nor writers,
/// so nothing recreates files mid-purge.
#[tokio::test(flavor = "multi_thread")]
async fn purge_fences_new_fetches() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let m = seed_files(&st, "held", 0, &[("a.bin", &pattern(64, b'a'))]);
    let (d, _r) = node(&st, &["held"], Selection::default(), vec![]);
    let key = crate::want::key("held", "r1");
    super::lock(&d.serving.state).reclaiming.insert(key.clone());
    assert!(d.begin_reconcile("held", "r1").is_none());
    let fm = m.find("a.bin").expect("file").clone();
    let (d2, fm2) = (d.clone(), fm.clone());
    let writer = tokio::task::spawn_blocking(move || {
        drop(d2.writing_blocking("held", "r1", &fm2));
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!writer.is_finished(), "writer ran during the purge");
    super::lock(&d.serving.state).reclaiming.remove(&key);
    d.serving.finish_reclaim(&key);
    writer.await.unwrap();
    assert!(d.begin_reconcile("held", "r1").is_some());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn purge_never_follows_symlinks() {
    let _c = chunk1();
    let (dir, st) = temp_store();
    let outside = temp_dir();
    fs::create_dir_all(outside.path().join("r1")).unwrap();
    fs::write(outside.path().join("r1/precious.bin"), b"keep").unwrap();
    std::os::unix::fs::symlink(outside.path(), dir.path().join("models/linked")).unwrap();
    // A symlink as the revision directory itself is removed, not followed.
    let target = temp_dir();
    fs::write(target.path().join("t.bin"), b"keep").unwrap();
    fs::create_dir_all(dir.path().join("models/viaend")).unwrap();
    std::os::unix::fs::symlink(target.path(), dir.path().join("models/viaend/r1")).unwrap();

    let (d, _r) = node(
        &st,
        &[],
        Selection::default(),
        vec![
            removal("aaaaaaaaaaaa", "linked"),
            removal("bbbbbbbbbbbb", "viaend"),
        ],
    );
    d.purge_pass().await;
    assert_eq!(
        states(&d),
        [
            (
                "aaaaaaaaaaaa".to_string(),
                crate::server::REMOVAL_ERROR.to_string()
            ),
            ("bbbbbbbbbbbb".to_string(), REMOVAL_REMOVED.to_string())
        ]
    );
    assert!(outside.path().join("r1/precious.bin").exists());
    assert!(target.path().join("t.bin").exists());
    assert!(fs::symlink_metadata(dir.path().join("models/viaend/r1")).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn status_reports_held_revisions_and_download_control() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    seed_files(&st, "held", 0, &[("a.bin", &pattern(64, b'a'))]);
    let (d, _r) = node(&st, &[], Selection::default(), vec![]);
    assert!(d.status().held.is_empty());
    d.held_pass().await;
    let s = d.status();
    assert!(s.download_control);
    assert_eq!(s.held.len(), 1, "{:?}", s.held);
    let h = &s.held[0];
    assert_eq!((h.model.as_str(), h.revision.as_str()), ("held", "r1"));
    assert_eq!((h.bytes, h.state.as_str()), (64, STATE_READY));
    let j = serde_json::to_value(&s).unwrap();
    assert_eq!(j["download_control"], true);
    assert!(j.get("removals").is_none(), "empty removals are omitted");
    assert_eq!(j["held"][0]["state"], "ready");
}
