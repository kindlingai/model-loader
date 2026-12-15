//! Port of `dedup_test.go`. Content dedup (kindlingai/model-loader#38): a
//! root that holds a model downloads another that publishes the same files
//! only for what differs, copying the rest, with each file's segment hashes
//! as its manifest needs them: carried over from the twin's manifest or
//! side file, or hashed when the segment sizes differ.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio_util::sync::CancellationToken;

use super::Daemon;
use super::pull::claim_key;
use super::testutil::*;
use crate::catalog::{Catalog, Model, SegmentSizeRule};
use crate::server::STATE_READY;
use crate::store::TRUST_MANIFEST;
use crate::transfer::Ctx;

fn bg() -> CancellationToken {
    CancellationToken::new()
}

fn rule(path: &str) -> Vec<SegmentSizeRule> {
    vec![SegmentSizeRule {
        path: path.into(),
        size: 64 << 10,
    }]
}

#[tokio::test(flavor = "multi_thread")]
async fn dedup_root_copies_twin() {
    let _c = chunk1();
    let shared: Vec<(&str, Vec<u8>)> = vec![
        ("w.bin", pattern(300_000, b'w')),
        ("experts/x.k4.safetensors", pattern(200_000, b'x')), // small segments in both
        ("experts/y.k3.safetensors", pattern(150_000, b'y')), // small segments in a only
    ];
    let shared_bytes: i64 = shared.iter().map(|(_, c)| c.len() as i64).sum();
    let steer = pattern(1000, b's');
    let mut files_a: Vec<(&str, &[u8])> = vec![("README.md", b"a")];
    let mut files_b: Vec<(&str, &[u8])> =
        vec![("README.md", b"b"), ("steering/v.safetensors", &steer)];
    for (p, c) in &shared {
        files_a.push((p, c));
        files_b.push((p, c));
    }
    let (ts_a, _) = counting_wan_server(&files_a).await;
    let (ts_b, counts_b) = counting_wan_server(&files_b).await;
    let mut m_a = wan_model("a", &ts_a.url);
    let mut m_b = wan_model("b", &ts_b.url);
    m_a.segment_sizes = rule("experts/*.k?.safetensors");
    m_b.segment_sizes = rule("experts/*.k4.safetensors");

    let (_dir, st) = temp_store();
    let mut c = config(
        "root-1",
        &["root"],
        &st,
        vec![m_a.clone()],
        all_selection(),
        static_peers(&[]),
    );
    c.dedup = true;
    let d = Daemon::new(c);
    d.reconcile(&bg()).await.expect("Reconcile a");
    d.set_catalog(Catalog {
        models: vec![m_a, m_b],
    });
    d.reconcile(&bg()).await.expect("Reconcile b");

    let mut errs = Vec::new();
    for (p, _) in &shared {
        let n = get_count(&counts_b, p);
        if n != 0 {
            errs.push(format!("b's {p} downloaded {n} times, want copied"));
        }
    }
    for (p, _) in &files_b {
        let n = get_count(&counts_b, p);
        if !shared.iter().any(|(s, _)| s == p) && n != 1 {
            errs.push(format!("b's {p} downloaded {n} times, want once"));
        }
    }
    for ms in d.status().models {
        if ms.model == "b" && (ms.state != STATE_READY || ms.bytes_reused != shared_bytes) {
            errs.push(format!(
                "b: {}, {} bytes reused ({}); want ready, {shared_bytes}",
                ms.state, ms.bytes_reused, ms.error
            ));
        }
    }
    for (p, c) in &files_b {
        let got = std::fs::read(st.file_path("b", "r1", p));
        if !got.as_ref().is_ok_and(|g| g == c) {
            errs.push(format!("b's {p}: {:?}, content right: false", got.err()));
        }
    }
    // shortcut: no inode identity on Windows through std, so the hard-link check is Unix-only; use file_index when it is stable
    #[cfg(unix)]
    {
        let a = std::fs::metadata(st.file_path("a", "r1", "w.bin")).expect("stat a");
        let b = std::fs::metadata(st.file_path("b", "r1", "w.bin")).expect("stat b");
        if a.dev() == b.dev() && a.ino() == b.ino() {
            errs.push("b's w.bin is a's file: evicting one would punch holes in both".into());
        }
    }

    let sums = |model: &str, path: &str| -> Vec<String> {
        let mf = st.load_manifest(model, "r1").expect("manifest");
        let fm = mf.find(path).expect("file").clone();
        let rs = d.rev_state(&mf).expect("state");
        let fs = rs.file_state(&fm);
        (0..fm.num_segments())
            .map(|i| st.segment_hash_of(model, "r1", &fm, &fs, i))
            .collect()
    };
    for p in ["w.bin", "experts/x.k4.safetensors"] {
        let (a, b) = (sums("a", p), sums("b", p));
        if b.iter().any(String::is_empty) || a != b {
            errs.push(format!("b's {p} segment hashes {b:?}, want a's {a:?}"));
        }
    }
    let y = &shared[2].1;
    let got = sums("b", "experts/y.k3.safetensors");
    if got != vec![sha_hex(y)] {
        errs.push(format!(
            "b's y segment hashes {got:?}, want one 64 MiB segment, hashed"
        ));
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
}

/// A root does not copy a twin into a file a peer's pull is fetching part
/// of, as the copy would write under the pull; once the pull is over, it
/// does.
#[tokio::test(flavor = "multi_thread")]
async fn dedup_waits_out_pull() {
    let _c = chunk1();
    let w = pattern(300, b'w');
    let (ts_a, _) = counting_wan_server(&[("w.bin", &w)]).await;
    let (ts_b, _) = counting_wan_server(&[("w.bin", &w)]).await;
    let (m_a, m_b) = (wan_model("a", &ts_a.url), wan_model("b", &ts_b.url));
    let (_dir, st) = temp_store();
    let mut c = config(
        "root-1",
        &["root"],
        &st,
        vec![m_a, m_b.clone()],
        wanted(&["a"]),
        static_peers(&[]),
    );
    c.dedup = true;
    let d = Daemon::new(c);
    d.reconcile(&bg()).await.expect("Reconcile");
    let ctx = Ctx::new(bg());
    let mf = d.manifest(&ctx, "b", "r1").await.expect("Manifest");
    let fm = mf.files[0].clone();
    let rs = d.rev_state(&mf).expect("state");

    let key = claim_key(&m_b, &fm);
    let (pull, _) = d.claim_segments(&key, &fm, &rs, &[true]);
    let r = d.reuse_held(&ctx, &m_b, &mf, 0, &rs, d.twins()).await;
    assert!(
        matches!(r, Ok(false)),
        "reuseHeld during a pull = {r:?}; want no copy"
    );
    d.release_segments(&key, &pull.unwrap_or_default());
    let r = d.reuse_held(&ctx, &m_b, &mf, 0, &rs, d.twins()).await;
    assert!(
        matches!(r, Ok(true)),
        "reuseHeld after the pull = {r:?}; want a copy"
    );
}

/// The model b@r1 of a source nobody can reach.
fn model_b() -> Model {
    unused_model("b")
}

/// A peer copies a file another revision in its store holds whole, and
/// fetches it over the LAN as before when that one is no longer whole.
#[tokio::test(flavor = "multi_thread")]
async fn dedup_peer_copies_only_whole_twin() {
    let _c = chunk1();
    let (w, steer) = (pattern(300_000, b'w'), pattern(1000, b's'));
    for held in [true, false] {
        let (_rd, root_st) = temp_store();
        seed_files(
            &root_st,
            "b",
            0,
            &[("w.bin", &w), ("steering/v.safetensors", &steer)],
        );
        let (ts, blobs) = counting_peer(&root_st).await;

        let (_sd, st) = temp_store();
        let mf_a = seed_files(&st, "a", 0, &[("w.bin", &w)]);
        if !held {
            let rs = st.load_state(&mf_a).expect("state");
            rs.drop_segment(&mf_a.files[0], 0);
            st.save_state(&rs).expect("save state");
        }
        let mut c = config(
            "spark",
            &["peer"],
            &st,
            vec![model_b()],
            all_selection(),
            static_peers(&[&ts.addr]),
        );
        c.dedup = true;
        let d = Daemon::new(c);
        d.reconcile(&bg())
            .await
            .unwrap_or_else(|e| panic!("held {held}: Reconcile: {e}"));

        let (want_blobs, want_reused) = if held { (1, w.len() as i64) } else { (2, 0) };
        let ms = d.status().models[0].clone();
        let n = blobs.load(Ordering::SeqCst);
        assert!(
            ms.state == STATE_READY && ms.bytes_reused == want_reused && n == want_blobs,
            "twin held {held}: {}, {} bytes reused, {n} blob requests ({}); want ready, {want_reused}, {want_blobs}",
            ms.state,
            ms.bytes_reused,
            ms.error
        );
        let got = std::fs::read(st.file_path("b", "r1", "w.bin")).unwrap_or_default();
        assert!(got == w, "twin held {held}: b's w.bin is not the release's");
    }
}

/// A peer that holds part of a file fetches the rest over the LAN rather
/// than copy a twin over the segments it has checked already.
#[tokio::test(flavor = "multi_thread")]
async fn dedup_peer_fetches_rest_of_part_file() {
    let _c = chunk1();
    let w = pattern(300_000, b'w');
    let (_rd, root_st) = temp_store();
    seed_files(&root_st, "b", 100_000, &[("w.bin", &w)]);
    let (ts, blobs) = counting_peer(&root_st).await;

    let (_sd, st) = temp_store();
    seed_files(&st, "a", 0, &[("w.bin", &w)]);
    let mf_b = seed_files(&st, "b", 100_000, &[("w.bin", &w)]);
    let rs = st.load_state(&mf_b).expect("state");
    rs.drop_segment(&mf_b.files[0], 1);
    rs.drop_segment(&mf_b.files[0], 2);
    st.save_state(&rs).expect("save state");
    let mut c = config(
        "spark",
        &["peer"],
        &st,
        vec![model_b()],
        all_selection(),
        static_peers(&[&ts.addr]),
    );
    c.dedup = true;
    let d = Daemon::new(c);
    d.reconcile(&bg()).await.expect("Reconcile");
    let ms = d.status().models[0].clone();
    let n = blobs.load(Ordering::SeqCst);
    assert!(
        ms.state == STATE_READY && ms.bytes_reused == 0 && n != 0,
        "{}, {} bytes reused, {n} blob requests ({}); want ready, 0, some",
        ms.state,
        ms.bytes_reused,
        ms.error
    );
}

/// A twin that a re-verify finds bad while it is copied is not used, even
/// once it is fetched again and complete by the time the copy ends: the
/// copy read the bad bytes.
#[tokio::test(flavor = "multi_thread")]
async fn dedup_twin_repaired_during_copy() {
    let _c = chunk1();
    let w = pattern(300_000, b'w');
    let (_dir, st) = temp_store();
    let mf_a = Arc::new(seed_files(&st, "a", 100_000, &[("w.bin", &w)]));
    let mut c = config(
        "spark",
        &["peer"],
        &st,
        Vec::new(),
        all_selection(),
        static_peers(&[]),
    );
    c.dedup = true;
    let d = Daemon::new(c);
    let rs_a = d.rev_state(&mf_a).expect("state");
    let (fa, fb) = (mf_a.files[0].clone(), mf_a.files[0].clone());
    let m_b = Model {
        name: "b".into(),
        revision: "r1".into(),
        ..Model::default()
    };
    for repair in [false, true] {
        let mut progress = |_: i64| {
            if repair {
                rs_a.drop_segment(&fa, 1);
                rs_a.mark_segment(&fa, 1, "", TRUST_MANIFEST);
                rs_a.set_complete(&fa);
            }
        };
        let twins = d.twins();
        let ok = tokio::task::block_in_place(|| {
            d.reuse(&Ctx::new(bg()), &m_b, &fb, &twins, &mut progress)
                .is_some()
        });
        assert!(
            ok != repair,
            "twin repaired during the copy {repair}: reused {ok}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn dedup_moves_from_removing_revision() {
    let _c = chunk1();
    let shared = pattern(300_000, b'w');
    let (ts_a, _) = counting_wan_server(&[("w.bin", &shared)]).await;
    let (ts_b, counts_b) = counting_wan_server(&[("w.bin", &shared), ("README.md", b"b")]).await;
    let m_a = wan_model("a", &ts_a.url);
    let m_b = wan_model("b", &ts_b.url);

    let (_dir, st) = temp_store();
    let mut c = config(
        "root-1",
        &["root"],
        &st,
        vec![m_a.clone()],
        wanted(&["a"]),
        static_peers(&[]),
    );
    c.dedup = true;
    let d = Daemon::new(c);
    d.reconcile(&bg()).await.expect("reconcile a");

    #[cfg(unix)]
    let orig_id = {
        let md = std::fs::metadata(st.file_path("a", "r1", "w.bin")).expect("stat a");
        (md.dev(), md.ino())
    };

    // Switch to b while a is queued for [[remove]]: dedup should rename w.bin
    // directly instead of copying bytes, leaving a ready to purge immediately.
    let mut c2 = config(
        "root-1",
        &["root"],
        &st,
        vec![m_b.clone()],
        crate::catalog::Selection {
            wanted: vec!["b".into()],
            remove: vec![crate::catalog::Removal {
                id: "aaaaaaaaaaaa".into(),
                model: "a".into(),
                revision: "r1".into(),
            }],
            ..crate::catalog::Selection::default()
        },
        static_peers(&[]),
    );
    c2.dedup = true;
    let d = Daemon::new(c2);
    d.reconcile(&bg()).await.expect("reconcile b");

    assert_eq!(get_count(&counts_b, "w.bin"), 0, "w.bin must be reused");
    assert_eq!(get_count(&counts_b, "README.md"), 1);
    assert_eq!(
        std::fs::read(st.file_path("b", "r1", "w.bin")).unwrap(),
        shared
    );
    assert!(
        !std::path::Path::new(&st.file_path("a", "r1", "w.bin")).exists(),
        "w.bin should have been moved out of a"
    );
    #[cfg(unix)]
    {
        let moved_md = std::fs::metadata(st.file_path("b", "r1", "w.bin")).expect("stat b");
        assert_eq!(
            (moved_md.dev(), moved_md.ino()),
            orig_id,
            "w.bin should be renamed in place without copying bytes"
        );
    }

    d.purge_pass().await;
    assert_eq!(d.status().removals[0].state, crate::server::REMOVAL_REMOVED);
    assert!(!st.has_manifest("a", "r1"));
}
