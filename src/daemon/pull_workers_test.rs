//! Port of `pull_workers_test.go`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::lock;
use super::pull::chunk_workers;
use super::testutil::*;
use crate::store::TRUST_MANIFEST;

#[test]
fn chunk_workers_cases() {
    for (slots, files, want) in [
        (16, 652, 1), // more files than slots: one chunk of each, in order
        (16, 16, 1),
        (16, 4, 4), // few files share the slots
        (16, 5, 3),
        (16, 1, 16),
        (4, 0, 4),
        (1, 8, 1),
    ] {
        assert_eq!(
            chunk_workers(slots, files),
            want,
            "chunk_workers({slots} slots, {files} files)"
        );
    }
}

/// What the origin had in flight, now and at most.
#[derive(Default)]
struct InFlight {
    per_path: HashMap<String, usize>,
    total: usize,
    per_file: usize,
    all: usize,
}

/// Go's `wholePass`: downloads files of `chunks` chunks each whole through
/// a root with `slots` pull workers, and returns the most origin requests
/// in flight for one file, and for all files.
async fn whole_pass(files: usize, chunks: usize, slots: usize) -> (usize, usize) {
    const SEG: usize = 10;
    let _c = with_chunk(SEG as i64);
    let content: Vec<(String, Vec<u8>)> = (0..files)
        .map(|i| {
            (
                format!("{}.bin", (b'a' + i as u8) as char),
                pattern(chunks * SEG, i as u8),
            )
        })
        .collect();
    let refs: Vec<(&str, &[u8])> = content
        .iter()
        .map(|(p, c)| (p.as_str(), c.as_slice()))
        .collect();
    let f = PullFleet::with(
        &refs,
        Some(wanted(&["glm"])),
        |_| {},
        |c| c.pull_workers = slots as i64,
    )
    .await;
    let inf: Arc<Mutex<InFlight>> = Arc::default();
    let i2 = inf.clone();
    f.origin.set_on_range(move |path, _| {
        let inf = i2.clone();
        Box::pin(async move {
            {
                let mut g = lock(&inf);
                *g.per_path.entry(path.clone()).or_default() += 1;
                g.total += 1;
                g.per_file = g.per_file.max(g.per_path[&path]);
                g.all = g.all.max(g.total);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut g = lock(&inf);
            *g.per_path.entry(path).or_default() -= 1;
            g.total -= 1;
        })
    });
    f.root
        .reconcile(&CancellationToken::new())
        .await
        .expect("Reconcile");
    for (path, c) in &content {
        check_held(&f.root_st, path, c, &vec![true; chunks], TRUST_MANIFEST);
    }
    let g = lock(&inf);
    (g.per_file, g.all)
}

/// A model of as many files as pull slots is fetched a chunk of each file at
/// a time, so each file's segments arrive in order and its whole-file hash
/// needs no reorder buffer.
#[tokio::test(flavor = "multi_thread")]
async fn whole_pass_fetches_a_file_in_order_when_files_fill_the_slots() {
    let (per_file, all) = whole_pass(4, 6, 2).await;
    assert_eq!(per_file, 1, "requests for one file at once");
    assert_eq!(
        all, 2,
        "requests at once over all files, want 2 (the slots)"
    );
}

/// A model of fewer files than slots fetches several chunks of a file at
/// once, or the slots would sit idle.
#[tokio::test(flavor = "multi_thread")]
async fn whole_pass_keeps_chunk_workers_when_files_are_few() {
    let (per_file, all) = whole_pass(1, 6, 4).await;
    assert!(
        per_file >= 2 && all == per_file,
        "{per_file} requests for the one file at once ({all} over all), want several"
    );
}
