//! Port of `whole_test.go`.

use std::collections::HashMap;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::testutil::{FakeFetcher, build_manifest_file, fetch, manifest, setup, temp_store};
use super::whole::{WholeHash, WholeRun, take_whole, whole_for};
use super::*;
use crate::store::{FileManifest, RevisionState};

/// Begins a run for each of `firsts` (one 4-byte segment each) and writes
/// its bytes, then ends them in the order of `ends`.
fn stream_runs(
    w: &Arc<WholeHash>,
    content: &[u8],
    reorder: Option<&Arc<Reorder>>,
    firsts: &[usize],
    ends: &[usize],
) {
    let stats = Arc::new(Stats::default());
    let mut runs: HashMap<usize, WholeRun> = HashMap::new();
    for &i in firsts {
        let mut r = w.begin(i, 1, 4, reorder, &stats);
        r.write(&content[4 * i..4 * i + 4]);
        runs.insert(i, r);
    }
    for i in ends {
        runs.remove(i).expect("run").done(true);
    }
}

/// Takes path's hash and checks it covers `want_from` bytes and, with the
/// rest of content, sums to its sha256.
fn check_taken(path: &Path, fm: &FileManifest, content: &[u8], want_from: i64) {
    let (mut h, from) = take_whole(path, fm);
    assert_eq!(from, want_from, "hashed in stream through byte {from}");
    h.update(&content[from as usize..]);
    assert_eq!(
        h.finalize()[..],
        Sha256::digest(content)[..],
        "in-stream hash plus the rest does not match the file's sha256"
    );
}

fn free(r: &Reorder) -> i64 {
    *r.free.lock().expect("lock")
}

const CONTENT: &[u8] = b"0123456789abcdef";
const ALL: [[usize; 2]; 4] = [[0, 1], [1, 2], [2, 3], [3, 4]];

#[test]
fn whole_hash_out_of_order_room_for_every_run_ahead() {
    let fm = build_manifest_file("a.bin", CONTENT, 4);
    let path = Path::new("TestWholeHashOutOfOrder/room_for_every_run_ahead");
    let reorder = Arc::new(Reorder::new(100));
    let w = whole_for(path, &fm).expect("whole");
    let _e = w.expect(&ALL, &[]);
    stream_runs(&w, CONTENT, Some(&reorder), &[0, 1, 2, 3], &[2, 3, 1, 0]);
    check_taken(path, &fm, CONTENT, 16);
    assert_eq!(free(&reorder), 100, "reorder bytes free");
}

#[test]
fn whole_hash_out_of_order_no_room_stops_at_the_first_run_not_kept() {
    let fm = build_manifest_file("a.bin", CONTENT, 4);
    let path = Path::new("TestWholeHashOutOfOrder/no_room");
    let reorder = Arc::new(Reorder::new(4)); // room for one run
    let w = whole_for(path, &fm).expect("whole");
    let _e = w.expect(&ALL, &[]);
    stream_runs(&w, CONTENT, Some(&reorder), &[0, 2, 1, 3], &[3, 2, 1, 0]);
    check_taken(path, &fm, CONTENT, 4);
    assert_eq!(free(&reorder), 4, "reorder bytes free");
}

#[test]
fn whole_hash_out_of_order_a_hashed_segment_written_again_starts_over() {
    let fm = build_manifest_file("a.bin", CONTENT, 4);
    let path = Path::new("TestWholeHashOutOfOrder/written_again");
    let w = whole_for(path, &fm).expect("whole");
    let _e = w.expect(&ALL, &[]);
    stream_runs(&w, CONTENT, None, &[0], &[0]);
    stream_runs(&w, CONTENT, None, &[1], &[1]);
    stream_runs(&w, CONTENT, None, &[0], &[0]);
    check_taken(path, &fm, CONTENT, 0);
}

#[test]
fn whole_hash_out_of_order_a_run_ahead_of_a_segment_nothing_fetches_is_not_kept() {
    let fm = build_manifest_file("a.bin", CONTENT, 4);
    let path = Path::new("TestWholeHashOutOfOrder/nothing_fetches");
    let reorder = Arc::new(Reorder::new(100));
    let w = whole_for(path, &fm).expect("whole");
    let unexpect = w.expect(&[[2, 3]], &[]);
    stream_runs(&w, CONTENT, Some(&reorder), &[2], &[2]);
    assert_eq!(free(&reorder), 100, "reorder bytes free");
    drop(unexpect);
    let (_, from) = take_whole(path, &fm);
    assert_eq!(from, 0, "hashed in stream through byte {from}");
}

// finish_file must not read back what landed in order: bytes changed on
// disk after they streamed in go unseen, which only the in-stream hash
// explains.
#[tokio::test]
async fn finish_file_uses_in_stream_hash() {
    let _s = setup();
    let (_d, st) = temp_store();
    let fm = build_manifest_file("a.bin", CONTENT, 4);
    let m = manifest(vec![fm.clone()]);
    let rs = Arc::new(RevisionState::new(&m));
    let fetcher = FakeFetcher::new(CONTENT, CONTENT.len() as i64);
    let first = Options {
        need: Some(vec![true, true, true, false]),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![fetcher.clone()], first)
        .await
        .expect("FetchFile");
    let f = st.ensure_file("m", "r1", &fm).expect("ensure");
    f.write_all_at(b"XXXX", 0).expect("write");
    drop(f);
    fetch(&st, &fm, &rs, vec![fetcher], Options::default())
        .await
        .expect("FetchFile");
    assert!(rs.file_state(&fm).complete, "file not complete");
}

// Runs that land ahead of the hash hold memory only while Reorder has room
// for them, however many land at once, and give all of it back.
#[test]
fn reorder_bounds_runs_ahead() {
    const RUNS: usize = 64;
    const RUN: i64 = 4;
    let content: Vec<u8> = (0..RUNS * RUN as usize).map(|i| i as u8).collect();
    let fm = build_manifest_file("a.bin", &content, RUN);
    let reorder = Arc::new(Reorder::new(3 * RUN)); // room for three runs
    let w = whole_for(Path::new("TestReorderBoundsRunsAhead"), &fm).expect("whole");
    let stats = Arc::new(Stats::default());
    let mut held = Vec::new();
    let (mut kept, mut buffered) = (0, 0i64);
    for i in 1..RUNS {
        // segment 0 never starts: every run is ahead
        let r = w.begin(i, 1, RUN, Some(&reorder), &stats);
        if let Some(b) = &r.buf {
            kept += 1;
            buffered += b.buf.capacity() as i64;
        }
        held.push(r);
    }
    assert!(
        kept == 3 && buffered == 3 * RUN,
        "{kept} runs kept {buffered} bytes of {} runs ahead, want 3 runs and {} bytes",
        RUNS - 1,
        3 * RUN
    );
    for r in held {
        r.done(false);
    }
    assert_eq!(
        free(&reorder),
        3 * RUN,
        "reorder bytes free after every run ended"
    );
}

// A failed run that overlaps already-hashed, buffered-ahead, or speculative
// segments must reset WholeHash so finish_file re-reads from disk rather than
// certifying corrupted bytes.
#[test]
fn failed_overlapping_run_resets_whole_hash() {
    let fm = build_manifest_file("a.bin", CONTENT, 4);
    let stats = Arc::new(Stats::default());
    let reorder = Arc::new(Reorder::new(100));

    // Case 1: failed run overlaps already-hashed [0, g.next).
    let path1 = Path::new("FailedOverlap/already_hashed");
    let w1 = whole_for(path1, &fm).expect("whole");
    let _e1 = w1.expect(&ALL, &[]);
    stream_runs(&w1, CONTENT, Some(&reorder), &[0, 1], &[0, 1]);
    let mut bad = w1.begin(0, 1, 4, Some(&reorder), &stats);
    bad.write(b"XXXX");
    bad.done(false);
    check_taken(path1, &fm, CONTENT, 0);

    // Case 2: failed run overlaps a pending buffered-ahead run.
    let path2 = Path::new("FailedOverlap/pending");
    let w2 = whole_for(path2, &fm).expect("whole");
    let _e2 = w2.expect(&ALL, &[]);
    stream_runs(&w2, CONTENT, Some(&reorder), &[1], &[1]);
    let mut bad = w2.begin(1, 1, 4, Some(&reorder), &stats);
    bad.write(b"XXXX");
    bad.done(false);
    stream_runs(&w2, CONTENT, Some(&reorder), &[0], &[0]);
    // Segment 1 was discarded when the overlapping run failed, so only seg 0 is hashed.
    check_taken(path2, &fm, CONTENT, 4);

    // Case 3: failed run overlaps an active speculative run at g.next.
    let path3 = Path::new("FailedOverlap/speculative");
    let w3 = whole_for(path3, &fm).expect("whole");
    let _e3 = w3.expect(&ALL, &[]);
    let mut spec = w3.begin(0, 2, 8, Some(&reorder), &stats);
    spec.write(&CONTENT[0..8]);
    let mut bad = w3.begin(1, 1, 4, Some(&reorder), &stats);
    bad.write(b"XXXX");
    bad.done(false);
    spec.done(true);
    check_taken(path3, &fm, CONTENT, 0);
}
