//! Port of `small_test.go`. Small segments (kindlingai/model-loader#30): a
//! catalog rule gives a file segments near the size of the ranges a
//! consumer asks for, so a node holds a range at close to its own size, not
//! whole 64 MiB segments.

use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use super::Daemon;
use super::disk::{Victim, held_chunks};
use super::testutil::*;
use crate::catalog::{ByteRange, FileRanges, Pieces, SegmentSizeRule, Selection};
use crate::request::{self, Request};
use crate::server::STATE_READY;
use crate::store::{
    DEFAULT_SEGMENT_SIZE, FileManifest, Manifest, RevisionState, TRUST_MANIFEST, TRUST_ORIGIN,
    TRUST_REQUESTER,
};

fn bg() -> CancellationToken {
    CancellationToken::new()
}

/// Go's `interleaved`: a synthetic width file laid out as gr8's exlr8
/// release is: expert halves of every rank in turn, so every 64 MiB of it
/// holds halves of every rank. It returns the file and rank 0's halves.
fn interleaved(halves: usize, half_size: usize, ranks: usize) -> (Vec<u8>, Vec<ByteRange>) {
    let content = pattern(halves * half_size, b'h');
    let mine = (0..halves)
        .filter(|h| h % ranks == 0)
        .map(|h| br((h * half_size) as i64, half_size as i64))
        .collect();
    (content, mine)
}

fn rule(path: &str, size: i64) -> Vec<SegmentSizeRule> {
    vec![SegmentSizeRule {
        path: path.to_string(),
        size,
    }]
}

fn ranges_sel(path: &str, rs: Vec<ByteRange>) -> Selection {
    range_sel(path, rs)
}

/// The issue's acceptance test: a request for one rank's halves of an
/// interleaved width file holds at most about 1.5x the bytes of its ranges
/// on disk, on the peer and on the root that pulled them through, and the
/// state file stays small.
#[tokio::test(flavor = "multi_thread")]
async fn small_segments_hold_near_range_size() {
    let _c = with_chunk(1 << 20);
    const HALVES: usize = 256;
    const HALF_SIZE: usize = 200_000; // not a multiple of the segment size, as in the release
    const RANKS: usize = 4;
    const SEG_SIZE: i64 = 64 << 10;
    let (content, mine) = interleaved(HALVES, HALF_SIZE, RANKS);
    let want: i64 = mine.iter().map(|r| r.length).sum();
    let path = "experts/layer-003.k4.safetensors";
    let config_json = pattern(100, b'c');

    let f = PullFleet::with(
        &[(path, &content), ("config.json", &config_json)],
        None,
        |m| m.segment_sizes = rule("experts/*.k?.safetensors", SEG_SIZE),
        |c| c.segment_size = 0, // 64 MiB, but for the rule
    )
    .await;
    let reqs_dir = temp_dir();
    let (reqs, _) = request::Registry::open(reqs_dir.path()).expect("open requests");
    let (peer, st) = f.peer_with(Selection::default(), |c| c.requests = Some(reqs));
    peer.put_request(Request {
        name: "gr8-rank0".into(),
        pieces: Pieces {
            model: "glm".into(),
            include: vec!["config.json".into()],
            ranges: vec![FileRanges {
                path: path.into(),
                ranges: mine.clone(),
            }],
            ..Pieces::default()
        },
        ..Request::default()
    })
    .expect("PutRequest");
    peer.reconcile(&bg()).await.expect("Reconcile");
    let rs = peer.request_status("gr8-rank0").expect("request status");
    assert_eq!(
        rs.state, STATE_READY,
        "request: {} ({}), want ready",
        rs.state, rs.error
    );

    let mf = st.load_manifest("glm", "r1").expect("manifest");
    let fm = mf.find(path).expect("file").clone();
    assert!(
        fm.segment_size == SEG_SIZE && !fm.hashed(),
        "manifest entry {fm:?}, want {SEG_SIZE} byte segments with no segment hashes"
    );
    for (name, s) in [("peer", &st), ("root", &f.root_st)] {
        let held = s.file_allocated("glm", "r1", &fm.path);
        let ratio = held as f64 / want as f64;
        eprintln!(
            "{name}: {held} bytes on disk for {want} bytes of ranges ({ratio:.2}x); the file is {} bytes",
            content.len()
        );
        assert!(
            ratio <= 1.5,
            "{name} holds {held} bytes on disk for {want} bytes of ranges: {ratio:.2}x, want at most 1.5x"
        );
        // Every byte of the ranges is the origin's, at its offset.
        let got = std::fs::read(s.file_path("glm", "r1", &fm.path)).expect("read");
        for r in &mine {
            let (a, b) = (r.offset as usize, (r.offset + r.length) as usize);
            assert!(
                got[a..b] == content[a..b],
                "{name}: range at {} differs from the origin's",
                r.offset
            );
        }
    }
    let got = f.origin.bytes.load(Ordering::SeqCst);
    assert!(
        got as f64 <= 1.5 * want as f64 + 100.0,
        "origin served {got} bytes for {want} bytes of ranges"
    );
    // Runs of segments go as one range each: far fewer requests than
    // segments.
    let rs = st.load_state(&mf).expect("state");
    let segs = rs
        .file_state(&fm)
        .segments_done
        .iter()
        .filter(|d| **d)
        .count();
    let n = f.origin.ranges.load(Ordering::SeqCst) as usize;
    assert!(
        n < segs,
        "origin got {n} range requests for {segs} segments, want fewer (runs)"
    );

    // The store contract: held, as index ranges, and no segments_done for a
    // file of small segments.
    let data =
        std::fs::read(st.dir().join("state").join("glm").join("r1.json")).expect("read state");
    let raw: serde_json::Value = serde_json::from_slice(&data).expect("state JSON");
    for f in raw["files"].as_array().expect("files") {
        let p = f["path"].as_str().unwrap_or("");
        let has_held = f.get("held").is_some();
        let has_done = f.get("segments_done").is_some();
        // config.json: 100 bytes, one 64 MiB segment.
        assert!(
            has_held && has_done == (p == "config.json"),
            "state of {p} has held {has_held}, segments_done {has_done}; want held always, segments_done only for 64 MiB segments"
        );
    }
    let (cmf, files) = consumer_read(st.dir(), "glm", "r1");
    for r in &mine {
        assert!(
            consumer_verified(&cmf, &files, &fm.path, r.offset, r.length),
            "a consumer reading the store finds [{}, +{}) not verified",
            r.offset,
            r.length
        );
    }
    assert!(
        !consumer_verified(&cmf, &files, &fm.path, HALF_SIZE as i64, HALF_SIZE as i64),
        "a consumer reading the store finds rank 1's half verified"
    );
}

/// A second peer copies the ranges from the first one, which holds them in
/// small segments with no hashes in the manifest: each segment is checked
/// against the sha256 the first peer vouches for, many segments a request,
/// and nothing more comes from the root or the origin.
#[tokio::test(flavor = "multi_thread")]
async fn small_segments_peer_to_peer() {
    let _c = with_chunk(1 << 20);
    const SEG_SIZE: i64 = 16 << 10;
    let (content, mine) = interleaved(64, 50_000, 4);
    let path = "w.k4.safetensors";
    let f = PullFleet::with(
        &[(path, &content)],
        None,
        |m| m.segment_sizes = rule("*.k?.safetensors", SEG_SIZE),
        |_| {},
    )
    .await;
    let sel = ranges_sel(path, mine.clone());
    let (first, first_st) = f.peer(sel.clone());
    first.reconcile(&bg()).await.expect("first peer");
    let from_origin = f.origin.bytes.load(Ordering::SeqCst);

    let (ts, blobs) = counting_server(daemon_server(&first_st, &first, false, false)).await;
    let st2 = f.store();
    let second = Daemon::new(config(
        "spark-2",
        &["peer"],
        &st2,
        vec![f.model.clone()],
        sel,
        static_peers(&[&ts.addr]),
    ));
    second.reconcile(&bg()).await.expect("second peer");
    let got = f.origin.bytes.load(Ordering::SeqCst);
    assert_eq!(
        got, from_origin,
        "origin served more bytes for the second peer, want none"
    );
    let mf = st2.load_manifest("glm", "r1").expect("manifest");
    let fm = mf.find(path).expect("file").clone();
    let rs = st2.load_state(&mf).expect("state");
    let fs = rs.file_state(&fm);
    let mut held = 0;
    for (i, &d) in fs.segments_done.iter().enumerate() {
        if d {
            held += 1;
            assert_eq!(
                fs.trust_of(i),
                TRUST_ORIGIN,
                "segment {i} trust, want origin (kept from the first peer)"
            );
        }
    }
    let n = blobs.load(Ordering::SeqCst) as usize;
    assert!(
        n < held && held > 0,
        "{n} blob requests for {held} segments, want fewer (runs)"
    );
    let got = std::fs::read(st2.file_path("glm", "r1", &fm.path)).expect("read");
    for r in &mine {
        let (a, b) = (r.offset as usize, (r.offset + r.length) as usize);
        assert!(
            got[a..b] == content[a..b],
            "range at {} differs from the origin's",
            r.offset
        );
    }
    // A third node asks the second, which can vouch only through its side
    // file: every segment it holds has a sha256 there.
    let sums = st2.segment_sums("glm", "r1", &fm, 0, fm.num_segments());
    for (i, &d) in fs.segments_done.iter().enumerate() {
        assert!(
            !d || !sums[i].is_empty(),
            "held segment {i} has no sha256 in the side file"
        );
    }
}

/// A peer with a bad copy of one small segment is caught by the sha256 its
/// source vouches for, not trusted.
#[tokio::test(flavor = "multi_thread")]
async fn small_segments_bad_claim_rejected() {
    let _c = with_chunk(1 << 20);
    const SEG_SIZE: i64 = 4 << 10;
    let content = pattern(64 << 10, b'b');
    let path = "w.k4.safetensors";
    let f = PullFleet::with(
        &[(path, &content)],
        None,
        |m| m.segment_sizes = rule("*.k4.safetensors", SEG_SIZE),
        |_| {},
    )
    .await;
    let sel = range_sel(path, vec![br(0, 16 << 10)]);
    let (first, first_st) = f.peer(sel.clone());
    first.reconcile(&bg()).await.expect("Reconcile");
    // Damage segment 2 on disk; the first peer still says it holds it.
    let fh = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(first_st.file_path("glm", "r1", path))
        .expect("open");
    fh.write_all_at(b"XXXX", (2 * SEG_SIZE + 5) as u64)
        .expect("write");
    drop(fh);

    let (ts, _) = counting_server(daemon_server(&first_st, &first, false, false)).await;
    let st2 = f.store();
    let second = Daemon::new(config(
        "spark-2",
        &["peer"],
        &st2,
        vec![f.model.clone()],
        sel,
        static_peers(&[&ts.addr, &f.root_ts.addr]),
    ));
    second.reconcile(&bg()).await.expect("Reconcile");
    let got = std::fs::read(st2.file_path("glm", "r1", path)).expect("read");
    assert!(
        got[..16 << 10] == content[..16 << 10],
        "the second peer holds the bad copy"
    );
}

/// Eviction removes a chunk of small segments at once, and the state on
/// disk stays well under the size of one bool a segment.
#[tokio::test(flavor = "multi_thread")]
async fn small_segments_evict_by_chunk() {
    let _c = with_chunk(64 << 10);
    const SEG_SIZE: i64 = 4 << 10;
    let content = pattern(1 << 20, b'e'); // 256 segments, 16 chunks
    let path = "w.k4.safetensors";
    let f = PullFleet::with(
        &[(path, &content)],
        None,
        |m| m.segment_sizes = rule("*.k4.safetensors", SEG_SIZE),
        |c| c.disk_budget = 1 << 40,
    )
    .await;
    let (peer, _st) = f.peer(range_sel(path, vec![br(0, 1 << 20)]));
    peer.reconcile(&bg()).await.expect("Reconcile");
    // The root holds all of it; it can fetch it again, so it may evict.
    let mf = Arc::new(f.root_st.load_manifest("glm", "r1").expect("manifest"));
    let fi = mf.files.iter().position(|x| x.path == path).expect("file");
    let fm = mf.files[fi].clone();
    let rs = f.root.rev_state(&mf).expect("state");
    let vs = held_chunks(&mf, &rs, fi, None);
    assert!(
        vs.len() == 16
            && vs[0].runs.len() == 1
            && vs[0].runs[0] == [0, 16]
            && vs[3].runs[0] == [48, 64]
            && vs[0].bytes == 64 << 10,
        "victims: {} of {:?}, {} bytes; want 16 chunks of 16 segments, 64 KiB",
        vs.len(),
        vs[0].runs,
        vs[0].bytes
    );
    let before = f.root_st.file_allocated("glm", "r1", &fm.path);
    let (ok, err) = f.root.evict(&vs[3]);
    assert!(ok && err.is_none(), "evict: {ok}, {err:?}");
    let after = f.root_st.file_allocated("glm", "r1", &fm.path);
    assert!(
        before - after >= 64 << 10,
        "evicting a 64 KiB chunk freed {} bytes",
        before - after
    );
    let saved = f.root_st.load_state(&mf).expect("state");
    let sfs = saved.file_state(&fm);
    for (i, &d) in sfs.segments_done.iter().enumerate() {
        assert!(
            d != (48..64).contains(&i),
            "segment {i} held = {d} after evicting chunk 3"
        );
    }
    let chunk5 = Victim {
        mf: mf.clone(),
        rs: rs.clone(),
        fi,
        chunk: 5,
        runs: Vec::new(),
        bytes: 0,
        used: 0,
    };
    if !f.root.in_use(&chunk5) {
        let done = f
            .root
            .begin_use("glm", "r1", &fm, 5 * (64 << 10) + 100, 5 * (64 << 10) + 200);
        assert!(f.root.in_use(&chunk5), "a chunk being served is not in use");
        drop(done);
    }
}

/// State for the release's scale stays small: tens of MB at most for 821 GB
/// of width files in 64 KiB segments, and it loads quickly.
#[test]
fn small_segments_state_scale() {
    let _c = with_chunk(DEFAULT_SEGMENT_SIZE);
    const SEG_SIZE: i64 = 64 << 10;
    let (_dir, st) = temp_store();
    // 821 GB as 230 width files of about 3.57 GB.
    const FILES: usize = 230;
    const SIZE: i64 = 3_570_000_000;
    let m = Manifest {
        model: "glm".into(),
        revision: "r1".into(),
        files: (0..FILES)
            .map(|i| FileManifest {
                path: format!("experts/layer-{:03}.k{}.safetensors", i / 3, 2 + i % 3),
                size: SIZE,
                segment_size: SEG_SIZE,
                ..FileManifest::default()
            })
            .collect(),
        ..Manifest::default()
    };
    let rs = RevisionState::new(&m);
    // One rank's halves at TP=4: every fourth run of three segments held,
    // some origin and some requester trust; a fully held file too.
    for (fi, fm) in m.files.iter().enumerate() {
        let mut fs = rs.file_state(fm);
        for (i, d) in fs.segments_done.iter_mut().enumerate() {
            *d = fi == 0 || (i / 3) % 4 == 0;
        }
        rs.set_file_state(fs);
        for i in (0..fm.num_segments()).step_by(12) {
            rs.set_trust(fm, i, TRUST_ORIGIN);
            if i % 120 == 0 {
                rs.set_trust(fm, i, TRUST_REQUESTER);
            }
        }
    }
    let start = Instant::now();
    st.save_state(&rs).expect("save state");
    let save_took = start.elapsed();
    let size = std::fs::metadata(st.dir().join("state").join("glm").join("r1.json"))
        .expect("stat")
        .len();
    let start = Instant::now();
    let got = st.load_state(&m).expect("load state");
    let load_took = start.elapsed();
    eprintln!(
        "state: {} segments, {:.1} MB on disk, saved in {save_took:?}, loaded in {load_took:?}",
        FILES * m.files[0].num_segments(),
        size as f64 / 1e6
    );
    assert!(
        size <= 50 << 20,
        "state file is {size} bytes, want tens of MB at most"
    );
    assert!(
        load_took <= Duration::from_secs(10),
        "state took {load_took:?} to load"
    );
    let fs = got.file_state(&m.files[1]);
    assert!(
        fs.segments_done[0]
            && !fs.segments_done[3]
            && fs.segments_done[12]
            && fs.trust_of(12) == TRUST_ORIGIN
            && fs.trust_of(120) == TRUST_REQUESTER
            && fs.trust_of(1) == TRUST_MANIFEST,
        "state did not round-trip"
    );
}
