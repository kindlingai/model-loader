//! Port of `small_test.go`.

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};

use super::testutil::{body, fetch, fetcher_func, manifest, sha_hex, temp_store, with_chunk};
use super::*;
use crate::source::BoxFuture;
use crate::store::{FileManifest, RevisionState, TRUST_ORIGIN};

/// Serves content and vouches for each segment of what it is asked for, as
/// a peer does, unless `single`, when it vouches only for a request of one
/// segment (a peer too old for runs).
struct ClaimingFetcher {
    content: Vec<u8>,
    seg: i64,
    single: bool,
    calls: AtomicI32,
    lengths: Mutex<Vec<i64>>,
}

impl ClaimingFetcher {
    fn new(content: &[u8], seg: i64, single: bool) -> Arc<ClaimingFetcher> {
        Arc::new(ClaimingFetcher {
            content: content.to_vec(),
            seg,
            single,
            calls: AtomicI32::new(0),
            lengths: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> i32 {
        self.calls.load(Ordering::SeqCst)
    }

    fn lengths(&self) -> Vec<i64> {
        self.lengths.lock().expect("lock").clone()
    }

    fn fetched(&self, offset: i64, length: i64) -> Fetched {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.lengths.lock().expect("lock").push(length);
        let b = body(self.content[offset as usize..(offset + length) as usize].to_vec());
        if self.single && length > self.seg {
            return Fetched::new(b);
        }
        let mut claims = Claims::default();
        let mut off = offset;
        while off < offset + length {
            let end = (off + self.seg).min(self.content.len() as i64);
            claims
                .sums
                .push(sha_hex(&self.content[off as usize..end as usize]));
            claims.trusts.push(TRUST_ORIGIN.to_string());
            off += self.seg;
        }
        Fetched { body: b, claims }
    }
}

impl Fetcher for ClaimingFetcher {
    fn open<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        let f = self.fetched(offset, length);
        Box::pin(async move { Ok(f) })
    }
}

const SEG: i64 = 4 << 10;

fn small_fm(len: usize) -> FileManifest {
    FileManifest {
        path: "w".into(),
        size: len as i64,
        segment_size: SEG,
        ..FileManifest::default()
    }
}

// Consecutive small segments of one chunk are fetched as one range; a
// chunk boundary starts a new one.
#[tokio::test]
async fn fetch_file_runs() {
    let _c = with_chunk(16 << 10);
    let (_d, st) = temp_store();
    let content = b"0123456789abcdef".repeat((64 << 10) / 16); // 16 segments, 4 chunks
    let fm = small_fm(content.len());
    let m = manifest(vec![fm.clone()]);
    let rs = Arc::new(RevisionState::new(&m));
    let mut need = vec![false; 16];
    for i in [1, 2, 3, 4, 5, 9] {
        // chunk 0: 1-3, chunk 1: 4-5, chunk 2: 9
        need[i] = true;
    }
    let src = ClaimingFetcher::new(&content, SEG, false);
    let opts = Options {
        need: Some(need.clone()),
        ..Options::default()
    };
    fetch(&st, &fm, &rs, vec![src.clone()], opts)
        .await
        .expect("FetchFile");
    assert_eq!(
        src.calls(),
        3,
        "requests ({:?}), want 3: one per chunk",
        src.lengths()
    );
    let fs = rs.file_state(&fm);
    for (i, n) in need.iter().enumerate() {
        assert_eq!(fs.segments_done[i], *n, "segment {i} held");
    }
    let sums = st.segment_sums("m", "r1", &fm, 0, 16);
    for (i, n) in need.iter().enumerate() {
        assert_eq!(
            !sums[i].is_empty(),
            *n,
            "segment {i} side-file sha256 {:?}, held {n}",
            sums[i]
        );
    }
}

// A source that vouches only for one segment at a time is fetched from
// segment by segment, after the run it could not vouch for.
#[tokio::test]
async fn fetch_file_run_falls_back_to_segments() {
    let _c = with_chunk(16 << 10);
    let (_d, st) = temp_store();
    let content = vec![b'x'; 16 << 10];
    let fm = small_fm(content.len());
    let m = manifest(vec![fm.clone()]);
    let rs = Arc::new(RevisionState::new(&m));
    let src = ClaimingFetcher::new(&content, SEG, true);
    fetch(&st, &fm, &rs, vec![src.clone()], Options::default())
        .await
        .expect("FetchFile");
    assert_eq!(
        src.calls(),
        5,
        "requests ({:?}), want 5: the run, then each of 4 segments",
        src.lengths()
    );
    assert!(rs.file_state(&fm).complete, "file not complete");
}

// One bad segment in a run fails only that segment, which is fetched from
// the next source.
#[tokio::test]
async fn fetch_file_run_bad_segment() {
    let _c = with_chunk(16 << 10);
    let (_d, st) = temp_store();
    let content = vec![b'y'; 16 << 10];
    let mut bad = content.clone();
    bad[2 * SEG as usize + 7] = b'z';
    let fm = small_fm(content.len());
    let m = manifest(vec![fm.clone()]);
    let rs = Arc::new(RevisionState::new(&m));
    let liar = ClaimingFetcher::new(&bad, SEG, false);
    // The liar's claims are of the good bytes.
    let good = ClaimingFetcher::new(&content, SEG, false);
    let lying = fetcher_func(move |_ctx, _path, offset, length| {
        let claims = good.fetched(offset, length).claims;
        let body = liar.fetched(offset, length).body;
        Box::pin(async move { Ok(Fetched { body, claims }) })
    });
    let honest = ClaimingFetcher::new(&content, SEG, false);
    fetch(
        &st,
        &fm,
        &rs,
        vec![lying, honest.clone()],
        Options::default(),
    )
    .await
    .expect("FetchFile");
    assert!(rs.file_state(&fm).complete, "file not complete");
    assert!(
        honest.calls() > 0,
        "the honest source was never asked for the bad segment"
    );
}
