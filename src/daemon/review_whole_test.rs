//! Port of `review_whole_test.go`.

use std::os::unix::fs::FileExt;

use tokio_util::sync::CancellationToken;

use super::disk::held_chunks;
use super::testutil::*;
use crate::catalog::SegmentSizeRule;
use crate::server::HEADER_SEGMENT_SHA256;

/// Regression (review of #30): a root that downloads a file of small
/// segments whole records each segment's sha256 then, from the bytes it
/// checked whole. After eviction makes the file partial it still vouches
/// for every held segment, a re-verify keeps them, and bytes that rot
/// later are vouched for with the sha256 they had, so a copier rejects
/// them.
#[tokio::test(flavor = "multi_thread")]
async fn whole_download_small_segments_vouched() {
    let _c = with_chunk(16 << 10);
    const SEG: usize = 4 << 10;
    let content = pattern(64 << 10, b'w'); // 16 segments, 4 chunks
    let f = PullFleet::with(
        &[("w.k4.safetensors", &content)],
        Some(wanted(&["glm"])),
        |m| {
            m.segment_sizes = vec![SegmentSizeRule {
                path: "*.k4.safetensors".into(),
                size: SEG as i64,
            }]
        },
        |_| {},
    )
    .await;
    f.root
        .reconcile(&CancellationToken::new())
        .await
        .expect("Reconcile");
    let mf = std::sync::Arc::new(f.root_st.load_manifest("glm", "r1").expect("manifest"));
    let fi = mf
        .files
        .iter()
        .position(|x| x.path == "w.k4.safetensors")
        .expect("file");
    let fm = mf.files[fi].clone();
    assert!(
        fm.segment_size == SEG as i64 && !fm.hashed(),
        "manifest entry {fm:?}"
    );
    let sums = f.root_st.segment_sums("glm", "r1", &fm, 0, 16);
    for (i, h) in sums.iter().enumerate() {
        assert_eq!(
            *h,
            sha_hex(&content[i * SEG..(i + 1) * SEG]),
            "side-file sha256 of segment {i}"
        );
    }

    let rs = f.root.rev_state(&mf).expect("state");
    let vs = held_chunks(&mf, &rs, fi, None);
    let (ok, err) = f.root.evict(&vs[0]);
    assert!(ok && err.is_none(), "evict: {ok} {err:?}");
    let (dropped, err) = f.root_st.reverify(&mf, &rs);
    assert!(
        err.is_ok() && dropped == 0,
        "Reverify after evicting a chunk: dropped {dropped}, {err:?}; want none"
    );

    // Segment 6 rots on disk after the whole-file check.
    let fh = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(f.root_st.file_path("glm", "r1", &fm.path))
        .expect("open");
    fh.write_all_at(b"ROT", (6 * SEG + 9) as u64)
        .expect("write");
    drop(fh);
    let ts = serve(daemon_server(&f.root_st, &f.root, false, false)).await;
    let resp = client()
        .get(format!("{}/blob/glm/r1/w.k4.safetensors", ts.url))
        .header("Range", "bytes=16384-32767") // segments 4-7
        .send()
        .await
        .expect("GET");
    let code = resp.status().as_u16();
    let claims: Vec<String> = resp
        .headers()
        .get(HEADER_SEGMENT_SHA256)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .split(',')
        .map(str::to_string)
        .collect();
    let body = resp.bytes().await.expect("body");
    assert!(
        code == 206 && claims.len() == 4,
        "status {code}, claims {claims:?}: a partial whole-downloaded file must still vouch"
    );
    assert_eq!(
        claims[2], sums[6],
        "the claim for the rotten segment is not the sha256 recorded at download"
    );
    let served = &body[2 * SEG..3 * SEG];
    assert!(
        sha_hex(served) != claims[2] && served != &content[6 * SEG..7 * SEG],
        "expected the served bytes to be rotten, and not to match the claim"
    );
}
