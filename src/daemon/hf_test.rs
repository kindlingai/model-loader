//! Tests for the Hugging Face-compatible `/hf/{owner}/{repo}/resolve/{rev}/{path...}` route.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use http::StatusCode;
use http_body_util::Full;

use super::Daemon;
use super::contract_test::{fake_hub, hf_model};
use super::testutil::*;
use crate::catalog::Selection;
use crate::server::{Reply, serve_request};
use crate::source;

#[tokio::test(flavor = "multi_thread")]
async fn hf_route_serves_a_cataloged_repo_by_commit() {
    let _c = chunk1();
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
    let config_bytes = br#"{"a":1}"#.to_vec();
    let weights = pattern(100, b'w');
    let hub = fake_hub(
        COMMIT,
        vec![(
            "org/full",
            BTreeMap::from([
                ("config.json".to_string(), config_bytes.clone()),
                ("w.bin".to_string(), weights.clone()),
            ]),
        )],
    )
    .await;

    let (_dir, st) = temp_store();
    let mut c = config(
        "nas",
        &["root"],
        &st,
        vec![hf_model("full", "main", "org/full")],
        Selection::default(),
        static_peers(&[]),
    );
    c.segment_size = 10;
    c.sources = source::Registry::routed_to(&hub.url);
    let d = Daemon::new(c);
    let srv = serve(daemon_server(&st, &d, true, false)).await;
    let client = reqwest::Client::new();

    // Commit SHA match with Range header: 206 Partial Content.
    let resp = client
        .get(format!("{}/hf/org/full/resolve/{COMMIT}/w.bin", srv.url))
        .header("Range", "bytes=10-19")
        .send()
        .await
        .expect("range get");
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers()
            .get("Content-Range")
            .and_then(|v| v.to_str().ok()),
        Some("bytes 10-19/100")
    );
    let body = resp.bytes().await.expect("range body");
    assert_eq!(&body[..], &weights[10..20]);

    // Case-insensitive repo name and catalog revision match: 200 OK.
    let resp = client
        .get(format!("{}/hf/ORG/Full/resolve/main/config.json", srv.url))
        .send()
        .await
        .expect("revision get");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.bytes().await.expect("config body");
    assert_eq!(&body[..], &config_bytes[..]);

    // Bytes went through the store.
    let mf = st
        .load_manifest("full", "main")
        .expect("manifest stored for full@main");
    assert_eq!(mf.commit, COMMIT);
}

#[tokio::test(flavor = "multi_thread")]
async fn hf_route_passes_an_uncataloged_repo_through_with_the_askers_token() {
    let _c = chunk1();
    let content = pattern(32, b'x');
    let content_for_hub = content.clone();
    let hub = serve(handler(move |req| {
        let path = req.uri.path().to_string();
        let auth = req.header("Authorization");
        let range = req.header("Range");
        let content = content_for_hub.clone();
        Box::pin(async move {
            if path != "/org/other/resolve/abc/f.bin" {
                return Reply::not_found();
            }
            if auth != "Bearer tok" {
                let mut r = reply(401, "unauthorized");
                r.set_header("X-Upstream-Secret", "drop-me");
                return r;
            }
            let (mut start, mut end) = (0usize, content.len() - 1);
            let mut status = 200;
            if !range.is_empty() {
                let spec = range.trim_start_matches("bytes=");
                let (a, b) = spec.split_once('-').unwrap_or((spec, ""));
                start = a.parse().unwrap_or(0);
                if !b.is_empty() {
                    end = b.parse().unwrap_or(content.len() - 1);
                }
                status = 206;
            }
            let slice = content[start..=end].to_vec();
            let mut r = reply(status, slice);
            r.set_header("Content-Type", "application/octet-stream");
            r.set_header("Accept-Ranges", "bytes");
            r.set_header("ETag", "\"etag-f-bin\"");
            r.set_header("Set-Cookie", "session=drop-me");
            if status == 206 {
                r.set_header(
                    "Content-Range",
                    &format!("bytes {start}-{end}/{}", content.len()),
                );
            }
            r
        })
    }))
    .await;

    let (_dir, st) = temp_store();
    let mut c = config(
        "nas",
        &["root"],
        &st,
        vec![],
        Selection::default(),
        static_peers(&[]),
    );
    c.segment_size = 10;
    c.sources = source::Registry::routed_to(&hub.url);
    let d = Daemon::new(c);
    let srv = serve(daemon_server(&st, &d, true, false)).await;
    let client = reqwest::Client::new();
    let url = format!("{}/hf/org/other/resolve/abc/f.bin", srv.url);

    // With asker's Bearer token and Range: 206 + first 5 bytes + allowlisted headers only.
    let resp = client
        .get(&url)
        .header("Authorization", "Bearer tok")
        .header("Range", "bytes=0-4")
        .send()
        .await
        .expect("passthrough range get");
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers()
            .get("Content-Range")
            .and_then(|v| v.to_str().ok()),
        Some("bytes 0-4/32")
    );
    assert_eq!(
        resp.headers().get("ETag").and_then(|v| v.to_str().ok()),
        Some("\"etag-f-bin\"")
    );
    assert!(resp.headers().get("Set-Cookie").is_none());
    let body = resp.bytes().await.expect("passthrough range body");
    assert_eq!(&body[..], &content[0..5]);

    // HEAD returns headers without a body.
    let resp = client
        .head(&url)
        .header("Authorization", "Bearer tok")
        .send()
        .await
        .expect("passthrough head");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("Content-Length")
            .and_then(|v| v.to_str().ok()),
        Some("32")
    );
    assert_eq!(
        resp.headers().get("ETag").and_then(|v| v.to_str().ok()),
        Some("\"etag-f-bin\"")
    );
    assert!(resp.headers().get("Set-Cookie").is_none());
    let body = resp.bytes().await.expect("passthrough head body");
    assert!(body.is_empty());

    // Without Authorization: 401 from the Hub, non-allowlisted headers stripped.
    let resp = client.get(&url).send().await.expect("passthrough unauth");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert!(resp.headers().get("X-Upstream-Secret").is_none());

    // Nothing was stored in the local store.
    assert!(st.load_manifest("other", "abc").is_err());
    assert!(st.revisions().expect("revisions").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn hf_route_on_a_peer_is_404_for_an_unknown_repo() {
    let _c = chunk1();
    let (_dir, st) = temp_store();
    let c = config(
        "peer1",
        &["peer"],
        &st,
        vec![],
        Selection::default(),
        static_peers(&[]),
    );
    let d = Daemon::new(c);
    let srv = serve(daemon_server(&st, &d, false, false)).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{}/hf/org/none/resolve/main/x", srv.url))
        .send()
        .await
        .expect("peer get");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn hf_route_rejects_invalid_paths() {
    let _c = chunk1();
    let hub_hits = Arc::new(AtomicUsize::new(0));
    let hits = hub_hits.clone();
    let hub = serve(handler(move |_| {
        hits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { reply(200, "unexpected") })
    }))
    .await;

    let (_dir, st) = temp_store();
    let mut c = config(
        "nas",
        &["root"],
        &st,
        vec![],
        Selection::default(),
        static_peers(&[]),
    );
    c.sources = source::Registry::routed_to(&hub.url);
    let d = Daemon::new(c);
    let h = daemon_server(&st, &d, true, false);

    let bad_paths = [
        "/hf/../repo/resolve/main/f.bin",
        "/hf/org/./resolve/main/f.bin",
        "/hf/org%2Fextra/repo/resolve/main/f.bin",
        "/hf/org/repo%2Fextra/resolve/main/f.bin",
        "/hf/org/repo/resolve/../f.bin",
        "/hf/org/repo/resolve/./f.bin",
        "/hf/org/repo/resolve/main/a/../b",
        "/hf/org/repo/resolve/main/a/./b",
        "/hf/org/repo/resolve/main/a//b",
        "/hf/org/repo/resolve/main/a/",
        "/hf/org/repo/resolve/main/",
        "/hf//repo/resolve/main/f.bin",
        "/hf/org/repo/resolve/main/%2e%2e",
    ];
    for uri in bad_paths {
        let req = http::Request::builder()
            .method("GET")
            .uri(uri)
            .body(Full::new(Bytes::new()))
            .expect("request");
        let resp = serve_request(&*h, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "uri={uri}");
    }
    assert_eq!(
        hub_hits.load(Ordering::SeqCst),
        0,
        "invalid paths must never reach passthrough"
    );
}
