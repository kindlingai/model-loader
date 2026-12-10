//! Unit tests for [`Registry::hf_passthrough`] and [`HuggingfaceSource::passthrough`].

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::Full;
use reqwest::header::HeaderValue;
use reqwest::{Method, StatusCode};
use tokio_util::sync::CancellationToken;

use super::source_test::{
    Req, header, not_found, redirect, respond, rewrite_transport, serve, serve_content,
};
use super::{ErrorKind, Registry};

#[tokio::test]
async fn passthrough_forwards_auth_to_hub_and_strips_on_redirect() {
    let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let s = seen.clone();
    let srv = serve(Arc::new(move |r: Req| {
        s.lock()
            .expect("lock")
            .push((r.uri().path().to_string(), header(&r, "Authorization")));
        match r.uri().path() {
            // Same-hub relative redirect keeps Authorization; CDN redirect strips it.
            "/org/gated/resolve/refs%2Fpr%2F1/dir/w.bin" => {
                redirect("/org/gated/resolve/commit123/dir/w.bin")
            }
            "/org/gated/resolve/commit123/dir/w.bin" => {
                redirect("https://cas-bridge.xethub.hf.co/signed/w.bin")
            }
            "/signed/w.bin" => respond(200, "payload"),
            // Unauthenticated caller must never inherit the node's own HF_TOKEN.
            "/org/gated/resolve/main/noauth.bin" => respond(401, "unauthorized"),
            // Explicit non-default port and scheme downgrade must strip Authorization.
            "/org/gated/resolve/main/altport.bin" => {
                redirect("https://huggingface.co:8443/on-alt-port")
            }
            "/on-alt-port" => respond(200, "alt-port"),
            "/org/gated/resolve/main/downgrade.bin" => redirect("http://huggingface.co/plain"),
            "/plain" => respond(200, "plain"),
            _ => not_found(),
        }
    }))
    .await;

    let reg = Registry::with_transport_and_endpoint(
        rewrite_transport(&srv.url),
        "node_secret_token",
        crate::env::DEFAULT_HF_ENDPOINT,
    )
    .expect("registry");
    let cancel = CancellationToken::new();

    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/gated",
            "refs/pr/1",
            "dir/w.bin",
            Some(HeaderValue::from_static("Bearer caller_tok")),
            None,
        )
        .await
        .expect("passthrough with auth");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await.expect("body"), Bytes::from("payload"));

    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/gated",
            "main",
            "noauth.bin",
            None,
            None,
        )
        .await
        .expect("passthrough without auth");
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/gated",
            "main",
            "altport.bin",
            Some(HeaderValue::from_static("Bearer caller_tok")),
            None,
        )
        .await
        .expect("passthrough alt port");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await.expect("body"), Bytes::from("alt-port"));

    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/gated",
            "main",
            "downgrade.bin",
            Some(HeaderValue::from_static("Bearer caller_tok")),
            None,
        )
        .await
        .expect("passthrough downgrade");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await.expect("body"), Bytes::from("plain"));

    assert_eq!(
        *seen.lock().expect("lock"),
        vec![
            (
                "/org/gated/resolve/refs%2Fpr%2F1/dir/w.bin".to_string(),
                "Bearer caller_tok".to_string(),
            ),
            (
                "/org/gated/resolve/commit123/dir/w.bin".to_string(),
                "Bearer caller_tok".to_string(),
            ),
            ("/signed/w.bin".to_string(), String::new()),
            (
                "/org/gated/resolve/main/noauth.bin".to_string(),
                String::new(),
            ),
            (
                "/org/gated/resolve/main/altport.bin".to_string(),
                "Bearer caller_tok".to_string(),
            ),
            ("/on-alt-port".to_string(), String::new()),
            (
                "/org/gated/resolve/main/downgrade.bin".to_string(),
                "Bearer caller_tok".to_string(),
            ),
            ("/plain".to_string(), String::new()),
        ]
    );
}

#[tokio::test]
async fn passthrough_forwards_range_and_returns_non_2xx_as_is() {
    let seen_ranges = Arc::new(Mutex::new(Vec::<(String, String, String)>::new()));
    let sr = seen_ranges.clone();
    let srv = serve(Arc::new(move |r: Req| {
        sr.lock().expect("lock").push((
            r.method().to_string(),
            r.uri().path().to_string(),
            header(&r, "Range"),
        ));
        match r.uri().path() {
            "/org/pub/resolve/main/w.bin" => redirect("https://cdn.example/w.bin"),
            "/w.bin" if r.method() == ::http::Method::HEAD => ::http::Response::builder()
                .status(200)
                .header("Content-Length", "10")
                .body(Full::new(Bytes::new()))
                .expect("response"),
            "/w.bin" => serve_content(&r, b"0123456789"),
            "/org/pub/resolve/main/unauth.bin" => respond(401, "need token"),
            "/org/pub/resolve/main/missing.bin" => not_found(),
            "/org/pub/resolve/main/bad-range.bin" => respond(416, "range not satisfiable"),
            "/org/pub/resolve/main/upstream-err.bin" => respond(502, "bad gateway"),
            _ => not_found(),
        }
    }))
    .await;

    let reg = Registry::routed_to(&srv.url);
    let cancel = CancellationToken::new();

    // Ranged GET follows redirect and preserves Range on the CDN request.
    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/pub",
            "main",
            "w.bin",
            None,
            Some(HeaderValue::from_static("bytes=2-5")),
        )
        .await
        .expect("ranged GET");
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers()
            .get("Content-Range")
            .and_then(|v| v.to_str().ok()),
        Some("bytes 2-5/10")
    );
    assert_eq!(resp.bytes().await.expect("body"), Bytes::from("2345"));

    // HEAD method is preserved across redirects.
    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::HEAD,
            "org/pub",
            "main",
            "w.bin",
            None,
            None,
        )
        .await
        .expect("HEAD");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("Content-Length")
            .and_then(|v| v.to_str().ok()),
        Some("10")
    );

    // Non-2xx responses are returned directly rather than turned into errors.
    for (path, want_status, want_body) in [
        ("unauth.bin", StatusCode::UNAUTHORIZED, "need token"),
        ("missing.bin", StatusCode::NOT_FOUND, "404 page not found\n"),
        (
            "bad-range.bin",
            StatusCode::RANGE_NOT_SATISFIABLE,
            "range not satisfiable",
        ),
        ("upstream-err.bin", StatusCode::BAD_GATEWAY, "bad gateway"),
    ] {
        let resp = reg
            .hf_passthrough(&cancel, &Method::GET, "org/pub", "main", path, None, None)
            .await
            .unwrap_or_else(|e| panic!("{path}: unexpected error {e}"));
        assert_eq!(resp.status(), want_status, "{path}");
        assert_eq!(
            resp.bytes().await.expect("body"),
            Bytes::from(want_body),
            "{path}"
        );
    }

    assert_eq!(
        seen_ranges.lock().expect("lock")[..4],
        [
            (
                "GET".to_string(),
                "/org/pub/resolve/main/w.bin".to_string(),
                "bytes=2-5".to_string(),
            ),
            (
                "GET".to_string(),
                "/w.bin".to_string(),
                "bytes=2-5".to_string(),
            ),
            (
                "HEAD".to_string(),
                "/org/pub/resolve/main/w.bin".to_string(),
                String::new(),
            ),
            ("HEAD".to_string(), "/w.bin".to_string(), String::new()),
        ]
    );
}

#[tokio::test]
async fn passthrough_redirect_limit_bad_location_and_cancel() {
    let srv = serve(Arc::new(|r: Req| match r.uri().path() {
        // Exactly 5 redirects succeeds.
        "/org/repo/resolve/main/five.bin" => redirect("/hop/1"),
        "/hop/1" => redirect("/hop/2"),
        "/hop/2" => redirect("/hop/3"),
        "/hop/3" => redirect("/hop/4"),
        "/hop/4" => redirect("https://cdn.example/hop/5"),
        "/hop/5" => respond(200, "reached"),
        // 6 redirects fails with too many redirects.
        "/org/repo/resolve/main/six.bin" => redirect("/loop/1"),
        "/loop/1" => redirect("/loop/2"),
        "/loop/2" => redirect("/loop/3"),
        "/loop/3" => redirect("/loop/4"),
        "/loop/4" => redirect("/loop/5"),
        "/loop/5" => redirect("/loop/6"),
        "/loop/6" => respond(200, "unreachable"),
        // 302 without Location header.
        "/org/repo/resolve/main/noloc.bin" => respond(302, ""),
        // 302 with unparsable Location header.
        "/org/repo/resolve/main/badloc.bin" => redirect("http://[::1"),
        _ => not_found(),
    }))
    .await;

    let reg = Registry::routed_to(&srv.url);
    let cancel = CancellationToken::new();

    let resp = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/repo",
            "main",
            "five.bin",
            None,
            None,
        )
        .await
        .expect("5 redirects should succeed");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await.expect("body"), Bytes::from("reached"));

    let err = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/repo",
            "main",
            "six.bin",
            None,
            None,
        )
        .await
        .expect_err(">5 redirects should fail");
    assert_eq!(
        err.to_string(),
        "huggingface source: GET https://huggingface.co/org/repo/resolve/main/six.bin: too many redirects"
    );

    let err = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/repo",
            "main",
            "noloc.bin",
            None,
            None,
        )
        .await
        .expect_err("missing Location should fail");
    assert_eq!(
        err.to_string(),
        "huggingface source: GET https://huggingface.co/org/repo/resolve/main/noloc.bin: 302 Found: http: no Location header in response"
    );

    let err = reg
        .hf_passthrough(
            &cancel,
            &Method::GET,
            "org/repo",
            "main",
            "badloc.bin",
            None,
            None,
        )
        .await
        .expect_err("bad Location should fail");
    assert!(
        err.to_string().starts_with(
            r#"huggingface source: GET https://huggingface.co/org/repo/resolve/main/badloc.bin: 302 Found: parse "http://[::1":"#
        ),
        "unexpected error: {err}"
    );

    let canceled = CancellationToken::new();
    canceled.cancel();
    let err = reg
        .hf_passthrough(
            &canceled,
            &Method::GET,
            "org/repo",
            "main",
            "five.bin",
            None,
            None,
        )
        .await
        .expect_err("canceled request should fail");
    assert_eq!(err.kind(), ErrorKind::Canceled);
    assert_eq!(
        err.to_string(),
        "huggingface source: GET https://huggingface.co/org/repo/resolve/main/five.bin: context canceled"
    );
}
