//! Source unit tests against local hyper HTTP/TLS servers.

use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::Full;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use reqwest::Url;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use super::huggingface::HuggingfaceSource;
use super::transport::Transport;
use super::*;
use crate::catalog::Source as CatalogSource;

pub(super) type Req = ::http::Request<()>;
pub(super) type Resp = ::http::Response<Full<Bytes>>;
pub(super) type Handler = Arc<dyn Fn(Req) -> Resp + Send + Sync>;

/// A local test server (Go's `httptest.Server`); it stops with the test's
/// runtime.
pub(super) struct TestServer {
    pub(super) url: String,
}

pub(super) async fn serve(h: Handler) -> TestServer {
    serve_on(h, None).await
}

async fn serve_on(h: Handler, tls: Option<tokio_rustls::TlsAcceptor>) -> TestServer {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = ln.local_addr().expect("addr");
    let scheme = if tls.is_some() { "https" } else { "http" };
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = ln.accept().await else {
                return;
            };
            let h = h.clone();
            let tls = tls.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: ::http::Request<hyper::body::Incoming>| {
                    let (parts, _) = req.into_parts();
                    let resp = h(::http::Request::from_parts(parts, ()));
                    async move { Ok::<_, Infallible>(resp) }
                });
                let builder = auto::Builder::new(TokioExecutor::new());
                match tls {
                    Some(acceptor) => {
                        if let Ok(s) = acceptor.accept(stream).await {
                            let _ = builder.serve_connection(TokioIo::new(s), svc).await;
                        }
                    }
                    None => {
                        let _ = builder.serve_connection(TokioIo::new(stream), svc).await;
                    }
                }
            });
        }
    });
    TestServer {
        url: format!("{scheme}://{addr}"),
    }
}

pub(super) fn respond(status: u16, body: impl Into<Bytes>) -> Resp {
    ::http::Response::builder()
        .status(status)
        .body(Full::new(body.into()))
        .expect("response")
}

pub(super) fn not_found() -> Resp {
    respond(404, "404 page not found\n")
}

pub(super) fn redirect(to: &str) -> Resp {
    ::http::Response::builder()
        .status(302)
        .header("Location", to)
        .body(Full::new(Bytes::new()))
        .expect("response")
}

/// Go's `http.ServeContent` for a `bytes=a-b` range or none.
pub(super) fn serve_content(r: &Req, content: &[u8]) -> Resp {
    let Some(range) = r.headers().get("Range").and_then(|v| v.to_str().ok()) else {
        return respond(200, content.to_vec());
    };
    let spec = range.strip_prefix("bytes=").unwrap_or("");
    let (a, b) = spec.split_once('-').unwrap_or(("", ""));
    let start: usize = a.parse().unwrap_or(0);
    let end: usize = b
        .parse()
        .map_or(content.len() - 1, |e: usize| e.min(content.len() - 1));
    ::http::Response::builder()
        .status(206)
        .header(
            "Content-Range",
            format!("bytes {start}-{end}/{}", content.len()),
        )
        .body(Full::new(Bytes::copy_from_slice(&content[start..=end])))
        .expect("response")
}

pub(super) fn header(r: &Req, name: &str) -> String {
    r.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

/// A transport that sends every request to `target`'s host (Go's
/// `rewriteHostTransport`), so code that hardcodes `https://huggingface.co`
/// runs against a local server.
pub(super) fn rewrite_transport(target: &str) -> Arc<Transport> {
    let target = Url::parse(target).expect("target");
    let mut t = Transport::from_clients(
        client_builder(false).build().expect("client"),
        client_builder(false)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("client"),
    );
    t.rewrite = Some(Arc::new(move |u: &Url| {
        let mut u = u.clone();
        u.set_scheme(target.scheme()).expect("scheme");
        u.set_host(target.host_str()).expect("host");
        u.set_port(target.port()).expect("port");
        u
    }));
    Arc::new(t)
}

fn model(kind: SourceType, repo: &str, url: &str, revision: &str) -> Model {
    Model {
        name: "t".into(),
        source: CatalogSource {
            kind,
            repo: repo.into(),
            url: url.into(),
            magnet: String::new(),
        },
        revision: revision.into(),
        ..Default::default()
    }
}

async fn read_all(mut b: Body) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    b.read_to_end(&mut out).await?;
    Ok(out)
}

#[tokio::test]
async fn test_http_source_resolve_and_open() {
    let bad_range = Arc::new(Mutex::new(None::<String>));
    let br = bad_range.clone();
    let srv = serve(Arc::new(move |r: Req| match r.uri().path() {
        "/manifest.json" => respond(
            200,
            r#"{"files":[{"path":"a.bin","size":5,"sha256":"deadbeef"}]}"#,
        ),
        "/a.bin" => {
            let rng = header(&r, "Range");
            if rng != "bytes=2-4" {
                *br.lock().expect("lock") = Some(rng);
            }
            respond(206, "llo")
        }
        _ => not_found(),
    }))
    .await;

    let reg = Registry::new(false, "").expect("registry");
    let m = model(SourceType::Http, "", &srv.url, "v1");
    let src = reg.for_model(&m).expect("for");
    let cancel = CancellationToken::new();
    let resolved = src.resolve(&cancel, &m).await.expect("resolve");
    assert!(
        resolved.files.len() == 1
            && resolved.files[0].path == "a.bin"
            && resolved.files[0].size == 5,
        "unexpected resolved files: {:?}",
        resolved.files
    );
    assert_eq!(resolved.files[0].sha256, "deadbeef");
    let rc = src.open(&cancel, &m, "a.bin", 2, 3).await.expect("open");
    assert_eq!(read_all(rc).await.expect("read"), b"llo");
    assert_eq!(
        *bad_range.lock().expect("lock"),
        None,
        "unexpected Range header"
    );
}

#[tokio::test]
async fn test_http_source_resolve_errors_on_missing_manifest() {
    let srv = serve(Arc::new(|_| not_found())).await;
    let reg = Registry::new(false, "").expect("registry");
    let m = model(SourceType::Http, "", &srv.url, "v1");
    let src = reg.for_model(&m).expect("for");
    let err = src
        .resolve(&CancellationToken::new(), &m)
        .await
        .expect_err("expected error for missing manifest");
    assert_eq!(
        err.to_string(),
        format!("http source: GET {}/manifest.json: 404 Not Found", srv.url)
    );
}

const TEST_SHA: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
const TEST_COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

fn revision_info() -> Resp {
    respond(200, format!(r#"{{"sha":"{TEST_COMMIT}"}}"#))
}

#[tokio::test]
async fn test_huggingface_source_resolve() {
    let bad_query = Arc::new(Mutex::new(None::<String>));
    let bq = bad_query.clone();
    let srv = serve(Arc::new(move |r: Req| {
        let tree = format!("/api/models/org/repo/tree/{TEST_COMMIT}");
        match r.uri().path() {
            "/api/models/org/repo/revision/rev" => revision_info(),
            p if p == tree => {
                if r.uri().query() != Some("recursive=true") {
                    *bq.lock().expect("lock") = Some(r.uri().query().unwrap_or("").to_string());
                }
                respond(
                    200,
                    format!(
                        r#"[
                    {{"type":"directory","path":"subdir"}},
                    {{"type":"file","path":"config.json","size":10}},
                    {{"type":"file","path":"model.safetensors","size":999,"lfs":{{"oid":"{TEST_SHA}","size":123456}}}}
                ]"#
                    ),
                )
            }
            _ => not_found(),
        }
    }))
    .await;

    let hf = HuggingfaceSource::new(rewrite_transport(&srv.url), "");
    let m = model(SourceType::HuggingFace, "org/repo", "", "rev");
    let resolved = hf
        .resolve(&CancellationToken::new(), &m)
        .await
        .expect("resolve");
    assert_eq!(
        *bad_query.lock().expect("lock"),
        None,
        "expected recursive=true"
    );
    assert_eq!(resolved.commit, TEST_COMMIT);
    assert_eq!(
        resolved.files.len(),
        2,
        "directory entry should be skipped: {:?}",
        resolved.files
    );
    let lfs = resolved
        .files
        .iter()
        .find(|f| f.path == "model.safetensors")
        .expect("model.safetensors not found in resolved files");
    assert!(
        lfs.size == 123456 && lfs.sha256 == TEST_SHA,
        "lfs file not resolved from lfs block: {lfs:?}"
    );
}

// The token must reach huggingface.co for gated repos, but never the CDN
// host the Hub redirects downloads to.
#[tokio::test]
async fn test_huggingface_source_token_stays_on_hub() {
    let bad_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let ba = bad_auth.clone();
    let srv = serve(Arc::new(move |r: Req| {
        let want_auth = |want: &str| {
            let got = header(&r, "Authorization");
            if got != want {
                ba.lock()
                    .expect("lock")
                    .push(format!("{}: Authorization = {got:?}, want {want:?}", r.uri().path()));
            }
        };
        let tree = format!("/api/models/org/gated/tree/{TEST_COMMIT}");
        match r.uri().path() {
            "/api/models/org/gated/revision/rev" => {
                want_auth("Bearer hf_secret");
                revision_info()
            }
            p if p == tree => {
                want_auth("Bearer hf_secret");
                respond(
                    200,
                    format!(r#"[{{"type":"file","path":"w.bin","size":1,"lfs":{{"oid":"{TEST_SHA}","size":5}}}}]"#),
                )
            }
            "/org/gated/resolve/rev/w.bin" => {
                want_auth("Bearer hf_secret");
                redirect("https://cas-bridge.xethub.hf.co/signed/w.bin")
            }
            "/signed/w.bin" => {
                want_auth("");
                respond(200, "hello")
            }
            _ => not_found(),
        }
    }))
    .await;

    let reg = Registry::with_transport_and_endpoint(
        rewrite_transport(&srv.url),
        "hf_secret",
        crate::env::DEFAULT_HF_ENDPOINT,
    )
    .expect("registry");
    let m = model(SourceType::HuggingFace, "org/gated", "", "rev");
    let src = reg.for_model(&m).expect("for");
    let cancel = CancellationToken::new();
    src.resolve(&cancel, &m).await.expect("resolve");
    let rc = src.open(&cancel, &m, "w.bin", 0, 0).await.expect("open");
    assert_eq!(read_all(rc).await.expect("read"), b"hello");
    assert_eq!(*bad_auth.lock().expect("lock"), Vec::<String>::new());
}

// The segments of a file go to the CDN URL the Hub redirects it to, which is
// resolved once rather than per segment (#43), and again once expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_huggingface_source_resolves_each_file_once() {
    let content: Arc<Vec<u8>> = Arc::new("0123456789".repeat(100).into_bytes());
    let resolves = Arc::new(AtomicUsize::new(0));
    let expired = Arc::new(Mutex::new(String::new()));
    let bad_method = Arc::new(Mutex::new(None::<String>));
    let (res, exp, bm, c) = (
        resolves.clone(),
        expired.clone(),
        bad_method.clone(),
        content.clone(),
    );
    let srv = serve(Arc::new(move |r: Req| match r.uri().path() {
        "/org/repo/resolve/rev/w.bin" => {
            if r.method() != ::http::Method::HEAD {
                *bm.lock().expect("lock") = Some(r.method().to_string());
            }
            let n = res.fetch_add(1, Ordering::SeqCst) + 1;
            redirect(&format!(
                "https://cas-bridge.xethub.hf.co/signed/w.bin?sig={n}"
            ))
        }
        "/signed/w.bin" => {
            if r.uri().query().unwrap_or("") == *exp.lock().expect("lock") {
                return respond(403, "expired\n");
            }
            serve_content(&r, &c)
        }
        _ => not_found(),
    }))
    .await;

    let hf = Arc::new(HuggingfaceSource::new(rewrite_transport(&srv.url), ""));
    let m = Arc::new(model(SourceType::HuggingFace, "org/repo", "", "rev"));
    let read = |off: usize| {
        let (hf, m, content) = (hf.clone(), m.clone(), content.clone());
        async move {
            let cancel = CancellationToken::new();
            let rc = hf
                .open(&cancel, &m, "w.bin", off as i64, 10)
                .await
                .unwrap_or_else(|e| panic!("open at {off}: {e}"));
            let data = read_all(rc).await.expect("read");
            assert_eq!(data, &content[off..off + 10], "at {off}");
        }
    };
    let mut set = tokio::task::JoinSet::new();
    for i in 0..50 {
        set.spawn(read(i * 10));
    }
    while let Some(r) = set.join_next().await {
        r.expect("segment read");
    }
    assert_eq!(
        *bad_method.lock().expect("lock"),
        None,
        "resolve: want HEAD"
    );
    assert_eq!(
        resolves.load(Ordering::SeqCst),
        1,
        "50 segments resolved more than once"
    );

    *expired.lock().expect("lock") = "sig=1".into();
    read(0).await;
    read(10).await;
    assert_eq!(
        resolves.load(Ordering::SeqCst),
        2,
        "after expiry resolved the wrong number of times in all"
    );
}

// Without access to a gated repo the Hub still lists its files but masks
// each LFS sha256 with asterisks; resolve must fail rather than download.
#[tokio::test]
async fn test_huggingface_source_resolve_rejects_masked_sha() {
    let srv = serve(Arc::new(|r: Req| {
        let tree = format!("/api/models/org/gated/tree/{TEST_COMMIT}");
        match r.uri().path() {
            "/api/models/org/gated/revision/rev" => revision_info(),
            p if p == tree => respond(
                200,
                format!(
                    r#"[{{"type":"file","path":"w.bin","size":1,"lfs":{{"oid":"{}","size":5}}}}]"#,
                    "*".repeat(64)
                ),
            ),
            _ => not_found(),
        }
    }))
    .await;
    let hf = HuggingfaceSource::new(rewrite_transport(&srv.url), "");
    let m = model(SourceType::HuggingFace, "org/gated", "", "rev");
    let err = hf
        .resolve(&CancellationToken::new(), &m)
        .await
        .expect_err("resolve");
    assert!(
        err.to_string().contains("HF_TOKEN"),
        "resolve error = {err}, want one pointing at HF_TOKEN"
    );
}

// A self-signed certificate for localhost and 127.0.0.1 and its key, for the
// test's TLS server only.
const TEST_CERT: &str = "
MIIBmzCCAUGgAwIBAgIUIQc7lY8OZdrSIfulDQU11nzvHWgwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIwOTIzMDM1MloYDzIxMjYxMTE1
MjMwMzUyWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQ24Kf5K1KNjyvWWC3fEv1iy3joOoasgq21YbaPyHp2IJqNlDEaz3pE
wwVLAIDBYLc+u6wHMQW5KXeJQIZCIeAGo28wbTAdBgNVHQ4EFgQU0Rkl7S+iJ5HD
xy5VjV8JYco1U/MwHwYDVR0jBBgwFoAU0Rkl7S+iJ5HDxy5VjV8JYco1U/MwDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSAAwRQIgKi2Sa504a0uOlhMKDR4vtxwgWyZmP+z7Sca4MiNgANQCIQDV
SsznCoj/TaEQFPA1Q2DIa2EqE18u8v7+N1lkI2JIog==";
const TEST_KEY: &str = "
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgfsSju2xsypgw+OpH
xj7ELaERcipGuOMPbhIEdEctJIChRANCAAQ24Kf5K1KNjyvWWC3fEv1iy3joOoas
gq21YbaPyHp2IJqNlDEaz3pEwwVLAIDBYLc+u6wHMQW5KXeJQIZCIeAG";

fn tls_acceptor() -> tokio_rustls::TlsAcceptor {
    use base64::Engine as _;
    use tokio_rustls::rustls;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    let der = |s: &str| {
        let s: String = s.split_whitespace().collect();
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .expect("base64")
    };
    // The crate's one crypto provider (ring, as reqwest's).
    let mut cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(der(TEST_CERT))],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der(TEST_KEY))),
        )
        .expect("cert");
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    tokio_rustls::TlsAcceptor::from(Arc::new(cfg))
}

// client_builder(false) speaks only HTTP/1.1 to an origin that offers
// HTTP/2, so ranges in flight do not share one connection (#49);
// client_builder(true) negotiates HTTP/2.
#[tokio::test]
async fn test_new_client_http2() {
    let srv = serve_on(
        Arc::new(|r: Req| respond(200, format!("{:?}", r.version()))),
        Some(tls_acceptor()),
    )
    .await;
    for (http2, want) in [(false, "HTTP/1.1"), (true, "HTTP/2.0")] {
        let client = client_builder(http2)
            .danger_accept_invalid_certs(true)
            .build()
            .expect("client");
        let got = client
            .get(&srv.url)
            .send()
            .await
            .expect("get")
            .text()
            .await
            .expect("body");
        assert_eq!(
            got, want,
            "client_builder({http2}) spoke {got}, want {want}"
        );
    }
}

// Origins are trusted through the system roots, including a custom CA passed
// via SSL_CERT_FILE. Runs the probe in an isolated subprocess so process env is
// never mutated under multi-threaded `cargo test`.
#[tokio::test]
async fn system_roots_trust_ssl_cert_file() {
    use tokio_rustls::rustls;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    let leaf = include_bytes!("testdata/test-leaf.der").to_vec();
    let key = include_bytes!("testdata/test-leaf.key.der").to_vec();
    let cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(leaf)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key)),
        )
        .expect("cert");
    let tls = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
    let srv = serve_on(Arc::new(|_r: Req| respond(200, "ok")), Some(tls)).await;
    let ca = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/source/testdata/test-ca.pem"
    );
    let exe = std::env::current_exe().expect("current_exe");
    let url = srv.url.clone();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(exe)
            .arg("--exact")
            .arg("source::source_test::ssl_cert_file_subprocess_probe")
            .arg("--ignored")
            .arg("--nocapture")
            .env("SSL_CERT_FILE", ca)
            .env("MODEL_LOADER_TEST_TLS_URL", url)
            .output()
    })
    .await
    .expect("join")
    .expect("spawn subprocess");
    assert!(
        out.status.success(),
        "SSL_CERT_FILE subprocess failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
#[ignore = "invoked in an isolated subprocess by system_roots_trust_ssl_cert_file"]
async fn ssl_cert_file_subprocess_probe() {
    let url = crate::env::test_tls_url().expect("MODEL_LOADER_TEST_TLS_URL must be set");
    let client = client_builder(false).build().expect("client");
    let got = client.get(&url).send().await;
    let got = got.map(|r| r.status()).map_err(|e| format!("{e:?}"));
    assert_eq!(got, Ok(reqwest::StatusCode::OK), "the CA in SSL_CERT_FILE");
}

// Redirecting from https://huggingface.co to http://huggingface.co (scheme
// downgrade) must never attach HF_TOKEN on the plaintext request.
#[tokio::test]
async fn huggingface_does_not_send_token_on_scheme_downgrade() {
    let seen_auth = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let sa = seen_auth.clone();
    let srv = serve(Arc::new(move |r: Req| {
        sa.lock()
            .expect("lock")
            .push((r.uri().path().to_string(), header(&r, "Authorization")));
        match r.uri().path() {
            "/org/gated/resolve/rev/w.bin" => redirect("http://huggingface.co/plain/w.bin"),
            "/plain/w.bin" => respond(200, "plain"),
            _ => not_found(),
        }
    }))
    .await;

    let hf = HuggingfaceSource::new(rewrite_transport(&srv.url), "hf_secret");
    let m = model(SourceType::HuggingFace, "org/gated", "", "rev");
    let rc = hf
        .open(&CancellationToken::new(), &m, "w.bin", 0, 0)
        .await
        .expect("open");
    assert_eq!(read_all(rc).await.expect("read"), b"plain");
    assert_eq!(
        *seen_auth.lock().expect("lock"),
        vec![
            (
                "/org/gated/resolve/rev/w.bin".to_string(),
                "Bearer hf_secret".to_string()
            ),
            ("/plain/w.bin".to_string(), String::new()),
        ]
    );
}

// Following redirects must refuse HTTPS -> HTTP downgrades and strip
// Authorization across multi-hop cross-host/port redirects.
#[tokio::test]
async fn redirect_policy_blocks_https_downgrade_and_strips_auth_across_hops() {
    // 1) HTTPS -> HTTP downgrade refused by redirect policy.
    let plain_hit = Arc::new(AtomicUsize::new(0));
    let ph = plain_hit.clone();
    let plain_srv = serve(Arc::new(move |_| {
        ph.fetch_add(1, Ordering::SeqCst);
        respond(200, "should not be reached")
    }))
    .await;
    let downgrade_target = format!("{}/leak", plain_srv.url);
    let tls_srv = serve_on(
        Arc::new(move |_| redirect(&downgrade_target)),
        Some(tls_acceptor()),
    )
    .await;
    let client = client_builder(false)
        .danger_accept_invalid_certs(true)
        .build()
        .expect("client");
    let err = client
        .get(format!("{}/start", tls_srv.url))
        .header("Authorization", "Bearer hf_secret")
        .send()
        .await
        .expect_err("HTTPS -> HTTP downgrade must be refused");
    assert!(
        err.to_string().contains("downgrade") || err.is_redirect(),
        "unexpected error: {err}"
    );
    assert_eq!(
        plain_hit.load(Ordering::SeqCst),
        0,
        "downgraded HTTP server must never be contacted"
    );

    // 2) Multi-hop cross-port redirect using explicit HF_ENDPOINT strips Authorization on hops.
    let hop2_auth = Arc::new(Mutex::new(None::<String>));
    let h2a = hop2_auth.clone();
    let hop2 = serve(Arc::new(move |r: Req| {
        *h2a.lock().expect("lock") = Some(header(&r, "Authorization"));
        respond(200, "final")
    }))
    .await;

    let hop1_auth = Arc::new(Mutex::new(None::<String>));
    let h1a = hop1_auth.clone();
    let hop2_url = format!("{}/final", hop2.url);
    let hop1 = serve(Arc::new(move |r: Req| {
        *h1a.lock().expect("lock") = Some(header(&r, "Authorization"));
        redirect(&hop2_url)
    }))
    .await;

    let hub_auth = Arc::new(Mutex::new(None::<String>));
    let ha = hub_auth.clone();
    let hop1_url = format!("{}/hop1", hop1.url);
    let hub = serve(Arc::new(move |r: Req| {
        *ha.lock().expect("lock") = Some(header(&r, "Authorization"));
        match r.uri().path() {
            "/org/repo/resolve/refs%2Fpr%2F1/w.bin" => redirect(&hop1_url),
            _ => not_found(),
        }
    }))
    .await;

    let t = Arc::new(Transport::new(false).expect("transport"));
    let hf = HuggingfaceSource::with_endpoint(t, "hf_secret", &hub.url).expect("hf");
    // Also exercises escaping '/' in revision ("refs/pr/1" -> "refs%2Fpr%2F1").
    let m = model(SourceType::HuggingFace, "org/repo", "", "refs/pr/1");
    let rc = hf
        .open(&CancellationToken::new(), &m, "w.bin", 0, 0)
        .await
        .expect("open");
    assert_eq!(read_all(rc).await.expect("read"), b"final");
    assert_eq!(
        hub_auth.lock().expect("lock").as_deref(),
        Some("Bearer hf_secret")
    );
    assert_eq!(hop1_auth.lock().expect("lock").as_deref(), Some(""));
    assert_eq!(hop2_auth.lock().expect("lock").as_deref(), Some(""));
}

#[tokio::test]
async fn content_url_waiter_honors_cancel() {
    // First HEAD hangs until the test ends; a second caller waiting on the
    // per-file lock must cancel immediately when its token fires.
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = ln.local_addr().expect("addr");
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = ln.accept().await {
            held.push(s);
        }
    });
    let hf = Arc::new(HuggingfaceSource::new(
        rewrite_transport(&format!("http://{addr}")),
        "",
    ));
    let m = Arc::new(model(SourceType::HuggingFace, "org/repo", "", "rev"));
    let c1 = CancellationToken::new();
    let first = {
        let (hf, m, c1) = (hf.clone(), m.clone(), c1.clone());
        tokio::spawn(async move { hf.open(&c1, &m, "w.bin", 0, 0).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    let c2 = CancellationToken::new();
    let c2_trigger = c2.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        c2_trigger.cancel();
    });
    let res = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        hf.open(&c2, &m, "w.bin", 0, 0),
    )
    .await
    .expect("second caller should cancel instead of blocking on first HEAD");
    let err = res.err().expect("expected cancel error");
    assert_eq!(err.kind(), ErrorKind::Canceled);
    c1.cancel();
    let _ = first.await;
}

#[tokio::test]
async fn read_all_bounded_enforces_size_limit_and_timeout() {
    let srv = serve(Arc::new(|_| respond(200, "x".repeat(1024)))).await;
    let client = client_builder(false).build().expect("client");
    let resp = client.get(&srv.url).send().await.expect("get");
    let err = Transport::read_all_bounded(
        &CancellationToken::new(),
        resp,
        128,
        std::time::Duration::from_secs(5),
    )
    .await
    .expect_err("oversized body");
    assert!(err.contains("exceeds 128 bytes"), "{err}");

    // Stalled body hits timeout.
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = ln.local_addr().expect("addr");
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        if let Ok((mut s, _)) = ln.accept().await {
            let _ = s
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhalf")
                .await;
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        }
    });
    let resp = client
        .get(format!("http://{addr}/slow"))
        .send()
        .await
        .expect("headers");
    let err = Transport::read_all_bounded(
        &CancellationToken::new(),
        resp,
        1024,
        std::time::Duration::from_millis(100),
    )
    .await
    .expect_err("stalled body");
    assert_eq!(err, "context deadline exceeded");
}

// Beyond the Go tests.

#[tokio::test]
async fn range_ignored_and_status_errors() {
    let srv = serve(Arc::new(|r: Req| match r.uri().path() {
        "/whole.bin" => respond(200, "whole"),
        "/manifest.json" => respond(200, r#"{"files":[]} trailing"#),
        _ => not_found(),
    }))
    .await;
    let reg = Registry::new(true, "").expect("registry");
    let m = model(SourceType::Http, "", &format!("{}/", srv.url), "v1");
    let src = reg.for_model(&m).expect("for");
    let cancel = CancellationToken::new();
    let err = src
        .open(&cancel, &m, "whole.bin", 1, 2)
        .await
        .err()
        .expect("ranged open");
    assert!(err.is_range_ignored());
    assert_eq!(
        err.to_string(),
        format!(
            "http source: GET {}/whole.bin: origin ignored the Range header",
            srv.url
        )
    );
    // A whole-file open takes the 200.
    let rc = src
        .open(&cancel, &m, "whole.bin", 0, 0)
        .await
        .expect("open");
    assert_eq!(read_all(rc).await.expect("read"), b"whole");
    let err = src
        .open(&cancel, &m, "a dir/x#y.bin", 0, 0)
        .await
        .err()
        .expect("404");
    assert_eq!(
        err.to_string(),
        format!(
            "http source: GET {}/a%20dir/x%23y.bin: 404 Not Found",
            srv.url
        )
    );
    let err = src.resolve(&cancel, &m).await.expect_err("no files");
    assert_eq!(
        err.to_string(),
        format!("http source: {}/manifest.json lists no files", srv.url)
    );
}

#[tokio::test]
async fn cancel_and_connect_errors() {
    // A server that never answers.
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = ln.local_addr().expect("addr");
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = ln.accept().await {
            held.push(s);
        }
    });
    let reg = Registry::new(false, "").expect("registry");
    let m = model(SourceType::Http, "", &format!("http://{addr}"), "v1");
    let src = reg.for_model(&m).expect("for");
    let cancel = CancellationToken::new();
    let c = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        c.cancel();
    });
    let err = src
        .open(&cancel, &m, "a", 0, 0)
        .await
        .err()
        .expect("cancelled");
    assert_eq!(err.kind(), ErrorKind::Canceled);
    let u = format!("http://{addr}/a");
    assert_eq!(
        err.to_string(),
        format!("http source: GET {u}: Get \"{u}\": context canceled")
    );

    // Cancelling fails reads of a body already open.
    let srv = serve(Arc::new(|_| respond(200, "x".repeat(1 << 20)))).await;
    let m = model(SourceType::Http, "", &srv.url, "v1");
    let cancel = CancellationToken::new();
    let mut rc = src.open(&cancel, &m, "big", 0, 0).await.expect("open");
    cancel.cancel();
    let mut buf = [0u8; 16];
    let err = rc.read(&mut buf).await.expect_err("read after cancel");
    assert_eq!(err.to_string(), "context canceled");
}

#[test]
fn helpers() {
    assert_eq!(range_header(0, 0).unwrap(), "bytes=0-");
    assert_eq!(range_header(5, 0).unwrap(), "bytes=5-");
    assert_eq!(range_header(2, 3).unwrap(), "bytes=2-4");
    assert!(range_header(-1, 5).is_err());
    assert!(range_header(i64::MAX, 2).is_err());
    assert_eq!(
        path_escape("a b/c?d%e+f:g@h$i&j=k~l;m,n"),
        "a%20b%2Fc%3Fd%25e+f:g@h$i&j=k~l%3Bm%2Cn"
    );
    assert_eq!(path_escape("é"), "%C3%A9");
    assert_eq!(
        join_url_path("http://h/base//", "d/a b.bin"),
        "http://h/base/d/a%20b.bin"
    );
    let reg = Registry::new(false, "").expect("registry");
    let err = reg
        .for_model(&model(SourceType::Other("ftp".into()), "", "", "v"))
        .err()
        .expect("unknown type");
    assert_eq!(err.to_string(), r#"source: unknown source type "ftp""#);
}
