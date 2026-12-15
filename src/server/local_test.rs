//! Tests of the local request API beyond what the oracle records: the
//! body size limit, `?wait=` ending when the client goes away, and the
//! token.

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::testutil::{get, send, start};
use super::*;
use crate::request::{self, Request as NamedRequest};

struct Reqs {
    waits: mpsc::UnboundedSender<&'static str>,
}

impl Requests for Reqs {
    fn put_request(&self, r: NamedRequest) -> Result<RequestStatus, request::Error> {
        Ok(RequestStatus::new(r))
    }
    fn request_status(&self, _name: &str) -> Option<RequestStatus> {
        None
    }
    fn wait_request<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        _name: &'a str,
    ) -> BoxFuture<'a, Option<RequestStatus>> {
        // Reports "ended" when the wait is cancelled or dropped: a
        // dropped future is how a Rust wait is cancelled.
        struct Ended(mpsc::UnboundedSender<&'static str>);
        impl Drop for Ended {
            fn drop(&mut self) {
                let _ = self.0.send("ended");
            }
        }
        async move {
            let _ended = Ended(self.waits.clone());
            let _ = self.waits.send("waiting");
            cancel.cancelled().await;
            Some(RequestStatus::default())
        }
        .boxed()
    }
    fn delete_request(&self, _name: &str) -> Result<bool, request::Error> {
        Ok(false)
    }
    fn list_requests(&self) -> Vec<RequestStatus> {
        Vec::new()
    }
    fn catalog_models(&self) -> Vec<CatalogModel> {
        Vec::new()
    }
}

fn local() -> (Arc<dyn Handler>, mpsc::UnboundedReceiver<&'static str>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (new_local(Arc::new(Reqs { waits: tx })), rx)
}

/// A body over 16 MiB: one JSON value that ends inside the limit is read
/// and what follows is "more than one JSON value"; one cut by the limit is
/// "request body too large".
#[tokio::test]
async fn put_body_limit() {
    let (h, _rx) = local();
    let (addr, _stop) = start(h).await;
    const MAX: usize = 16 << 20;

    let mut body = br#"{"model":"m"}"#.to_vec();
    body.resize(MAX + 10, b' ');
    let r = send(addr, "PUT", "/requests/x", &[], &body).await;
    assert_eq!(
        (r.status, r.text().as_str()),
        (400, "bad request body: more than one JSON value\n")
    );

    let mut body = br#"{"model":""#.to_vec();
    body.resize(MAX + 10, b'a');
    let r = send(addr, "PUT", "/requests/x", &[], &body).await;
    assert_eq!(
        (r.status, r.text().as_str()),
        (400, "bad request body: http: request body too large\n")
    );

    let mut body = br#"{"model":"m"}"#.to_vec();
    body.resize(MAX, b' ');
    let r = send(addr, "PUT", "/requests/x", &[], &body).await;
    assert_eq!(r.status, 200, "{}", r.text());
    let st: RequestStatus = serde_json::from_slice(&r.body).unwrap();
    assert_eq!((st.name.as_str(), st.model.as_str()), ("x", "m"));
}

/// A long poll ends when its client goes away, as Go's request context
/// does.
#[tokio::test]
async fn wait_ends_when_client_goes() {
    let (h, mut rx) = local();
    let (addr, _stop) = start(h).await;
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(b"GET /requests/x?wait=30m HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    assert_eq!(rx.recv().await, Some("waiting"));
    drop(c);
    let ended = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
    assert_eq!(ended.ok().flatten(), Some("ended"));
}

/// `?wait=` is bounded by the duration asked for.
#[tokio::test]
async fn wait_times_out() {
    let (h, _rx) = local();
    let (addr, _stop) = start(h).await;
    let r = get(addr, "/requests/x?wait=20ms").await;
    assert_eq!(r.status, 504);
}

/// The token guards every path; an empty token guards nothing.
#[tokio::test]
async fn token() {
    let (h, _rx) = local();
    let (addr, _stop) = start(with_token(h.clone(), "s3cret")).await;
    let r = get(addr, "/nope").await;
    assert_eq!(r.status, 401);
    assert_eq!(r.header("Www-Authenticate"), "Bearer");
    let r = send(
        addr,
        "GET",
        "/nope",
        &[("Authorization", "Bearer s3cret")],
        b"",
    )
    .await;
    assert_eq!(r.status, 404);
    let (addr, _stop) = start(with_token(h, "")).await;
    assert_eq!(get(addr, "/requests").await.status, 200);
}

/// Overflowing multi-component `?wait=` durations return 400 rather than
/// wrapping or panicking.
#[tokio::test]
async fn wait_duration_overflow_is_400() {
    let (h, _rx) = local();
    let (addr, _stop) = start(h).await;
    let r = get(
        addr,
        "/requests/x?wait=9223372036854775808ns9223372036854775808ns",
    )
    .await;
    assert_eq!(r.status, 400);
}

#[tokio::test]
async fn put_request_ttl_query_param() {
    let (h, _rx) = local();
    let (addr, _stop) = start(h).await;
    let body = br#"{"model":"m"}"#;
    let r = send(addr, "PUT", "/requests/x?ttl=5m", &[], body).await;
    assert_eq!(r.status, 200);
    let st: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(st["ttl_seconds"], 300);

    for bad in [
        "/requests/x?ttl=0s",
        "/requests/x?ttl=-5s",
        "/requests/x?ttl=nope",
    ] {
        let r = send(addr, "PUT", bad, &[], body).await;
        assert_eq!(r.status, 400, "bad ttl {bad}");
    }
}
