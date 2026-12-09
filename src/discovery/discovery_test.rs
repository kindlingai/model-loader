//! Port of `discovery_test.go`.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::k8s::HostLookuper;
use super::{BoxFuture, Discoverer, K8sDns, Multi, Peer, Static};

fn addrs(peers: &[Peer]) -> Vec<String> {
    let mut out: Vec<String> = peers.iter().map(|p| p.addr.clone()).collect();
    out.sort();
    out
}

struct FakeResolver {
    hosts: HashMap<String, Vec<String>>,
    err: Option<String>,
}

impl HostLookuper for FakeResolver {
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        let r = match &self.err {
            Some(e) => Err(io::Error::other(e.clone())),
            None => Ok(self.hosts.get(host).cloned().unwrap_or_default()),
        };
        Box::pin(async move { r })
    }
}

fn failing(err: &str, service: &str) -> K8sDns {
    let r = FakeResolver {
        hosts: HashMap::new(),
        err: Some(err.to_owned()),
    };
    K8sDns::with_resolver(Box::new(r), service, 1)
}

#[tokio::test]
async fn static_peers() {
    let s = Static::new(["10.0.0.1:7762", "10.0.0.2:7762"]);
    let peers = s.peers(&CancellationToken::new()).await.expect("Peers");
    assert_eq!(addrs(&peers), ["10.0.0.1:7762", "10.0.0.2:7762"]);
}

#[tokio::test]
async fn k8s_dns_peers() {
    let svc = "model-loader-headless.default.svc.cluster.local";
    let r = FakeResolver {
        hosts: HashMap::from([(
            svc.to_owned(),
            vec!["10.1.2.3".to_owned(), "10.1.2.4".to_owned()],
        )]),
        err: None,
    };
    let k = K8sDns::with_resolver(Box::new(r), svc, 7762);
    let peers = k.peers(&CancellationToken::new()).await.expect("Peers");
    assert_eq!(addrs(&peers), ["10.1.2.3:7762", "10.1.2.4:7762"]);
}

#[tokio::test]
async fn k8s_dns_peers_error() {
    let err = failing("no such host", "missing")
        .peers(&CancellationToken::new())
        .await
        .expect_err("expected error");
    assert_eq!(
        err.to_string(),
        "k8s discovery: lookup missing: no such host"
    );
}

/// Not in the Go tests: an IPv6 pod address is bracketed, and the system resolver answers for
/// an IP literal.
#[tokio::test]
async fn k8s_dns_ipv6_and_system_resolver() {
    let r = FakeResolver {
        hosts: HashMap::from([("s".to_owned(), vec!["fd00::1".to_owned()])]),
        err: None,
    };
    let peers = K8sDns::with_resolver(Box::new(r), "s", 7762)
        .peers(&CancellationToken::new())
        .await
        .expect("Peers");
    assert_eq!(addrs(&peers), ["[fd00::1]:7762"]);
    let peers = K8sDns::new("127.0.0.1", 7762)
        .peers(&CancellationToken::new())
        .await
        .expect("Peers");
    assert_eq!(addrs(&peers), ["127.0.0.1:7762"]);
}

#[tokio::test]
async fn multi_dedupes_and_tolerate_failures() {
    let good = Static::new(["10.0.0.1:7762", "10.0.0.2:7762"]);
    let overlap = Static::new(["10.0.0.2:7762", "10.0.0.3:7762"]);
    let m = Multi::new(vec![
        Arc::new(good),
        Arc::new(overlap),
        Arc::new(failing("dns down", "x")),
    ]);
    let peers = m.peers(&CancellationToken::new()).await.expect("Peers");
    assert_eq!(
        addrs(&peers),
        ["10.0.0.1:7762", "10.0.0.2:7762", "10.0.0.3:7762"]
    );
}

#[tokio::test]
async fn multi_returns_error_only_when_all_fail() {
    let m = Multi::new(vec![
        Arc::new(failing("down", "x")),
        Arc::new(failing("down", "y")),
    ]);
    let err = m
        .peers(&CancellationToken::new())
        .await
        .expect_err("expected error when every backend fails, got nil");
    // The first backend's error.
    assert_eq!(err.to_string(), "k8s discovery: lookup x: down");
}
