//! Discovery unit tests for static, Kubernetes DNS, and multi backends.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use super::k8s::{HostLookuper, SystemResolver};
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

/// A DNS answer for the first question in `query`: `a` A records or `aaaa` AAAA records, by
/// the question's type. Over UDP (`limit` = Some) an answer larger than the client's buffer
/// (512, or its EDNS size) is cut to the question with TC set, so the client retries over TCP.
fn dns_answer(query: &[u8], a: &[[u8; 4]], aaaa: &[[u8; 16]], limit: bool) -> Vec<u8> {
    // Skip the question name to its type and class.
    let mut i = 12;
    while query[i] != 0 {
        i += 1 + usize::from(query[i]);
    }
    let qend = i + 5;
    let qtype = u16::from_be_bytes([query[i + 1], query[i + 2]]);
    // An OPT record in the additional section carries the client's UDP size.
    let arcount = u16::from_be_bytes([query[10], query[11]]);
    let mut max = 512;
    if arcount > 0 && query.len() >= qend + 5 && query[qend] == 0 {
        let rtype = u16::from_be_bytes([query[qend + 1], query[qend + 2]]);
        if rtype == 41 {
            max = usize::from(u16::from_be_bytes([query[qend + 3], query[qend + 4]])).max(512);
        }
    }
    let rdatas: Vec<&[u8]> = match qtype {
        1 => a.iter().map(|r| &r[..]).collect(),
        28 => aaaa.iter().map(|r| &r[..]).collect(),
        _ => Vec::new(),
    };
    let header = |tc: bool, ancount: usize| {
        let mut h = query[..2].to_vec();
        h.extend_from_slice(&[0x81 | if tc { 0x02 } else { 0 }, 0x80, 0, 1]);
        h.extend_from_slice(&u16::try_from(ancount).unwrap().to_be_bytes());
        h.extend_from_slice(&[0, 0, 0, 0]);
        h.extend_from_slice(&query[12..qend]);
        h
    };
    let mut out = header(false, rdatas.len());
    for rd in &rdatas {
        // Name pointer to the question, type, class IN, TTL 30, rdata.
        out.extend_from_slice(&[0xc0, 0x0c]);
        out.extend_from_slice(&qtype.to_be_bytes());
        out.extend_from_slice(&[0, 1, 0, 0, 0, 30]);
        out.extend_from_slice(&u16::try_from(rd.len()).unwrap().to_be_bytes());
        out.extend_from_slice(rd);
    }
    if limit && out.len() > max {
        return header(true, 0);
    }
    out
}

/// Not in the Go tests: the system resolver returns every address of a large headless Service.
/// musl's getaddrinfo stops at 48; here 100 A records (too big for UDP, so fetched over TCP)
/// and 4 AAAA records must all come back.
#[tokio::test]
async fn k8s_dns_system_resolver_returns_all_records() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, UdpSocket};

    let a: Vec<[u8; 4]> = (0..100u8).map(|i| [10, 1, 0, i]).collect();
    let aaaa: Vec<[u8; 16]> = (1..=4u8)
        .map(|i| {
            let mut ip = [0u8; 16];
            ip[0] = 0xfd;
            ip[15] = i;
            ip
        })
        .collect();

    // UDP and TCP on the same port.
    let (udp, tcp) = loop {
        let udp = UdpSocket::bind("127.0.0.1:0").await.expect("bind udp");
        if let Ok(tcp) = TcpListener::bind(udp.local_addr().unwrap()).await {
            break (udp, tcp);
        }
    };
    let addr = udp.local_addr().unwrap();
    let (a2, aaaa2) = (a.clone(), aaaa.clone());
    tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        loop {
            let (n, peer) = udp.recv_from(&mut buf).await.expect("recv");
            let resp = dns_answer(&buf[..n], &a2, &aaaa2, true);
            udp.send_to(&resp, peer).await.expect("send");
        }
    });
    let (a3, aaaa3) = (a.clone(), aaaa.clone());
    let tcp_queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let tcp_seen = tcp_queries.clone();
    tokio::spawn(async move {
        loop {
            let (mut conn, _) = tcp.accept().await.expect("accept");
            let (a, aaaa, seen) = (a3.clone(), aaaa3.clone(), tcp_seen.clone());
            tokio::spawn(async move {
                loop {
                    let Ok(len) = conn.read_u16().await else {
                        return;
                    };
                    let mut q = vec![0u8; usize::from(len)];
                    if conn.read_exact(&mut q).await.is_err() {
                        return;
                    }
                    seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let resp = dns_answer(&q, &a, &aaaa, false);
                    let mut framed = u16::try_from(resp.len()).unwrap().to_be_bytes().to_vec();
                    framed.extend_from_slice(&resp);
                    if conn.write_all(&framed).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    let k = K8sDns::with_resolver(
        Box::new(SystemResolver::with_nameserver(addr)),
        "model-loader-headless.test",
        7762,
    );
    let peers = k.peers(&CancellationToken::new()).await.expect("Peers");
    let mut want: Vec<String> = a
        .iter()
        .map(|ip| format!("{}:7762", std::net::Ipv4Addr::from(*ip)))
        .chain(
            aaaa.iter()
                .map(|ip| format!("[{}]:7762", std::net::Ipv6Addr::from(*ip))),
        )
        .collect();
    want.sort();
    assert_eq!(peers.len(), 104);
    assert_eq!(addrs(&peers), want);
    assert!(
        tcp_queries.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "the A answer should have been truncated over UDP and fetched over TCP"
    );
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
