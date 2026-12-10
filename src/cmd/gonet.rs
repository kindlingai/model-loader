//! The parts of Go's `net` package the command needs: `SplitHostPort`,
//! and TCP listen/dial address handling with Go's error text
//! (`listen tcp :7762: bind: address already in use`).

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::fd::AsRawFd;

use tokio::net::{TcpListener, TcpSocket, TcpStream};

use super::gofmt::errno_text;

/// Go's `net.SplitHostPort`; the error is Go's `AddrError` text.
pub fn split_host_port(hostport: &str) -> Result<(String, String), String> {
    let addr_err = |why: &str| Err(format!("address {hostport}: {why}"));
    let b = hostport.as_bytes();
    let Some(i) = hostport.rfind(':') else {
        return addr_err("missing port in address");
    };
    let (host, j, k);
    if b[0] == b'[' {
        let Some(end) = hostport.find(']') else {
            return addr_err("missing ']' in address");
        };
        if end + 1 == b.len() {
            return addr_err("missing port in address");
        } else if end + 1 != i {
            if b[end + 1] == b':' {
                return addr_err("too many colons in address");
            }
            return addr_err("missing port in address");
        }
        host = &hostport[1..end];
        (j, k) = (1, end + 1);
    } else {
        host = &hostport[..i];
        if host.contains(':') {
            return addr_err("too many colons in address");
        }
        (j, k) = (0, 0);
    }
    if hostport[j..].contains('[') {
        return addr_err("unexpected '[' in address");
    }
    if hostport[k..].contains(']') {
        return addr_err("unexpected ']' in address");
    }
    Ok((host.to_string(), hostport[i + 1..].to_string()))
}

/// Go's port parsing for a dial or listen address: decimal, or empty for
/// 0. Service names (/etc/services) are not looked up.
fn parse_port(port: &str) -> Result<u16, String> {
    if port.is_empty() {
        return Ok(0);
    }
    let (neg, digits) = match port.as_bytes()[0] {
        b'+' => (false, &port[1..]),
        b'-' => (true, &port[1..]),
        _ => (false, port),
    };
    if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return Err(format!("address tcp/{port}: unknown port"));
    }
    match digits.parse::<u32>() {
        Ok(0) => Ok(0),
        Ok(n) if !neg && n <= 0xffff => Ok(n as u16),
        _ => Err(format!("address {port}: invalid port")),
    }
}

/// The addresses `hostport` names, as Go resolves a TCP address: an empty
/// host is `None` (every address), an IP literal is itself, a name is
/// looked up.
async fn resolve(hostport: &str) -> Result<(Option<Vec<IpAddr>>, u16), String> {
    let (host, port) = split_host_port(hostport)?;
    let port = parse_port(&port)?;
    if host.is_empty() {
        return Ok((None, port));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok((Some(vec![ip]), port));
    }
    match tokio::net::lookup_host((host.as_str(), port)).await {
        Ok(addrs) => {
            let ips: Vec<IpAddr> = addrs.map(|a| a.ip()).collect();
            if ips.is_empty() {
                return Err(format!("lookup {host}: no such host"));
            }
            Ok((Some(ips), port))
        }
        Err(_) => Err(format!("lookup {host}: no such host")),
    }
}

/// Go's `net.Listen("tcp", addr)`. An empty host listens on every
/// address, IPv4 and IPv6, as Go does; a name listens on its first IPv4
/// address, or its first address. The error is Go's text.
pub async fn listen_tcp(addr: &str) -> Result<TcpListener, String> {
    let (ips, port) = resolve(addr)
        .await
        .map_err(|e| format!("listen tcp: {e}"))?;
    let (ip, label) = match ips {
        None => (None, format!(":{port}")),
        Some(ips) => {
            let ip = ips.iter().find(|ip| ip.is_ipv4()).unwrap_or(&ips[0]);
            (Some(*ip), SocketAddr::new(*ip, port).to_string())
        }
    };
    let bound = match ip {
        Some(ip) => bind(SocketAddr::new(ip, port), false),
        None => match bind(
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port),
            true,
        ) {
            Err((_, e)) if e.raw_os_error() == Some(libc::EAFNOSUPPORT) => bind(
                SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port),
                false,
            ),
            r => r,
        },
    };
    bound.map_err(|(op, e)| format!("listen tcp {label}: {op}: {}", errno_text(&e)))
}

/// Binds and listens as Go does: SO_REUSEADDR, dual-stack for the IPv6
/// wildcard, the kernel's somaxconn backlog. The error names the syscall.
fn bind(sa: SocketAddr, dual_stack: bool) -> Result<TcpListener, (&'static str, io::Error)> {
    let sock = match sa {
        SocketAddr::V4(_) => TcpSocket::new_v4(),
        SocketAddr::V6(_) => TcpSocket::new_v6(),
    }
    .map_err(|e| ("socket", e))?;
    sock.set_reuseaddr(true).map_err(|e| ("setsockopt", e))?;
    if dual_stack {
        let off: libc::c_int = 0;
        // SAFETY: a valid socket fd and a c_int option value of the right size.
        let rc = unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
                libc::IPPROTO_IPV6,
                libc::IPV6_V6ONLY,
                (&off as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(("setsockopt", io::Error::last_os_error()));
        }
    }
    sock.bind(sa).map_err(|e| ("bind", e))?;
    sock.listen(somaxconn()).map_err(|e| ("listen", e))
}

/// The listen backlog Go uses: net.core.somaxconn, at most 65535.
fn somaxconn() -> u32 {
    std::fs::read_to_string("/proc/sys/net/core/somaxconn")
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
        .map_or(4096, |n| n.min(65535))
}

/// Go's `net.Dial("tcp", addr)`, trying each address in turn; the error is
/// Go's text for the first failure (`dial tcp 127.0.0.1:1: connect:
/// connection refused`).
pub async fn dial_tcp(addr: &str) -> Result<TcpStream, String> {
    let (ips, port) = resolve(addr).await.map_err(|e| format!("dial tcp: {e}"))?;
    // An empty host dials the local system.
    let ips = ips.unwrap_or_else(|| vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let mut first = None;
    for ip in ips {
        let sa = SocketAddr::new(ip, port);
        match TcpStream::connect(sa).await {
            Ok(c) => return Ok(c),
            Err(e) => {
                first.get_or_insert_with(|| format!("dial tcp {sa}: connect: {}", errno_text(&e)));
            }
        }
    }
    Err(first.unwrap_or_else(|| "dial tcp: no suitable address found".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_host_port_like_go() {
        for (in_, want) in [
            ("a:1", Ok(("a", "1"))),
            (":7762", Ok(("", "7762"))),
            ("[::1]:80", Ok(("::1", "80"))),
            ("[fe80::1%eth0]:80", Ok(("fe80::1%eth0", "80"))),
            ("h:", Ok(("h", ""))),
            ("a", Err("address a: missing port in address")),
            ("", Err("address : missing port in address")),
            ("s.lan", Err("address s.lan: missing port in address")),
            ("::1", Err("address ::1: too many colons in address")),
            ("[::1]", Err("address [::1]: missing port in address")),
            ("[::1", Err("address [::1: missing ']' in address")),
            (
                "[::1]x:80",
                Err("address [::1]x:80: missing port in address"),
            ),
            (
                "[a]:[b]:80",
                Err("address [a]:[b]:80: too many colons in address"),
            ),
            ("a[:80", Err("address a[:80: unexpected '[' in address")),
            ("a]:80", Err("address a]:80: unexpected ']' in address")),
        ] {
            let got = split_host_port(in_);
            let want = want
                .map(|(h, p)| (h.to_string(), p.to_string()))
                .map_err(|e| e.to_string());
            assert_eq!(got, want, "{in_:?}");
        }
    }

    #[tokio::test]
    async fn listen_and_dial_like_go() {
        let ln = listen_tcp("127.0.0.1:0").await.expect("listen");
        let addr = ln.local_addr().expect("addr").to_string();
        let err = listen_tcp(&addr).await.expect_err("second bind");
        assert_eq!(
            err,
            format!("listen tcp {addr}: bind: address already in use")
        );
        dial_tcp(&addr).await.expect("dial");
        drop(ln);
        let err = dial_tcp(&addr).await.expect_err("dial closed");
        assert_eq!(err, format!("dial tcp {addr}: connect: connection refused"));

        let wild = listen_tcp(":0").await.expect("listen wildcard");
        let port = wild.local_addr().expect("addr").port();
        dial_tcp(&format!("127.0.0.1:{port}"))
            .await
            .expect("dual stack v4");
        dial_tcp(&format!(":{port}"))
            .await
            .expect("empty host dials localhost");

        assert_eq!(
            listen_tcp("127.0.0.1:99999").await.expect_err("bad port"),
            "listen tcp: address 99999: invalid port"
        );
        assert_eq!(
            dial_tcp("x").await.expect_err("no port"),
            "dial tcp: address x: missing port in address"
        );
    }
}
