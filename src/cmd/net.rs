//! TCP address parsing/binding and duration parsing for CLI flags.

use std::io;
#[cfg(unix)]
use std::net::Ipv6Addr;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::time::Duration;

use tokio::net::{TcpListener, TcpSocket, TcpStream};

/// Formats an OS error without Rust's `(os error N)` suffix, lower-cased.
pub fn errno_text(e: &io::Error) -> String {
    let Some(code) = e.raw_os_error() else {
        return e.to_string();
    };
    let full = io::Error::from_raw_os_error(code).to_string();
    let msg = full
        .strip_suffix(&format!(" (os error {code})"))
        .unwrap_or(&full);
    let mut chars = msg.chars();
    match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// Splits `host:port`, `[ipv6]:port`, or `:port` into `(host, port)`.
pub fn split_host_port(hostport: &str) -> Result<(&str, &str), String> {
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
    Ok((host, &hostport[i + 1..]))
}

fn parse_port(port: &str) -> Result<u16, String> {
    if port.is_empty() {
        return Ok(0);
    }
    if !port.bytes().all(|c| c.is_ascii_digit()) {
        return Err(format!("address tcp/{port}: invalid port"));
    }
    port.parse::<u16>()
        .map_err(|_| format!("address {port}: invalid port"))
}

async fn resolve(hostport: &str) -> Result<(Option<Vec<IpAddr>>, u16), String> {
    let (host, port) = split_host_port(hostport)?;
    let port = parse_port(port)?;
    if host.is_empty() {
        return Ok((None, port));
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok((Some(vec![ip]), port));
    }
    match tokio::net::lookup_host((host, port)).await {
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

/// Binds a TCP listener on `:port` (dual-stack IPv6 with IPv4 fallback) or `host:port`.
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
        #[cfg(unix)]
        None => match bind(
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port),
            true,
        ) {
            Err((_, e))
                if matches!(
                    e.raw_os_error(),
                    Some(libc::EAFNOSUPPORT | libc::EPROTONOSUPPORT | libc::EADDRNOTAVAIL)
                ) =>
            {
                bind(
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port),
                    false,
                )
            }
            r => r,
        },
        // shortcut: IPv4-only wildcard on Windows; add socket2 set_only_v6(false) when IPv6 LAN peers are needed
        #[cfg(windows)]
        None => bind(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port),
            false,
        ),
    };
    bound.map_err(|(op, e)| format!("listen tcp {label}: {op}: {}", errno_text(&e)))
}

#[cfg_attr(windows, allow(unused_variables))]
fn bind(sa: SocketAddr, dual_stack: bool) -> Result<TcpListener, (&'static str, io::Error)> {
    let sock = match sa {
        SocketAddr::V4(_) => TcpSocket::new_v4(),
        SocketAddr::V6(_) => TcpSocket::new_v6(),
    }
    .map_err(|e| ("socket", e))?;
    // On Windows SO_REUSEADDR lets another process bind the same port, so it stays off.
    #[cfg(unix)]
    sock.set_reuseaddr(true).map_err(|e| ("setsockopt", e))?;
    #[cfg(unix)]
    if dual_stack {
        let off: libc::c_int = 0;
        // SAFETY: valid socket fd and c_int option buffer.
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

fn somaxconn() -> u32 {
    std::fs::read_to_string("/proc/sys/net/core/somaxconn")
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
        .map_or(4096, |n| n.min(65535))
}

/// Dials a TCP endpoint (`:port` connects to loopback, `host:port` tries each resolved IP).
pub async fn dial_tcp(addr: &str) -> Result<TcpStream, String> {
    let (ips, port) = resolve(addr).await.map_err(|e| format!("dial tcp: {e}"))?;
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

const NANOSECOND: u64 = 1;
const MICROSECOND: u64 = 1_000 * NANOSECOND;
const MILLISECOND: u64 = 1_000 * MICROSECOND;
const SECOND: u64 = 1_000 * MILLISECOND;
const MINUTE: u64 = 60 * SECOND;
const HOUR: u64 = 60 * MINUTE;

/// Parses a strictly positive duration string such as `30s`, `1m30s`, `500ms`, or `1.5s`.
pub fn parse_positive_duration(orig: &str) -> Result<Duration, String> {
    let d = parse_duration(orig)?;
    if d.is_zero() {
        return Err(format!("must be positive (got {orig:?})"));
    }
    Ok(d)
}

/// Parses a non-negative duration string (compound `ns`/`us`/`µs`/`μs`/`ms`/`s`/`m`/`h`)
/// using checked arithmetic to reject overflow.
pub fn parse_duration(orig: &str) -> Result<Duration, String> {
    let invalid = || format!("invalid duration {orig:?}");
    let s = orig.trim();
    if s.is_empty() {
        return Err(invalid());
    }
    if s.starts_with('-') {
        return Err(format!("must be positive (got {orig:?})"));
    }
    let s = s.strip_prefix('+').unwrap_or(s);
    if s == "0" {
        return Ok(Duration::ZERO);
    }
    let mut bytes = s.as_bytes();
    let mut total_ns: u64 = 0;

    while !bytes.is_empty() {
        if !(bytes[0] == b'.' || bytes[0].is_ascii_digit()) {
            return Err(invalid());
        }
        // Integer part.
        let mut int_part: u64 = 0;
        let mut i = 0;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            int_part = int_part
                .checked_mul(10)
                .and_then(|v| v.checked_add(u64::from(bytes[i] - b'0')))
                .ok_or_else(invalid)?;
            i += 1;
        }
        let has_int = i > 0;
        bytes = &bytes[i..];

        // Optional fractional part.
        let mut frac_part: u64 = 0;
        let mut frac_scale: u64 = 1;
        let mut has_frac = false;
        if bytes.first() == Some(&b'.') {
            bytes = &bytes[1..];
            let mut j = 0;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                // Keep up to 9 fractional digits (nanosecond precision); ignore trailing digits.
                if frac_scale < 1_000_000_000 {
                    frac_part = frac_part * 10 + u64::from(bytes[j] - b'0');
                    frac_scale *= 10;
                }
                j += 1;
            }
            has_frac = j > 0;
            bytes = &bytes[j..];
        }
        if !has_int && !has_frac {
            return Err(invalid());
        }

        // Unit suffix.
        let mut u_len = 0;
        while u_len < bytes.len() && !(bytes[u_len] == b'.' || bytes[u_len].is_ascii_digit()) {
            u_len += 1;
        }
        if u_len == 0 {
            return Err(format!("missing unit in duration {orig:?}"));
        }
        let unit_str = std::str::from_utf8(&bytes[..u_len]).map_err(|_| invalid())?;
        bytes = &bytes[u_len..];
        let unit = match unit_str {
            "ns" => NANOSECOND,
            "us" | "\u{b5}s" | "\u{3bc}s" => MICROSECOND,
            "ms" => MILLISECOND,
            "s" => SECOND,
            "m" => MINUTE,
            "h" => HOUR,
            _ => return Err(format!("unknown unit {unit_str:?} in duration {orig:?}")),
        };

        let mut component = int_part.checked_mul(unit).ok_or_else(invalid)?;
        if frac_part > 0 {
            let frac_ns = (u128::from(frac_part) * u128::from(unit)) / u128::from(frac_scale);
            let frac_ns = u64::try_from(frac_ns).map_err(|_| invalid())?;
            component = component.checked_add(frac_ns).ok_or_else(invalid)?;
        }
        total_ns = total_ns.checked_add(component).ok_or_else(invalid)?;
    }

    Ok(Duration::from_nanos(total_ns))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_host_port_cases() {
        for (in_, want) in [
            ("a:1", Ok(("a", "1"))),
            (":7762", Ok(("", "7762"))),
            ("[::1]:80", Ok(("::1", "80"))),
            ("[fe80::1%eth0]:80", Ok(("fe80::1%eth0", "80"))),
            ("h:", Ok(("h", ""))),
            ("a", Err("address a: missing port in address")),
            ("", Err("address : missing port in address")),
            ("::1", Err("address ::1: too many colons in address")),
            ("[::1]", Err("address [::1]: missing port in address")),
            ("[::1", Err("address [::1: missing ']' in address")),
            ("a[:80", Err("address a[:80: unexpected '[' in address")),
            ("a]:80", Err("address a]:80: unexpected ']' in address")),
        ] {
            assert_eq!(
                split_host_port(in_),
                want.map_err(str::to_string),
                "{in_:?}"
            );
        }
    }

    #[test]
    fn parse_duration_cases_and_overflow() {
        assert_eq!(parse_duration("0"), Ok(Duration::ZERO));
        assert_eq!(parse_duration("30s"), Ok(Duration::from_secs(30)));
        assert_eq!(
            parse_duration("1h2m3.5s"),
            Ok(Duration::from_millis(3_723_500))
        );
        assert_eq!(parse_duration(".5m"), Ok(Duration::from_secs(30)));
        assert_eq!(parse_duration("3µs"), Ok(Duration::from_micros(3)));
        assert_eq!(parse_duration("3μs"), Ok(Duration::from_micros(3)));

        assert!(parse_positive_duration("0s").is_err());
        assert!(parse_positive_duration("-1s").is_err());
        assert!(parse_duration("5").is_err());
        assert!(parse_duration("5x").is_err());
        assert!(parse_duration("").is_err());
        // Overflow cases that previously wrapped or panicked.
        assert!(parse_duration("9223372036854775808ns9223372036854775808ns").is_err());
        assert!(parse_duration("18446744073709551615ns1ns").is_err());
    }

    #[tokio::test]
    async fn listen_and_dial() {
        let ln = listen_tcp("127.0.0.1:0").await.expect("listen");
        let addr = ln.local_addr().expect("addr").to_string();
        assert!(listen_tcp(&addr).await.is_err());
        dial_tcp(&addr).await.expect("dial");
        drop(ln);
        assert!(dial_tcp(&addr).await.is_err());

        let wild = listen_tcp(":0").await.expect("listen wildcard");
        let port = wild.local_addr().expect("addr").port();
        dial_tcp(&format!("127.0.0.1:{port}"))
            .await
            .expect("dual stack v4");
        dial_tcp(&format!(":{port}"))
            .await
            .expect("empty host dials localhost");

        assert!(listen_tcp("127.0.0.1:99999").await.is_err());
        assert!(dial_tcp("x").await.is_err());
    }
}
