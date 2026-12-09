//! The parts of Go's `net/url`, `net/netip` and `strconv.Quote` that `NewMentat` and the
//! mentat peer table rely on, so the Rust port accepts, rejects and prints the same URLs and
//! addresses as the Go one (Go 1.26, `urlstrictcolons=1`).

use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Go `strconv.Quote` (`%q`) of a byte string.
pub(super) fn quote(s: impl AsRef<[u8]>) -> String {
    let mut out = String::from("\"");
    for chunk in s.as_ref().utf8_chunks() {
        for c in chunk.valid().chars() {
            match c {
                '\x07' => out.push_str("\\a"),
                '\x08' => out.push_str("\\b"),
                '\x0c' => out.push_str("\\f"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\x0b' => out.push_str("\\v"),
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                c if (c as u32) < 0x20 || c == '\x7f' => {
                    let _ = write!(out, "\\x{:02x}", c as u32);
                }
                c if c.is_control() => {
                    let _ = write!(out, "\\u{:04x}", c as u32);
                }
                c => out.push(c),
            }
        }
        for b in chunk.invalid() {
            let _ = write!(out, "\\x{b:02x}");
        }
    }
    out.push('"');
    out
}

/// An IP address as Go's `netip.ParseAddr` reads one: IPv4 dotted decimal, or IPv6 with an
/// optional non-empty `%zone`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct GoAddr {
    ip: IpAddr,
    zone: String,
}

impl GoAddr {
    /// Go `netip.ParseAddr`.
    pub(super) fn parse(s: &str) -> Option<GoAddr> {
        if s.contains(':') {
            let (ip, zone) = match s.split_once('%') {
                Some((_, "")) => return None,
                Some((ip, zone)) => (ip, zone),
                None => (s, ""),
            };
            let ip: Ipv6Addr = ip.parse().ok()?;
            Some(GoAddr {
                ip: IpAddr::V6(ip),
                zone: zone.to_owned(),
            })
        } else {
            let ip: Ipv4Addr = s.parse().ok()?;
            Some(GoAddr {
                ip: IpAddr::V4(ip),
                zone: String::new(),
            })
        }
    }

    /// Go `Addr.Is4`.
    pub(super) fn is4(&self) -> bool {
        self.ip.is_ipv4()
    }

    /// Go `Addr.Unmap`: an IPv4-mapped IPv6 address as IPv4, dropping any zone.
    pub(super) fn unmap(self) -> GoAddr {
        match self.ip {
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => GoAddr {
                    ip: IpAddr::V4(v4),
                    zone: String::new(),
                },
                None => self,
            },
            IpAddr::V4(_) => self,
        }
    }

    /// A loopback address, as Go's proxy rule (`net.ParseIP`, so no zone) sees one.
    pub(super) fn is_loopback(&self) -> bool {
        self.zone.is_empty() && self.ip.is_loopback()
    }

    /// Go `Addr.IsUnspecified`: a zoned address never is.
    pub(super) fn is_unspecified(&self) -> bool {
        self.zone.is_empty() && self.ip.is_unspecified()
    }
}

impl std::fmt::Display for GoAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.zone.is_empty() {
            write!(f, "{}", self.ip)
        } else {
            write!(f, "{}%{}", self.ip, self.zone)
        }
    }
}

/// Which part of a URL is being escaped or unescaped (Go `encoding`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Path,
    UserPassword,
    Host,
    Zone,
    Fragment,
}

/// Go `shouldEscape`.
fn should_escape(c: u8, mode: Mode) -> bool {
    if c.is_ascii_alphanumeric() {
        return false;
    }
    if matches!(mode, Mode::Host | Mode::Zone)
        && matches!(
            c,
            b'!' | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'['
                | b']'
                | b'<'
                | b'>'
                | b'"'
        )
    {
        return false;
    }
    match c {
        b'-' | b'_' | b'.' | b'~' => return false,
        b'$' | b'&' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?' | b'@' => match mode {
            Mode::Path => return c == b'?',
            Mode::UserPassword => return matches!(c, b'@' | b'/' | b'?' | b':'),
            Mode::Fragment => return false,
            Mode::Host | Mode::Zone => {}
        },
        _ => {}
    }
    if mode == Mode::Fragment && matches!(c, b'!' | b'(' | b')' | b'*') {
        return false;
    }
    true
}

fn unhex(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        _ => c - b'A' + 10,
    }
}

/// Go `unescape` (no query modes).
fn unescape(s: &[u8], mode: Mode) -> Result<Vec<u8>, String> {
    let escape_error = |e: &[u8]| format!("invalid URL escape {}", quote(e));
    let mut i = 0;
    while i < s.len() {
        match s[i] {
            b'%' => {
                if i + 2 >= s.len()
                    || !s[i + 1].is_ascii_hexdigit()
                    || !s[i + 2].is_ascii_hexdigit()
                {
                    return Err(escape_error(&s[i..s.len().min(i + 3)]));
                }
                let esc = &s[i..i + 3];
                if mode == Mode::Host && unhex(s[i + 1]) < 8 && esc != b"%25" {
                    return Err(escape_error(esc));
                }
                if mode == Mode::Zone {
                    let v = unhex(s[i + 1]) << 4 | unhex(s[i + 2]);
                    if esc != b"%25" && v != b' ' && should_escape(v, Mode::Host) {
                        return Err(escape_error(esc));
                    }
                }
                i += 3;
            }
            c => {
                if matches!(mode, Mode::Host | Mode::Zone) && c < 0x80 && should_escape(c, mode) {
                    return Err(format!("invalid character {} in host name", quote([c])));
                }
                i += 1;
            }
        }
    }
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        if s[i] == b'%' {
            out.push(unhex(s[i + 1]) << 4 | unhex(s[i + 2]));
            i += 3;
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    Ok(out)
}

/// Go `escape` (no query modes).
fn escape(s: &[u8], mode: Mode) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s {
        if should_escape(c, mode) {
            let _ = write!(out, "%{c:02X}");
        } else {
            out.push(char::from(c));
        }
    }
    out
}

/// A URL as Go's `url.Parse` splits it, reduced to what NewMentat looks at.
#[derive(Debug, Default)]
pub(super) struct Url {
    /// Lower-cased.
    pub(super) scheme: String,
    pub(super) opaque: String,
    pub(super) has_user: bool,
    /// Unescaped `host[:port]`, IPv6 in brackets.
    pub(super) host: Vec<u8>,
    /// Unescaped.
    pub(super) path: Vec<u8>,
    pub(super) raw_query: String,
    pub(super) force_query: bool,
    /// Unescaped.
    pub(super) fragment: Vec<u8>,
}

impl Url {
    /// Go `url.Parse`; the error is the `*url.Error` text.
    pub(super) fn parse(raw: &str) -> Result<Url, String> {
        let (u, frag) = raw.split_once('#').unwrap_or((raw, ""));
        let mut url = parse_no_fragment(u).map_err(|e| format!("parse {}: {e}", quote(u)))?;
        if !frag.is_empty() {
            url.fragment = unescape(frag.as_bytes(), Mode::Fragment)
                .map_err(|e| format!("parse {}: {e}", quote(raw)))?;
        }
        Ok(url)
    }

    /// Go `URL.Hostname`.
    pub(super) fn hostname(&self) -> &[u8] {
        split_host_port(&self.host).0
    }

    /// Go `URL.Port`.
    pub(super) fn port(&self) -> &[u8] {
        split_host_port(&self.host).1
    }

    /// Go `URL.String` for an absolute URL with a host, no user, query or fragment, and `path`
    /// (unescaped) in place of its own.
    pub(super) fn string_with_path(&self, path: &[u8]) -> String {
        format!(
            "{}://{}{}",
            self.scheme,
            escape(&self.host, Mode::Host),
            escape(path, Mode::Path)
        )
    }
}

/// Go `splitHostPort` (the `net/url` one).
fn split_host_port(host_port: &[u8]) -> (&[u8], &[u8]) {
    let mut host = host_port;
    let mut port: &[u8] = b"";
    if let Some(colon) = host.iter().rposition(|&b| b == b':')
        && valid_optional_port(&host[colon..])
    {
        port = &host[colon + 1..];
        host = &host[..colon];
    }
    if host.len() >= 2 && host[0] == b'[' && host[host.len() - 1] == b']' {
        host = &host[1..host.len() - 1];
    }
    (host, port)
}

/// Go `validOptionalPort`: empty, or a colon and digits.
fn valid_optional_port(port: &[u8]) -> bool {
    match port.split_first() {
        None => true,
        Some((b':', digits)) => digits.iter().all(u8::is_ascii_digit),
        Some(_) => false,
    }
}

/// Go `getScheme`.
fn get_scheme(raw: &str) -> Result<(&str, &str), String> {
    for (i, c) in raw.bytes().enumerate() {
        match c {
            b'a'..=b'z' | b'A'..=b'Z' => {}
            b'0'..=b'9' | b'+' | b'-' | b'.' => {
                if i == 0 {
                    return Ok(("", raw));
                }
            }
            b':' => {
                if i == 0 {
                    return Err("missing protocol scheme".to_owned());
                }
                return Ok((&raw[..i], &raw[i + 1..]));
            }
            _ => return Ok(("", raw)),
        }
    }
    Ok(("", raw))
}

/// Go `parse(rawURL, false)`.
fn parse_no_fragment(raw: &str) -> Result<Url, String> {
    if raw.bytes().any(|b| b < b' ' || b == 0x7f) {
        return Err("net/url: invalid control character in URL".to_owned());
    }
    let mut url = Url::default();
    if raw == "*" {
        url.path = b"*".to_vec();
        return Ok(url);
    }
    let (scheme, rest) = get_scheme(raw)?;
    url.scheme = scheme.to_ascii_lowercase();
    let mut rest = rest;
    if rest.ends_with('?') && rest.matches('?').count() == 1 {
        url.force_query = true;
        rest = &rest[..rest.len() - 1];
    } else if let Some((r, q)) = rest.split_once('?') {
        rest = r;
        url.raw_query = q.to_owned();
    }
    if !rest.starts_with('/') {
        if !url.scheme.is_empty() {
            url.opaque = rest.to_owned();
            return Ok(url);
        }
        if rest.split('/').next().is_some_and(|seg| seg.contains(':')) {
            return Err("first path segment in URL cannot contain colon".to_owned());
        }
    }
    if (!url.scheme.is_empty() || !rest.starts_with("///")) && rest.starts_with("//") {
        let after = &rest[2..];
        let (authority, r) = match after.find('/') {
            Some(i) => (&after[..i], &after[i..]),
            None => (after, ""),
        };
        let (has_user, host) = parse_authority(&url.scheme, authority)?;
        url.has_user = has_user;
        url.host = host;
        rest = r;
    }
    url.path = unescape(rest.as_bytes(), Mode::Path)?;
    Ok(url)
}

/// Go `parseAuthority`: whether there is userinfo, and the host.
fn parse_authority(scheme: &str, authority: &str) -> Result<(bool, Vec<u8>), String> {
    let Some(i) = authority.rfind('@') else {
        return Ok((false, parse_host(scheme, authority)?));
    };
    let host = parse_host(scheme, &authority[i + 1..])?;
    let userinfo = &authority[..i];
    let valid = userinfo.chars().all(|r| {
        r.is_ascii_alphanumeric()
            || matches!(
                r,
                '-' | '.'
                    | '_'
                    | ':'
                    | '~'
                    | '!'
                    | '$'
                    | '&'
                    | '\''
                    | '('
                    | ')'
                    | '*'
                    | '+'
                    | ','
                    | ';'
                    | '='
                    | '%'
                    | '@'
            )
    });
    if !valid {
        return Err("net/url: invalid userinfo".to_owned());
    }
    for part in userinfo.splitn(2, ':') {
        unescape(part.as_bytes(), Mode::UserPassword)?;
    }
    Ok((true, host))
}

/// Go `parseHost`.
fn parse_host(scheme: &str, host: &str) -> Result<Vec<u8>, String> {
    match host.rfind('[') {
        Some(i) if i > 0 => return Err("invalid IP-literal".to_owned()),
        Some(_) => {
            let Some(close) = host.rfind(']') else {
                return Err("missing ']' in host".to_owned());
            };
            let colon_port = &host[close + 1..];
            if !valid_optional_port(colon_port.as_bytes()) {
                return Err(format!("invalid port {} after host", quote(colon_port)));
            }
            let colon_port = unescape(colon_port.as_bytes(), Mode::Host)?;
            let hostname = host.get(1..close).unwrap_or("");
            let mut unescaped = match hostname.find("%25") {
                Some(z) => {
                    let mut h = unescape(&hostname.as_bytes()[..z], Mode::Host)?;
                    h.extend(unescape(&hostname.as_bytes()[z..], Mode::Zone)?);
                    h
                }
                None => unescape(hostname.as_bytes(), Mode::Host)?,
            };
            let addr = std::str::from_utf8(&unescaped).ok().and_then(GoAddr::parse);
            match addr {
                None => {
                    return Err(format!(
                        "invalid host: ParseAddr({}): unable to parse IP",
                        quote(&unescaped)
                    ));
                }
                Some(a) if a.is4() => return Err("invalid IP-literal".to_owned()),
                Some(_) => {}
            }
            let mut out = b"[".to_vec();
            out.append(&mut unescaped);
            out.push(b']');
            out.extend(colon_port);
            return Ok(out);
        }
        None => {}
    }
    if let Some(first) = host.find(':') {
        let last = host.rfind(':').unwrap_or(first);
        // Go 1.26 enforces one colon for http and https (urlstrictcolons=1).
        let i = if last != first && scheme != "http" && scheme != "https" {
            last
        } else {
            first
        };
        let colon_port = &host[i..];
        if !valid_optional_port(colon_port.as_bytes()) {
            return Err(format!("invalid port {} after host", quote(colon_port)));
        }
    }
    unescape(host.as_bytes(), Mode::Host)
}
