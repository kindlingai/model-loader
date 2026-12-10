//! Mentat peer discovery and node record publication.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use reqwest::{Method, Response, Url};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::{BoxFuture, Discoverer, Error, Link, Peer, join_host_port};
use crate::catalog::gofmt::quote;

/// Default local `mentatd` HTTP endpoint.
pub const DEFAULT_MENTAT_URL: &str = "http://127.0.0.1:6380";

/// Maximum `/status` response body size accepted from `mentatd` (16 MiB).
const MENTAT_STATUS_LIMIT: usize = 16 << 20;

/// Cache TTL for a single `/status` snapshot shared across overlapping callers.
const MENTAT_TTL: Duration = Duration::from_secs(1);

/// Overall timeout for one `/status` fetch (including candidate probing) or record write.
const MENTAT_TIMEOUT: Duration = Duration::from_secs(5);

/// Timeout for one TCP probe attempt against a peer candidate address.
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// Cache TTL for a peer's probed reachable address.
const PROBE_TTL: Duration = Duration::from_secs(30);

/// Maximum number of candidate addresses probed per peer in one fetch.
const MAX_PROBE_CANDIDATES: usize = 8;

/// Record key published under `PUT /records/<name>` in `mentatd`.
pub const MENTAT_RECORD_NAME: &str = "model-loader";

/// Opens a TCP connection to `"host:port"` within `timeout` and closes it immediately.
type DialFn = Arc<dyn Fn(String, Duration) -> BoxFuture<'static, io::Result<()>> + Send + Sync>;

/// Discovers peers from `mentatd`'s `GET /status` table and publishes this
/// node's holdings record via `PUT /records/model-loader`.
///
/// Cloning is cheap and shares the fetch cache and probe table so one handle
/// can both discover peers and publish records.
#[derive(Clone)]
pub struct Mentat {
    inner: Arc<Inner>,
}

struct Inner {
    status_url: String,
    record_url: String,
    port: u16,
    prefer: Vec<String>,
    client: reqwest::Client,
    state: Mutex<State>,
    dial: DialFn,
}

#[derive(Default)]
struct State {
    at: Option<Instant>,
    peers: Vec<Peer>,
    err: Option<Error>,
    pending: Option<watch::Receiver<()>>,
    probes: HashMap<String, Probed>,
}

struct Probed {
    hosts: String,
    host: String,
    at: Instant,
}

fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Mentat {
    /// Creates a Mentat discoverer and publisher talking to `base_url`
    /// (such as [`DEFAULT_MENTAT_URL`]) with fallback peer port `port` and
    /// preferred address tags `prefer_tags`.
    pub fn new(base_url: &str, port: i64, prefer_tags: Vec<String>) -> Result<Mentat, Error> {
        let u = Url::parse(base_url).map_err(|e| Error::new(format!("mentat discovery: {e}")))?;
        let host = u.host_str().unwrap_or("");
        if (u.scheme() != "http" && u.scheme() != "https")
            || host.is_empty()
            || u.cannot_be_a_base()
            || !u.username().is_empty()
            || u.password().is_some()
            || u.query().is_some()
            || u.fragment().is_some()
            || has_empty_authority(base_url)
            || has_empty_userinfo(base_url)
        {
            return Err(Error::new(format!(
                "mentat discovery: {} is not an http(s)://host[:port] URL",
                quote(base_url)
            )));
        }
        if u.port() == Some(0) {
            return Err(Error::new(format!(
                "mentat discovery: {} has no valid port",
                quote(base_url)
            )));
        }
        let base_path = u.path().trim_end_matches('/');
        let mut status = u.clone();
        status.set_path(&format!("{base_path}/status"));
        let mut record = u.clone();
        record.set_path(&format!("{base_path}/records/{MENTAT_RECORD_NAME}"));

        let port = match u16::try_from(port) {
            Ok(p) if p > 0 => p,
            _ => {
                return Err(Error::new(format!(
                    "mentat discovery: {port} is not a port"
                )));
            }
        };
        let mut client = reqwest::Client::builder();
        if no_proxy(host) {
            client = client.no_proxy();
        }
        let client = client
            .build()
            .map_err(|e| Error::new(format!("mentat discovery: {e}")))?;
        Ok(Mentat {
            inner: Arc::new(Inner {
                status_url: status.to_string(),
                record_url: record.to_string(),
                port,
                prefer: prefer_tags,
                client,
                state: Mutex::new(State::default()),
                dial: Arc::new(tcp_dial),
            }),
        })
    }

    /// Returns alive peers in node ID order, sharing one in-flight fetch across
    /// overlapping callers and caching the result for [`MENTAT_TTL`].
    async fn shared_peers(&self, cancel: &CancellationToken) -> Result<Vec<Peer>, Error> {
        loop {
            let mut wait = {
                let mut st = lock(&self.inner.state);
                if st.at.is_some_and(|at| at.elapsed() < MENTAT_TTL) {
                    return match &st.err {
                        Some(e) => Err(e.clone()),
                        None => Ok(st.peers.clone()),
                    };
                }
                match &st.pending {
                    Some(rx) => rx.clone(),
                    None => {
                        let (tx, rx) = watch::channel(());
                        st.pending = Some(rx.clone());
                        let inner = Arc::clone(&self.inner);
                        tokio::spawn(async move {
                            let mut done = FetchDone {
                                inner: Arc::clone(&inner),
                                result: None,
                                _tx: tx,
                            };
                            done.result = Some(inner.fetch().await);
                        });
                        rx
                    }
                }
            };
            tokio::select! {
                _ = wait.changed() => {}
                () = cancel.cancelled() => {
                    return Err(Error::canceled("mentat discovery: context canceled".to_owned()));
                }
            }
        }
    }

    /// Publishes `rec` to `mentatd` (sorting holdings and halving on HTTP 413),
    /// or deletes the record when `rec` is `None`.
    pub async fn publish(
        &self,
        cancel: &CancellationToken,
        rec: Option<&MentatRecord>,
    ) -> Result<(), Error> {
        let Some(rec) = rec else {
            return self.inner.send(cancel, Method::DELETE, None).await.1;
        };
        let mut r = rec.clone();
        r.holdings
            .sort_by(|a, b| (&a.model, &a.revision).cmp(&(&b.model, &b.revision)));
        loop {
            let body =
                serde_json::to_vec(&r).map_err(|e| Error::new(format!("mentat record: {e}")))?;
            let (code, res) = self.inner.send(cancel, Method::PUT, Some(body)).await;
            if code != 413 || r.holdings.is_empty() {
                return res;
            }
            r.holdings.truncate(r.holdings.len() / 2);
            r.truncated = true;
        }
    }
}

/// Detects an empty authority in `http:///path` (which WHATWG URL parsing normalizes as host `path`).
fn has_empty_authority(raw: &str) -> bool {
    raw.split_once("://")
        .is_some_and(|(_, rest)| rest.starts_with('/'))
}

/// Detects an empty userinfo `@` before the host in an `http(s)://@host` URL.
fn has_empty_userinfo(raw: &str) -> bool {
    let Some((_, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    authority.contains('@')
}

impl Discoverer for Mentat {
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>> {
        Box::pin(self.shared_peers(cancel))
    }
}

/// Stores a fetch result and clears `State::pending` on drop, even on panic.
struct FetchDone {
    inner: Arc<Inner>,
    result: Option<Result<Vec<Peer>, Error>>,
    _tx: watch::Sender<()>,
}

impl Drop for FetchDone {
    fn drop(&mut self) {
        let mut st = lock(&self.inner.state);
        if let Some(r) = self.result.take() {
            match r {
                Ok(peers) => (st.peers, st.err) = (peers, None),
                Err(e) => (st.peers, st.err) = (Vec::new(), Some(e)),
            }
            st.at = Some(Instant::now());
        }
        st.pending = None;
    }
}

/// Converts an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) to its IPv4 form.
fn unmap_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => {
            let s = v6.segments();
            if s[0] == 0 && s[1] == 0 && s[2] == 0 && s[3] == 0 && s[4] == 0 && s[5] == 0xffff {
                let v4 =
                    Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
                IpAddr::V4(v4)
            } else {
                IpAddr::V6(v6)
            }
        }
        v4 => v4,
    }
}

/// Bypass HTTP proxies for `localhost` (case-insensitive) and loopback IPs.
fn no_proxy(host: &str) -> bool {
    let h = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    h.eq_ignore_ascii_case("localhost")
        || h.parse::<IpAddr>()
            .is_ok_and(|ip| unmap_ip(ip).is_loopback())
}

fn tcp_dial(addr: String, timeout: Duration) -> BoxFuture<'static, io::Result<()>> {
    Box::pin(async move {
        match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addr)).await {
            Ok(r) => r.map(drop),
            Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "i/o timeout")),
        }
    })
}

fn url_error_op(method: &Method) -> String {
    let m = method.as_str();
    let mut out = m.get(..1).unwrap_or("").to_owned();
    out.push_str(&m.get(1..).unwrap_or("").to_ascii_lowercase());
    out
}

fn cause(e: &reqwest::Error) -> String {
    let mut parts = Vec::new();
    let mut src = std::error::Error::source(e);
    while let Some(s) = src {
        parts.push(s.to_string());
        src = s.source();
    }
    if parts.is_empty() {
        e.to_string()
    } else {
        parts.join(": ")
    }
}

fn status_text(resp: &Response) -> String {
    let code = resp.status();
    let reason = match resp.extensions().get::<hyper::ext::ReasonPhrase>() {
        Some(r) => String::from_utf8_lossy(r.as_bytes()).into_owned(),
        None => code.canonical_reason().unwrap_or("").to_owned(),
    };
    if reason.is_empty() {
        code.as_str().to_owned()
    } else {
        format!("{} {reason}", code.as_str())
    }
}

/// Reads up to `cap` bytes of `resp` before `deadline` or `cancel`.
async fn read_capped(
    resp: &mut Response,
    cap: usize,
    deadline: tokio::time::Instant,
    cancel: Option<&CancellationToken>,
) -> (Vec<u8>, Option<String>) {
    let mut buf = Vec::new();
    while buf.len() < cap {
        let cancelled = async {
            match cancel {
                Some(c) => c.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let chunk = tokio::select! {
            r = tokio::time::timeout_at(deadline, resp.chunk()) => r,
            () = cancelled => return (buf, Some("context canceled".to_owned())),
        };
        match chunk {
            Err(_) => return (buf, Some("context deadline exceeded".to_owned())),
            Ok(Err(e)) => return (buf, Some(cause(&e))),
            Ok(Ok(None)) => break,
            Ok(Ok(Some(c))) => {
                let take = c.len().min(cap - buf.len());
                buf.extend_from_slice(&c[..take]);
            }
        }
    }
    (buf, None)
}

impl Inner {
    /// Reads `mentatd`'s `/status` and probes peer candidates within `MENTAT_TIMEOUT`.
    async fn fetch(&self) -> Result<Vec<Peer>, Error> {
        let url = &self.status_url;
        let deadline = tokio::time::Instant::now() + MENTAT_TIMEOUT;
        let mut resp = match tokio::time::timeout_at(deadline, self.client.get(url).send()).await {
            Err(_) => {
                return Err(Error::new(format!(
                    "mentat discovery: Get {}: context deadline exceeded",
                    quote(url)
                )));
            }
            Ok(Err(e)) => {
                return Err(Error::new(format!(
                    "mentat discovery: Get {}: {}",
                    quote(url),
                    cause(&e)
                )));
            }
            Ok(Ok(r)) => r,
        };
        if resp.status() != reqwest::StatusCode::OK {
            return Err(Error::new(format!(
                "mentat discovery: {url}: {}",
                status_text(&resp)
            )));
        }
        let (body, err) = read_capped(&mut resp, MENTAT_STATUS_LIMIT + 1, deadline, None).await;
        if let Some(e) = err {
            return Err(Error::new(format!("mentat discovery: read {url}: {e}")));
        }
        if body.len() > MENTAT_STATUS_LIMIT {
            return Err(Error::new(format!(
                "mentat discovery: {url}: answer over {MENTAT_STATUS_LIMIT} bytes"
            )));
        }
        let st: Option<MentatStatus> = serde_json::from_slice(&body)
            .map_err(|e| Error::new(format!("mentat discovery: parse {url}: {e}")))?;
        let st = st.unwrap_or_default();
        let (Some(table), false) = (st.peers, st.node_id.is_empty()) else {
            return Err(Error::new(format!(
                "mentat discovery: {url} is not a mentatd status (no node_id or peers)"
            )));
        };

        struct Row {
            id: String,
            pref: Vec<String>,
            known_tags: bool,
            hosts: Vec<String>,
            port: u16,
        }
        let mut rows = Vec::new();
        for (id, p) in table {
            let p = p.unwrap_or_default();
            if !p.alive || id == st.node_id {
                continue;
            }
            let (pref, known_tags) = p.preferred(&self.prefer);
            let hosts = p.candidates_with_preferred(&pref);
            if !hosts.is_empty() {
                let port = p.port_or(self.port);
                rows.push(Row {
                    id,
                    pref,
                    known_tags,
                    hosts,
                    port,
                });
            }
        }

        // Prune dead or expired probe cache entries before/after probing.
        {
            let alive_ids: HashSet<&str> = rows.iter().map(|r| r.id.as_str()).collect();
            lock(&self.state)
                .probes
                .retain(|id, p| alive_ids.contains(id.as_str()) && p.at.elapsed() < PROBE_TTL);
        }

        let chosen = futures_util::future::join_all(rows.iter().map(|r| async move {
            let host = match tokio::time::timeout_at(deadline, self.choose(&r.id, &r.hosts, r.port))
                .await
            {
                Ok(h) => h,
                Err(_) => r.hosts[0].clone(),
            };
            let link = if r.pref.iter().any(|p| p == &host) {
                Link::Preferred
            } else if r.known_tags {
                Link::Other
            } else {
                Link::Unknown
            };
            Peer {
                addr: join_host_port(&host, r.port),
                link,
            }
        }))
        .await;
        let mut seen = HashSet::new();
        Ok(chosen
            .into_iter()
            .filter(|p| seen.insert(p.addr.clone()))
            .collect())
    }

    /// Picks the first reachable candidate host for peer `id` (probing at most
    /// [`MAX_PROBE_CANDIDATES`] addresses) and caches the choice for [`PROBE_TTL`].
    async fn choose(&self, id: &str, hosts: &[String], port: u16) -> String {
        if hosts.len() == 1 {
            return hosts[0].clone();
        }
        let probe_hosts = &hosts[..hosts.len().min(MAX_PROBE_CANDIDATES)];
        let key = format!("{}/{port}", probe_hosts.join(","));
        {
            let st = lock(&self.state);
            if let Some(c) = st.probes.get(id)
                && c.hosts == key
                && c.at.elapsed() < PROBE_TTL
            {
                return c.host.clone();
            }
        }
        let mut host = probe_hosts[0].clone();
        for h in probe_hosts {
            if (self.dial)(join_host_port(h, port), PROBE_TIMEOUT)
                .await
                .is_ok()
            {
                host = h.clone();
                break;
            }
        }
        lock(&self.state).probes.insert(
            id.to_owned(),
            Probed {
                hosts: key,
                host: host.clone(),
                at: Instant::now(),
            },
        );
        host
    }

    async fn send(
        &self,
        cancel: &CancellationToken,
        method: Method,
        body: Option<Vec<u8>>,
    ) -> (u16, Result<(), Error>) {
        let url = &self.record_url;
        let op = url_error_op(&method);
        let mut req = self.client.request(method.clone(), url);
        if let Some(b) = body {
            req = req.body(b);
        }
        let deadline = tokio::time::Instant::now() + MENTAT_TIMEOUT;
        let sent = tokio::select! {
            r = tokio::time::timeout_at(deadline, req.send()) => r,
            () = cancel.cancelled() => {
                return (0, Err(Error::canceled(format!("mentat record: {op} {}: context canceled", quote(url)))));
            }
        };
        let mut resp = match sent {
            Err(_) => {
                let e = format!(
                    "mentat record: {op} {}: context deadline exceeded",
                    quote(url)
                );
                return (0, Err(Error::new(e)));
            }
            Ok(Err(e)) => {
                return (
                    0,
                    Err(Error::new(format!(
                        "mentat record: {op} {}: {}",
                        quote(url),
                        cause(&e)
                    ))),
                );
            }
            Ok(Ok(r)) => r,
        };
        let code = resp.status().as_u16();
        if code != 204 {
            let status = status_text(&resp);
            let (why, err) = read_capped(&mut resp, 512, deadline, Some(cancel)).await;
            if cancel.is_cancelled() || err.as_deref() == Some("context canceled") {
                return (
                    0,
                    Err(Error::canceled(format!(
                        "mentat record: {op} {}: context canceled",
                        quote(url)
                    ))),
                );
            }
            let why = String::from_utf8_lossy(&why);
            let e = format!("mentat record: {method} {url}: {status}: {}", why.trim());
            return (code, Err(Error::new(e)));
        }
        (code, Ok(()))
    }
}

fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

fn null_strings<'de, D>(d: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let v: Option<Vec<Option<String>>> = Option::deserialize(d)?;
    Ok(v.unwrap_or_default()
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect())
}

#[derive(Deserialize, Default)]
struct MentatStatus {
    #[serde(default, deserialize_with = "null_default")]
    node_id: String,
    #[serde(default)]
    peers: Option<BTreeMap<String, Option<MentatPeer>>>,
}

#[derive(Deserialize, Default, Debug, Clone)]
struct MentatPeer {
    #[serde(default, deserialize_with = "null_default")]
    node_ip: String,
    #[serde(default, deserialize_with = "null_default")]
    link_ip: String,
    #[serde(default, deserialize_with = "null_strings")]
    addrs: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    alive: bool,
    #[serde(default, deserialize_with = "null_default")]
    records: HashMap<String, Value>,
    #[serde(default)]
    addr_tags: Option<Value>,
    #[serde(default)]
    probes: Option<Value>,
}

#[derive(Deserialize)]
struct RecordPort {
    #[serde(default, deserialize_with = "null_default")]
    port: i64,
}

#[derive(Deserialize)]
struct ProbeResult {
    #[serde(default, deserialize_with = "null_default")]
    ok: bool,
    #[serde(default)]
    direct: Option<bool>,
}

impl MentatPeer {
    fn port_or(&self, def: u16) -> u16 {
        self.records
            .get(MENTAT_RECORD_NAME)
            .and_then(|v| RecordPort::deserialize(v).ok())
            .and_then(|r| u16::try_from(r.port).ok())
            .filter(|&p| p > 0)
            .unwrap_or(def)
    }

    #[cfg(test)]
    fn candidates(&self, prefer: &[String]) -> Vec<String> {
        let (pref, _) = self.preferred(prefer);
        self.candidates_with_preferred(&pref)
    }

    fn candidates_with_preferred(&self, pref: &[String]) -> Vec<String> {
        let hosts = pref
            .iter()
            .chain([&self.link_ip, &self.node_ip])
            .chain(&self.addrs);
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for h in hosts {
            if let Some(h) = norm_host(h)
                && seen.insert(h.clone())
            {
                out.push(h);
            }
        }
        out
    }

    fn preferred(&self, prefer: &[String]) -> (Vec<String>, bool) {
        type Tags = HashMap<String, Option<Vec<Option<String>>>>;
        type Probes = HashMap<String, Option<HashMap<String, Option<ProbeResult>>>>;
        if prefer.is_empty() {
            return (Vec::new(), false);
        }
        let (Some(tags), Some(probes)) = (&self.addr_tags, &self.probes) else {
            return (Vec::new(), false);
        };
        let (Ok(tags), Ok(probes)) = (Tags::deserialize(tags), Probes::deserialize(probes)) else {
            return (Vec::new(), false);
        };
        let mut tagged = HashSet::new();
        for (addr, ts) in tags {
            let has_tag = ts.as_deref().is_some_and(|list| {
                list.iter()
                    .any(|t| t.as_deref().is_some_and(|t| prefer.iter().any(|p| p == t)))
            });
            if has_tag && let Some(h) = norm_host(&addr) {
                tagged.insert(h);
            }
        }
        let mut reached = HashSet::new();
        for row in probes.into_values().flatten() {
            for (addr, r) in row {
                let direct = r.is_some_and(|r| r.ok && r.direct == Some(true));
                if direct && let Some(h) = norm_host(&addr) {
                    reached.insert(h);
                }
            }
        }
        let out = self
            .addrs
            .iter()
            .filter_map(|a| norm_host(a))
            .filter(|h| tagged.contains(h) && reached.contains(h))
            .collect();
        (out, true)
    }
}

/// Normalizes an IP address (stripping IPv6 brackets and unmapping IPv4-mapped
/// IPv6, rejecting unspecified addresses) or validates a DNS hostname.
fn norm_host(h: &str) -> Option<String> {
    let h = h.trim();
    let h = h
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(h);
    if let Ok(ip) = h.parse::<IpAddr>() {
        let ip = unmap_ip(ip);
        return (!ip.is_unspecified()).then(|| ip.to_string());
    }
    valid_hostname(h).then(|| h.to_owned())
}

fn valid_hostname(h: &str) -> bool {
    if h.is_empty() || h.len() > 253 {
        return false;
    }
    h.strip_suffix('.').unwrap_or(h).split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label.chars().all(|c| c == '-' || c.is_ascii_alphanumeric())
    })
}

/// Record published through `mentatd` describing this node's port, roles, and
/// served holdings.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct MentatRecord {
    /// Port on which model-loader serves its LAN HTTP API.
    #[serde(default, deserialize_with = "null_default")]
    pub port: i64,
    /// Node roles (`None` serializes as JSON `null`).
    #[serde(default)]
    pub roles: Option<Vec<String>>,
    /// Revisions held whole (`"ready"`) or partially (`"partial"`).
    #[serde(default, deserialize_with = "null_default")]
    pub holdings: Vec<MentatHolding>,
    /// Set when holdings were truncated to fit `mentatd`'s record size limit.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_false"
    )]
    pub truncated: bool,
}

fn is_false(b: &bool) -> bool {
    !b
}

/// One held model revision advertised in a [`MentatRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct MentatHolding {
    /// Model name.
    #[serde(default, deserialize_with = "null_default")]
    pub model: String,
    /// Revision name.
    #[serde(default, deserialize_with = "null_default")]
    pub revision: String,
    /// `"ready"` or `"partial"`.
    #[serde(default, deserialize_with = "null_default")]
    pub state: String,
}

#[cfg(test)]
#[path = "mentat_test.rs"]
mod tests;
