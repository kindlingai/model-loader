//! Port of `mentat.go`: peers from the local mentatd's peer table, and this box's record there.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use reqwest::{Method, Response};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::gourl::{GoAddr, Url, quote};
use super::{BoxFuture, Discoverer, Error, Link, Peer, join_host_port};

/// Where mentatd serves its HTTP side port on every kindling-spark-os box (mentat daemon
/// --http-port, default 6380).
pub const DEFAULT_MENTAT_URL: &str = "http://127.0.0.1:6380";

/// Bounds the /status answer read. A peer row is a few KiB (its addresses and probe table), so
/// this is room for hundreds of boxes; a larger answer is refused rather than read into memory.
const MENTAT_STATUS_LIMIT: usize = 16 << 20;

/// How long one /status answer serves every caller. The daemon asks for peers once per model
/// and per pull, so dozens of calls can come at once; mentatd answers each on its own thread
/// under its one state lock, so they share one fetch and its answer for this long.
const MENTAT_TTL: Duration = Duration::from_secs(1);

/// Bounds one /status call. mentatd is on this box and answers from memory, so a slow answer
/// means it is wedged, and the caller is better off with an error than waiting.
const MENTAT_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounds one connection attempt to a candidate address.
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// How long the address found for a box serves before it is tried again.
const PROBE_TTL: Duration = Duration::from_secs(30);

/// The name model-loader publishes its record under in mentatd, PUT /records/model-loader.
pub const MENTAT_RECORD_NAME: &str = "model-loader";

/// Opens a TCP connection to "host:port" within the timeout, and closes it (Go `net.DialTimeout`).
type DialFn = Arc<dyn Fn(String, Duration) -> BoxFuture<'static, io::Result<()>> + Send + Sync>;

/// Discovers peers from the local mentatd's peer table, on kindling-spark-os, where mentatd
/// already finds the other boxes on the LAN.
///
/// It reads mentatd's GET /status: callers that overlap share one fetch, and its answer serves
/// for a second after it arrives. So a box mentatd finds dead drops out once a fetch begun
/// after that has ended: within a second plus a fetch's time, at most 5 s.
///
/// Each box's model-loader publishes its port in a record through its own mentatd (see
/// [`Mentat::publish`]), and a box with no record, such as one whose mentatd predates records,
/// is taken to listen on the default port. A box with several addresses is reached at the first
/// that takes a connection on it. Addresses with a preferred tag go first (see [`Mentat::new`]).
///
/// Cloning is cheap and shares the cache, so one Mentat can both discover and publish.
#[derive(Clone)]
pub struct Mentat {
    inner: Arc<Inner>,
}

struct Inner {
    status_url: String,
    record_url: String,
    port: u16,
    /// Address tags to try first (see `MentatPeer::candidates`).
    prefer: Vec<String>,
    client: reqwest::Client,
    state: Mutex<State>,
    dial: DialFn,
}

#[derive(Default)]
struct State {
    /// When `peers` and `err` were fetched.
    at: Option<Instant>,
    /// The last answer,
    peers: Vec<Peer>,
    /// or why it failed.
    err: Option<Error>,
    /// Closes (its sender drops) when the fetch under way ends; None if none.
    pending: Option<watch::Receiver<()>>,
    /// By mentat node ID; see `Inner::choose`.
    probes: HashMap<String, Probed>,
}

/// The address chosen for a box, and from which candidates.
struct Probed {
    /// The candidates, joined, and the port.
    hosts: String,
    host: String,
    at: Instant,
}

fn lock(m: &Mutex<State>) -> MutexGuard<'_, State> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Mentat {
    /// A discoverer that asks the mentatd at `base_url` (such as [`DEFAULT_MENTAT_URL`]) for its
    /// peers, and reaches model-loader on each at `port`. A box's addresses that mentatd tags
    /// with one of `prefer_tags` (such as "connectx") and that this box's mentatd has probed
    /// direct are tried before its others.
    pub fn new(base_url: &str, port: i64, prefer_tags: Vec<String>) -> Result<Mentat, Error> {
        let u = Url::parse(base_url).map_err(|e| Error::new(format!("mentat discovery: {e}")))?;
        if (u.scheme != "http" && u.scheme != "https")
            || u.hostname().is_empty()
            || !u.opaque.is_empty()
            || u.has_user
            || !u.raw_query.is_empty()
            || u.force_query
            || !u.fragment.is_empty()
        {
            return Err(Error::new(format!(
                "mentat discovery: {} is not an http(s)://host[:port] URL",
                quote(base_url)
            )));
        }
        let p = u.port();
        if !p.is_empty() {
            let n = std::str::from_utf8(p)
                .ok()
                .and_then(|p| p.parse::<i64>().ok());
            if !n.is_some_and(|n| n > 0 && n <= 65535) {
                return Err(Error::new(format!(
                    "mentat discovery: {} has no valid port",
                    quote(base_url)
                )));
            }
        }
        let base = u.path.strip_suffix(b"/").unwrap_or(&u.path);
        let status_url = u.string_with_path(&[base, b"/status"].concat());
        let record_url =
            u.string_with_path(&[base, b"/records/", MENTAT_RECORD_NAME.as_bytes()].concat());
        let port = match u16::try_from(port) {
            Ok(p) if p > 0 => p,
            _ => {
                return Err(Error::new(format!(
                    "mentat discovery: {port} is not a port"
                )));
            }
        };
        let mut client = reqwest::Client::builder();
        if no_proxy(u.hostname()) {
            client = client.no_proxy();
        }
        let client = client
            .build()
            .map_err(|e| Error::new(format!("mentat discovery: {e}")))?;
        Ok(Mentat {
            inner: Arc::new(Inner {
                status_url,
                record_url,
                port,
                prefer: prefer_tags,
                client,
                state: Mutex::new(State::default()),
                dial: Arc::new(tcp_dial),
            }),
        })
    }

    /// Every box mentatd holds alive, in node ID order. A box mentatd holds dead is left out: it
    /// would only time out. This box is not in mentatd's peer table.
    ///
    /// A call that finds a fetch under way waits for it rather than start another; `cancel`
    /// ends only its own wait, not the fetch, which other callers may be waiting on too.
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
                // Never sent on: it returns when the fetch ends and drops the sender.
                _ = wait.changed() => {}
                () = cancel.cancelled() => {
                    return Err(Error::canceled("mentat discovery: context canceled".to_owned()));
                }
            }
        }
    }

    /// Stores `rec` as this box's record in mentatd, or deletes it when `rec` is None.
    ///
    /// Holdings are sorted, so an unchanged record is the same JSON, which mentatd takes at no
    /// cost however often it is sent. A record mentatd has no room for (413) is sent again with
    /// half its holdings, marked `truncated`, until it fits or has none, so this need not know
    /// mentatd's limit.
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

impl Discoverer for Mentat {
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>> {
        Box::pin(self.shared_peers(cancel))
    }
}

/// Stores a fetch's answer and ends `State::pending` when the fetch task ends, even by a panic.
struct FetchDone {
    inner: Arc<Inner>,
    result: Option<Result<Vec<Peer>, Error>>,
    /// Dropped after `drop` has stored the answer, which wakes the waiters.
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

/// Go's proxy rule: never for "localhost" or a loopback IP.
fn no_proxy(host: &[u8]) -> bool {
    let Ok(host) = std::str::from_utf8(host) else {
        return false;
    };
    host == "localhost" || GoAddr::parse(host).is_some_and(|a| a.unmap().is_loopback())
}

/// Go `net.DialTimeout("tcp", addr, timeout)`, closing the connection at once.
fn tcp_dial(addr: String, timeout: Duration) -> BoxFuture<'static, io::Result<()>> {
    Box::pin(async move {
        match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addr)).await {
            Ok(r) => r.map(drop),
            Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "i/o timeout")),
        }
    })
}

/// Go's `url.Error` op for a method: "Get", "Put", "Delete".
fn url_error_op(method: &Method) -> String {
    let m = method.as_str();
    let mut out = m.get(..1).unwrap_or("").to_owned();
    out.push_str(&m.get(1..).unwrap_or("").to_ascii_lowercase());
    out
}

/// The causes of a client error, innermost last.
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

/// Go `Response.Status`: the code and the reason phrase the server sent.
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

/// Reads up to `cap` bytes of the body by `deadline`, or until `cancel` fires. On an error it
/// returns what it read, and the error's text.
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
    /// Reads mentatd's /status once, bounded by MENTAT_TIMEOUT.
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
        // A JSON null is a status with neither field, as in Go.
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
            p: MentatPeer,
            hosts: Vec<String>,
            port: u16,
        }
        let mut rows = Vec::new();
        // BTreeMap: node ID order, as Go's sort.Strings.
        for (id, p) in table {
            let p = p.unwrap_or_default();
            let hosts = p.candidates(&self.prefer);
            if p.alive && id != st.node_id && !hosts.is_empty() {
                let port = p.port_or(self.port);
                rows.push(Row { id, p, hosts, port });
            }
        }
        let chosen = futures_util::future::join_all(rows.iter().map(|r| async move {
            let host = self.choose(&r.id, &r.hosts, r.port).await;
            Peer {
                addr: join_host_port(&host, r.port),
                link: r.p.link(&self.prefer, &host),
            }
        }))
        .await;
        let mut seen = HashSet::new();
        Ok(chosen
            .into_iter()
            .filter(|p| seen.insert(p.addr.clone()))
            .collect())
    }

    /// The host to reach box `id` at. With one candidate that is it. With more, each is tried
    /// in order, a TCP connection to model-loader's port there, and the first that connects is
    /// taken; if none does (model-loader is not up there yet, say) the first is. The answer is
    /// kept for PROBE_TTL, or until mentatd lists other candidates or another port.
    async fn choose(&self, id: &str, hosts: &[String], port: u16) -> String {
        if hosts.len() == 1 {
            return hosts[0].clone();
        }
        let key = format!("{}/{port}", hosts.join(","));
        {
            let st = lock(&self.state);
            if let Some(c) = st.probes.get(id)
                && c.hosts == key
                && c.at.elapsed() < PROBE_TTL
            {
                return c.host.clone();
            }
        }
        let mut host = hosts[0].clone();
        for h in hosts {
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

    /// Makes one request to the record's URL, and returns its status code (0 for none) and,
    /// for any but 204, an error.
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
            let (why, _) = read_capped(&mut resp, 512, deadline, Some(cancel)).await;
            let why = String::from_utf8_lossy(&why);
            let e = format!("mentat record: {method} {url}: {status}: {}", why.trim());
            return (code, Err(Error::new(e)));
        }
        (code, Ok(()))
    }
}

/// Go's decoding of JSON null into a field: it leaves the zero value.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// A JSON list of strings whose nulls Go decodes as "".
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

/// The part of mentatd's /status this reads.
#[derive(Deserialize, Default)]
struct MentatStatus {
    #[serde(default, deserialize_with = "null_default")]
    node_id: String,
    /// None when missing or null.
    #[serde(default)]
    peers: Option<BTreeMap<String, Option<MentatPeer>>>,
}

/// One row of mentatd's peer table (status.rs, peer_row).
#[derive(Deserialize, Default, Debug, Clone)]
struct MentatPeer {
    /// What the box calls itself; on a box with several networks it may be one this box cannot
    /// route to.
    #[serde(default, deserialize_with = "null_default")]
    node_ip: String,
    /// The address mentatd's working link to the box uses, so this box can reach it.
    #[serde(default, deserialize_with = "null_default")]
    link_ip: String,
    /// Every address the box listens on.
    #[serde(default, deserialize_with = "null_strings")]
    addrs: Vec<String>,
    #[serde(default, deserialize_with = "null_default")]
    alive: bool,
    /// What the box's processes publish through its mentatd, by name. Each is parsed on its
    /// own, so one that is malformed costs only that box its port.
    #[serde(default, deserialize_with = "null_default")]
    records: HashMap<String, Value>,
    /// The tags the box gives each of its addresses, such as "connectx" and "rdma" or "lan".
    /// Older mentatd sends none. Parsed on its own (see `preferred`).
    #[serde(default)]
    addr_tags: Option<Value>,
    /// This box's mentatd's probes to the box: by this box's address, then the box's address,
    /// each with ok and direct. Older mentatd sends none. Like `addr_tags` it is parsed on its
    /// own, so one that is malformed costs only that box its preferred addresses.
    #[serde(default)]
    probes: Option<Value>,
}

/// The part of a model-loader record a peer reads.
#[derive(Deserialize)]
struct RecordPort {
    #[serde(default, deserialize_with = "null_default")]
    port: i64,
}

/// One probe result.
#[derive(Deserialize)]
struct ProbeResult {
    #[serde(default, deserialize_with = "null_default")]
    ok: bool,
    #[serde(default)]
    direct: Option<bool>,
}

impl MentatPeer {
    /// The port the box's model-loader record gives, or `def` when it has no valid one.
    fn port_or(&self, def: u16) -> u16 {
        self.records
            .get(MENTAT_RECORD_NAME)
            .and_then(|v| RecordPort::deserialize(v).ok())
            .and_then(|r| u16::try_from(r.port).ok())
            .filter(|&p| p > 0)
            .unwrap_or(def)
    }

    /// The hosts the box may be reached at, best first. First come the addresses `preferred`
    /// returns, then link_ip, node_ip and addrs. A working connection from this box uses
    /// link_ip: an IP, or the host name of a seed mentatd dialled. Each host is normalized
    /// (see `norm_host`), listed once, and left out when it is not a usable host.
    fn candidates(&self, prefer: &[String]) -> Vec<String> {
        let (pref, _) = self.preferred(prefer);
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

    /// The box's addresses, in addrs order, that carry one of the tags in `prefer` and that a
    /// probe from this box reached directly. Mentat sets direct only when the ARP neighbour on
    /// the probing interface is that address's own MAC. An ok probe another box forwarded
    /// (direct false), or one with no direct bit, such as a probe from the LAN address, does
    /// not count. A tag alone is not enough: a box's ConnectX address may be on a cable to
    /// another box only. The list is empty when `prefer` is empty or the row lacks tags or
    /// probes, as from an older mentatd; the bool says whether it had prefer, tags and probes
    /// to judge by, so an address not returned is known not to be preferred.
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
            let has_tag = ts
                .unwrap_or_default()
                .iter()
                .any(|t| prefer.contains(&t.clone().unwrap_or_default()));
            if let Some(h) = norm_host(&addr)
                && has_tag
            {
                tagged.insert(h);
            }
        }
        let mut reached = HashSet::new();
        for row in probes.into_values().flatten() {
            for (addr, r) in row {
                let direct = r.is_some_and(|r| r.ok && r.direct == Some(true));
                if let Some(h) = norm_host(&addr)
                    && direct
                {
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

    /// The Link class of `host`, one of the candidates.
    fn link(&self, prefer: &[String], host: &str) -> Link {
        let (pref, known) = self.preferred(prefer);
        if pref.iter().any(|p| p == host) {
            Link::Preferred
        } else if known {
            Link::Other
        } else {
            Link::Unknown
        }
    }
}

/// Strips the brackets from an IPv6 address and unmaps an IPv4-mapped address. None when `h`
/// is not a usable host: an IP other than the unspecified address, or a DNS host name.
fn norm_host(h: &str) -> Option<String> {
    let h = h.trim();
    let h = h.strip_prefix('[').unwrap_or(h);
    let h = h.strip_suffix(']').unwrap_or(h);
    if let Some(a) = GoAddr::parse(h) {
        let a = a.unmap();
        return (!a.is_unspecified()).then(|| a.to_string());
    }
    valid_hostname(h).then(|| h.to_owned())
}

/// Whether `h` can be a DNS host name.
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

/// What model-loader publishes about its box through mentatd, for every other box's
/// model-loader, and gr8, to read from their own mentatd.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct MentatRecord {
    /// The port model-loader serves its HTTP API on.
    #[serde(default, deserialize_with = "null_default")]
    pub port: i64,
    /// The box's roles; None is JSON null, as a Go nil slice.
    #[serde(default)]
    pub roles: Option<Vec<String>>,
    /// The revisions the box holds, whole ("ready") or the part it selects ("partial").
    /// /segments says which segments. Always a JSON list when published.
    #[serde(default, deserialize_with = "null_default")]
    pub holdings: Vec<MentatHolding>,
    /// mentatd had no room for every holding, and some are left out.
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

/// One revision a box holds.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct MentatHolding {
    /// The model name.
    #[serde(default, deserialize_with = "null_default")]
    pub model: String,
    /// The revision.
    #[serde(default, deserialize_with = "null_default")]
    pub revision: String,
    /// "ready" or "partial".
    #[serde(default, deserialize_with = "null_default")]
    pub state: String,
}

#[cfg(test)]
#[path = "mentat_test.rs"]
mod tests;
