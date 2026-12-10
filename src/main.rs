//! The model-loader binary. Port of `cmd/model-loader`: it runs one node
//! of the model-loader mesh, which reconciles a catalog of models against
//! local disk, pulling from LAN peers first and WAN only when
//! root-eligible, and serves what it has to other nodes over HTTP. See
//! docs/design.md and docs/protocol.md.

mod cmd;

use std::io::{self, Write as _};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

// The daemon is ported separately; swap for `use model_loader::daemon;`.
use cmd::flag::FlagSet;
use cmd::gofmt::{errno_text, format_duration, join, quote};
use cmd::gonet::{listen_tcp, split_host_port};
use cmd::local::{LOCAL_TOKEN_ENV, check_local, listen_local, local_token};
use model_loader::daemon;
use model_loader::discovery::{
    DEFAULT_MENTAT_URL, Discoverer, K8sDns, Mentat, MentatHolding, MentatRecord, Multi, Static,
};
use model_loader::server::{self, Handler, StatusResponse};
use model_loader::{catalog, logf, request, source, store};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// The LAN port docs/protocol.md names.
const DEFAULT_PORT: i64 = 7762;

/// The version `-version` prints; a release build sets it through the
/// `MODEL_LOADER_VERSION` environment variable at compile time (Go sets
/// `main.version` with -ldflags).
const VERSION: &str = match option_env!("MODEL_LOADER_VERSION") {
    Some(v) => v,
    None => "dev",
};

fn main() {
    // The store's files are 0644 and its directories 0755 whatever umask
    // the service starts with: a consumer reads them as another user.
    // SAFETY: umask only sets this process's file mode creation mask.
    unsafe {
        libc::umask(0o022);
    }
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    // The runtime is never dropped: like Go's, the process exits without
    // waiting for tasks still running.
    let result = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => {
            let r = rt.block_on(run(&args));
            std::mem::forget(rt);
            r
        }
        Err(e) => Err(format!("start runtime: {e}")),
    };
    let _ = io::stdout().flush();
    if let Err(e) = result {
        eprintln!("model-loader: {e}");
        std::process::exit(1);
    }
    std::process::exit(0);
}

/// The command line, as main.go's `config`.
#[derive(Debug, Default)]
struct Config {
    show_version: bool,
    check: String,
    mode: String,
    store_dir: String,
    catalog_path: String,
    sel_path: String,
    listen: String,
    node_id: String,

    discovery_kind: String,
    static_peers: String,
    k8s_service: String,
    k8s_port: i64,
    mentat_url: String,
    mentat_port: i64,
    mentat_prefer: String,

    /// Nanoseconds (Go time.Duration).
    reconcile_interval: i64,
    max_concurrent: i64,
    pull_workers: i64,
    origin_rate: String,
    peer_rate: String,
    /// origin_rate parsed.
    origin_bps: i64,
    /// peer_rate parsed.
    peer_bps: i64,
    origin_http2: bool,
    verify_on_start: bool,
    local_listen: String,
    disk_budget: String,
    dedup: String,
    relay: String,
}

/// The command's flags, writing into cfg, with main.go's names, defaults
/// and help text.
fn flag_set(cfg: &mut Config) -> FlagSet<'_> {
    let mut fs = FlagSet::new("model-loader");
    fs.string_var(
        &mut cfg.mode,
        "mode",
        "",
        "node role: root, peer, or both (required)",
    );
    fs.string_var(
        &mut cfg.store_dir,
        "store",
        "/var/lib/model-loader",
        "local content store directory",
    );
    fs.string_var(
        &mut cfg.catalog_path,
        "catalog",
        "",
        "path to the fleet-wide catalog.yaml (required)",
    );
    fs.string_var(&mut cfg.sel_path, "selection", "", "path to this node's selection.yaml, re-read every reconcile; a missing file selects nothing (default: everything in the catalog)");
    fs.string_var(
        &mut cfg.listen,
        "listen",
        &format!(":{DEFAULT_PORT}"),
        "address to serve the HTTP API on",
    );
    fs.string_var(
        &mut cfg.node_id,
        "node-id",
        "",
        "this node's identifier (default: hostname)",
    );
    fs.string_var(&mut cfg.discovery_kind, "discovery", "static", "peer discovery backend: static, k8s, or mentat (the local mentatd's peer table, on kindling-spark-os)");
    fs.string_var(&mut cfg.static_peers, "peers", "", "comma-separated host:port list; with -discovery=k8s or mentat, more peers to add, such as a NAS root outside the cluster");
    fs.string_var(
        &mut cfg.mentat_url,
        "mentat-url",
        DEFAULT_MENTAT_URL,
        "the local mentatd's HTTP side port, for -discovery=mentat",
    );
    fs.int_var(&mut cfg.mentat_port, "mentat-port", DEFAULT_PORT, "port model-loader listens on at a box that publishes none in its mentat record, for -discovery=mentat");
    fs.string_var(&mut cfg.mentat_prefer, "mentat-prefer-tags", "", "comma-separated mentat address tags, such as connectx: reach a box first at its addresses with one of these tags that the local mentatd probes ok and direct, for -discovery=mentat. Empty: link_ip, node_ip, then addrs");
    fs.string_var(
        &mut cfg.k8s_service,
        "k8s-service",
        "",
        "headless Service DNS name, for -discovery=k8s",
    );
    fs.int_var(
        &mut cfg.k8s_port,
        "k8s-port",
        DEFAULT_PORT,
        "port other nodes listen on, for -discovery=k8s",
    );
    fs.duration_var(
        &mut cfg.reconcile_interval,
        "reconcile-interval",
        30_000_000_000,
        "how often to re-check the catalog against local disk",
    );
    fs.int_var(
        &mut cfg.max_concurrent,
        "max-concurrent-transfers",
        2,
        "maximum simultaneous segment transfers",
    );
    fs.int_var(&mut cfg.pull_workers, "pull-workers", 4, "root only: maximum segments fetched from origins at once, for peers and for this node's own selection");
    fs.string_var(&mut cfg.origin_rate, "origin-rate", "", "most bytes per second this node reads from origins (Hugging Face, an HTTP source), across every transfer, as bytes with an optional K, M or G suffix (50M is 50 MiB/s). Empty or 0: no cap");
    fs.string_var(&mut cfg.peer_rate, "peer-rate", "", "most bytes per second this node reads from other nodes, across every transfer, in the form of -origin-rate. Empty or 0: no cap");
    fs.bool_var(&mut cfg.origin_http2, "origin-http2", false, "root only: let origin fetches negotiate HTTP/2, which carries every range to one host on one connection; default HTTP/1.1, a connection per range in flight");
    fs.bool_var(&mut cfg.verify_on_start, "verify-on-start", false, "re-hash every held segment of each model once at start, and fetch again any that no longer match");
    fs.string_var(&mut cfg.disk_budget, "disk-budget", "", "most the store may hold, as bytes (500G, 2T) or a percentage of its filesystem (80%); fetches evict unwanted segments the fleet keeps copies of to stay under it. Empty: no budget, nothing evicted");
    fs.string_var(&mut cfg.dedup, "dedup", "off", "copy: before fetching a file, copy one the store already holds whole with the same sha256 (cloned where the filesystem can, on the server on NFS 4.2); off: fetch every file");
    fs.string_var(&mut cfg.local_listen, "local-listen", "unix:model-loader.sock", "where to serve the local request API: unix:PATH (relative to -store) or host:port (needs $MODEL_LOADER_LOCAL_TOKEN); empty to turn it off");
    fs.string_var(&mut cfg.relay, "relay", "", "comma-separated host:port list of nodes to relay for: serve a range this node does not hold that one of them holds by fetching it from that node as a peer asks, without storing it, and list what they hold in /segments, so peers that reach them only over a slow link copy through this node. Empty: relay nothing");
    fs.bool_var(
        &mut cfg.show_version,
        "version",
        false,
        "print the version and exit",
    );
    fs.string_var(&mut cfg.check, "check", "", "check that the local request API at unix:PATH (relative to -store) or host:port answers, exit 0 if it does, and exit; for health checks and for a consumer to wait on");
    fs
}

/// Parses and checks the command line. Every problem is reported, one per
/// line (Go's `errors.Join`).
fn parse_flags(args: &[String]) -> Result<Config, String> {
    let mut cfg = Config::default();
    flag_set(&mut cfg).parse(args).map_err(|e| e.to_string())?;
    if cfg.show_version || !cfg.check.is_empty() {
        return Ok(cfg);
    }

    let mut errs = Vec::new();
    if let Err(e) = parse_roles(&cfg.mode) {
        errs.push(e);
    }
    if cfg.catalog_path.is_empty() {
        errs.push("-catalog is required".to_string());
    }
    match cfg.discovery_kind.as_str() {
        "static" | "k8s" | "mentat" => {}
        other => errs.push(format!(
            "-discovery: unknown backend {} (want static, k8s or mentat)",
            quote(other)
        )),
    }
    if cfg.discovery_kind == "mentat"
        && let Err(e) = Mentat::new(
            &cfg.mentat_url,
            cfg.mentat_port,
            split_list(&cfg.mentat_prefer),
        )
    {
        errs.push(format!("-mentat-url, -mentat-port: {e}"));
    }
    if !cfg.local_listen.is_empty()
        && !cfg.local_listen.starts_with("unix:")
        && local_token().is_empty()
    {
        // Anything that reaches the port could pin and release pieces.
        errs.push(format!(
            "-local-listen {}: a TCP local API needs {LOCAL_TOKEN_ENV} set",
            cfg.local_listen
        ));
    }
    match store::parse_bytes(&cfg.origin_rate) {
        Ok(n) => cfg.origin_bps = n,
        Err(e) => errs.push(format!("-origin-rate: {e}")),
    }
    match store::parse_bytes(&cfg.peer_rate) {
        Ok(n) => cfg.peer_bps = n,
        Err(e) => errs.push(format!("-peer-rate: {e}")),
    }
    if cfg.dedup != "off" && cfg.dedup != "copy" {
        errs.push(format!(
            "-dedup: must be off or copy (got {})",
            quote(&cfg.dedup)
        ));
    }
    for a in daemon::parse_relay_for(&cfg.relay) {
        if let Err(e) = split_host_port(&a) {
            errs.push(format!("-relay: invalid address {}: {e}", quote(&a)));
        }
    }
    if cfg.reconcile_interval <= 0 {
        // Go's ticker panics on these; refuse them up front.
        errs.push(format!(
            "-reconcile-interval: must be positive (got {})",
            format_duration(cfg.reconcile_interval)
        ));
    }
    if cfg.discovery_kind == "k8s" && cfg.k8s_service.is_empty() {
        errs.push("-k8s-service is required when -discovery=k8s".to_string());
    }
    if errs.is_empty() {
        Ok(cfg)
    } else {
        Err(errs.join("\n"))
    }
}

/// Formats a cap in bytes per second for the log; 0 is no cap.
fn rate_label(bps: i64) -> String {
    if bps <= 0 {
        return "uncapped".to_string();
    }
    format!("{:.1} MiB/s", bps as f64 / f64::from(1u32 << 20))
}

/// The roles `-mode` names.
fn parse_roles(mode: &str) -> Result<Vec<String>, String> {
    match mode {
        "root" => Ok(vec!["root".to_string()]),
        "peer" => Ok(vec!["peer".to_string()]),
        "both" => Ok(vec!["root".to_string(), "peer".to_string()]),
        _ => Err(format!(
            "-mode: must be root, peer, or both (got {})",
            quote(mode)
        )),
    }
}

/// Go's `run`: everything main does, its error printed by main.
async fn run(args: &[String]) -> Result<(), String> {
    let cfg = parse_flags(args)?;
    if !cfg.check.is_empty() {
        return check_local(&cfg.check, &cfg.store_dir).await;
    }
    if cfg.show_version {
        println!("model-loader {VERSION}");
        return Ok(());
    }
    serve(cfg, None).await
}

/// Builds the node from cfg and serves until SIGINT or SIGTERM (or, when
/// given, until `stop` is cancelled, for tests), then shuts the LAN server
/// down gracefully.
async fn serve(cfg: Config, stop: Option<CancellationToken>) -> Result<(), String> {
    let roles = parse_roles(&cfg.mode)?;
    let node_id = if cfg.node_id.is_empty() {
        hostname().map_err(|e| format!("determine node id: {e}"))?
    } else {
        cfg.node_id.clone()
    };

    let cat = catalog::load(&cfg.catalog_path).map_err(|e| e.to_string())?;
    let mut selection = catalog::Selection {
        wanted: vec!["*".to_string()],
        ..Default::default()
    };
    if !cfg.sel_path.is_empty() {
        selection = match catalog::load_selection(&cfg.sel_path) {
            Ok(s) => s,
            // A node with no models picked yet is valid, not a crash; the
            // daemon re-reads the file every reconcile.
            Err(e) if selection_missing(&e) => {
                logf!("model-loader: warning: {e}; selecting no models until it exists");
                catalog::Selection::default()
            }
            Err(e) => return Err(e.to_string()),
        };
    }

    let st = store::Store::open(&cfg.store_dir).map_err(|e| e.to_string())?;
    let budget = store::parse_budget(&cfg.disk_budget, Path::new(&cfg.store_dir))?;
    let reqs = match request::Registry::open(join(&cfg.store_dir, "requests")) {
        Err(e) => return Err(e.to_string()),
        Ok((reqs, warning)) => {
            if let Some(w) = warning {
                logf!("model-loader: warning: {w}"); // the rest still load.
            }
            reqs
        }
    };

    let (disc, mentat) = build_discoverer(&cfg)?;

    // HF_TOKEN, as in huggingface_hub, authenticates gated or private
    // Hugging Face repos. Only a root ever uses it.
    let hf_token = std::env::var_os("HF_TOKEN")
        .map(|v| v.to_string_lossy().trim().to_string())
        .unwrap_or_default();
    let sources = source::Registry::new(cfg.origin_http2, &hf_token).map_err(|e| e.to_string())?;
    let d = daemon::new(daemon::Config {
        node_id: node_id.clone(),
        roles: roles.clone(),
        store: st.clone(),
        catalog: cat,
        selection,
        sources,
        discoverer: disc.into_arc(),
        selection_path: cfg.sel_path.clone(),
        peers: None,
        max_concurrent_transfers: cfg.max_concurrent,
        verify_on_start: cfg.verify_on_start,
        pull_workers: cfg.pull_workers,
        origin_rate: cfg.origin_bps,
        peer_rate: cfg.peer_bps,
        segment_size: 0,
        requests: Some(reqs),
        disk_budget: budget,
        dedup: cfg.dedup == "copy",
        relay_for: daemon::parse_relay_for(&cfg.relay),
    });

    let mut srv = server::Server::new(st, d.clone());
    if d.is_wan_eligible() {
        // A root fetches from the origin what a peer asks it for and it
        // does not hold yet.
        srv.set_puller(d.clone());
    }
    if !cfg.relay.is_empty() {
        srv.set_relayer(d.clone());
    }
    // Bound before anything is published, so the record names the port
    // this process holds, -listen :0 included.
    let ln = listen_tcp(&cfg.listen)
        .await
        .map_err(|e| format!("http server: {e}"))?;
    let lan_addr = ln.local_addr().map_err(|e| format!("http server: {e}"))?;

    let (ctx, _signals) = match stop {
        Some(stop) => (stop, None),
        None => {
            let (ctx, watcher) = notify_signals().map_err(|e| format!("signals: {e}"))?;
            (ctx, Some(AbortOnDrop(watcher)))
        }
    };

    let (err_tx, mut err_rx) = tokio::sync::mpsc::channel::<Option<String>>(2);
    logf!(
        "model-loader {VERSION}: node {} ({}) serving on {lan_addr}",
        quote(&node_id),
        roles.join("+")
    );
    if cfg.origin_bps > 0 || cfg.peer_bps > 0 {
        logf!(
            "model-loader: read caps: origin {}, peers {}",
            rate_label(cfg.origin_bps),
            rate_label(cfg.peer_bps)
        );
    }
    let lan_stop = CancellationToken::new();
    let lan = {
        let (tx, stop) = (err_tx.clone(), lan_stop.clone());
        let h: Arc<dyn Handler> = Arc::new(srv);
        tokio::spawn(async move {
            let r = server::serve_tcp(ln, h, stop).await;
            let _ = tx.send(r.err().map(|e| format!("http server: {e}"))).await;
        })
    };

    let mut local = None;
    if !cfg.local_listen.is_empty() {
        let ln = match listen_local(&cfg.local_listen, &cfg.store_dir).await {
            Ok(ln) => ln,
            Err(e) => {
                lan.abort();
                return Err(e);
            }
        };
        let h = server::with_token(server::new_local(d.clone()), &local_token());
        logf!("model-loader: local request API on {}", ln.addr());
        let tx = err_tx.clone();
        local = Some(tokio::spawn(async move {
            if let Err(e) = ln.serve(h).await {
                let _ = tx.send(Some(format!("local api: {e}"))).await;
            }
        }));
    }
    drop(err_tx);

    {
        let (d, ctx) = (d.clone(), ctx.clone());
        let interval = Duration::from_nanos(cfg.reconcile_interval as u64);
        tokio::spawn(async move {
            d.run(ctx, interval, |err| logf!("model-loader: reconcile: {err}"))
                .await;
        });
    }

    let published = match mentat {
        Some(m) => tokio::spawn(publish_to_mentat(
            ctx.clone(),
            m,
            i64::from(lan_addr.port()),
            d.clone(),
        )),
        None => tokio::spawn(async {}),
    };

    let first = tokio::select! {
        () = ctx.cancelled() => None,
        e = err_rx.recv() => e.flatten(),
    };
    if let Some(err) = first {
        ctx.cancel();
        let _ = published.await;
        close(local).await;
        lan.abort();
        return Err(err);
    }

    lan_stop.cancel();
    if tokio::time::timeout(Duration::from_secs(10), lan)
        .await
        .is_err()
    {
        close(local).await;
        return Err("shut down http server: context deadline exceeded".to_string());
    }
    let _ = published.await;
    let last = err_rx.recv().await.flatten();
    close(local).await;
    match last {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Closes the local API (Go's `localSrv.Close`): its task is stopped and
/// awaited, so the socket is gone and its lock released on return.
async fn close(task: Option<JoinHandle<()>>) {
    if let Some(t) = task {
        t.abort();
        let _ = t.await;
    }
}

/// Aborts a task when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Go's `signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)`: a token
/// cancelled on the first SIGINT or SIGTERM. Later ones are ignored.
fn notify_signals() -> io::Result<(CancellationToken, JoinHandle<()>)> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut int = signal(SignalKind::interrupt())?;
    let mut term = signal(SignalKind::terminate())?;
    let ctx = CancellationToken::new();
    let done = ctx.clone();
    let watcher = tokio::spawn(async move {
        tokio::select! {
            _ = int.recv() => {}
            _ = term.recv() => {}
        }
        done.cancel();
    });
    Ok((ctx, watcher))
}

/// Whether loading the selection failed because the file does not exist
/// (Go's `errors.Is(err, fs.ErrNotExist)`): only its open says so.
fn selection_missing(e: &catalog::Error) -> bool {
    e.0.starts_with("load selection: open ") && e.0.ends_with(": no such file or directory")
}

/// Go's `os.Hostname` on Linux.
fn hostname() -> Result<String, String> {
    if let Ok(s) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let s = s.strip_suffix('\n').unwrap_or(&s);
        if !s.is_empty() {
            return Ok(s.to_string());
        }
    }
    let mut buf = [0u8; 256];
    // SAFETY: buf is writable for its whole length.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } != 0 {
        let e = io::Error::last_os_error();
        return Err(format!("hostname: {}", errno_text(&e)));
    }
    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    Ok(String::from_utf8_lossy(&buf[..end]).into_owned())
}

/// How often this box's record is sent to its mentatd. An unchanged record
/// costs nothing there, and a restarted mentatd, which holds none, has it
/// back within this.
const MENTAT_PUBLISH_INTERVAL: Duration = Duration::from_secs(5);

/// Bounds deleting the record at shutdown.
const MENTAT_UNPUBLISH_TIMEOUT: Duration = Duration::from_secs(5);

/// Keeps this box's record in its mentatd current until `ctx` ends, then
/// deletes it, so other boxes stop reading holdings it no longer serves.
/// An error is logged when it first appears, not on every send.
async fn publish_to_mentat(ctx: CancellationToken, m: Mentat, port: i64, d: Arc<daemon::Daemon>) {
    let mut last = String::new();
    loop {
        let res = m
            .publish(&ctx, Some(&mentat_record(&d.status(), port)))
            .await;
        let text = match &res {
            Ok(()) => "<nil>".to_string(),
            Err(e) => e.to_string(),
        };
        if res.is_err() && text != last && !ctx.is_cancelled() {
            logf!("model-loader: {text}");
        }
        last = text;
        tokio::select! {
            () = ctx.cancelled() => {
                unpublish(&m).await;
                return;
            }
            () = tokio::time::sleep(MENTAT_PUBLISH_INTERVAL) => {}
        }
    }
}

/// Deletes the record. mentatd always takes a delete.
async fn unpublish(m: &Mentat) {
    let ctx = CancellationToken::new();
    let deadline = {
        let ctx = ctx.clone();
        AbortOnDrop(tokio::spawn(async move {
            tokio::time::sleep(MENTAT_UNPUBLISH_TIMEOUT).await;
            ctx.cancel();
        }))
    };
    if let Err(e) = m.publish(&ctx, None).await {
        logf!("model-loader: {e}");
    }
    drop(deadline);
}

/// The record `st` and `port` describe: the revisions held whole or in the
/// part selected.
fn mentat_record(st: &StatusResponse, port: i64) -> MentatRecord {
    MentatRecord {
        port,
        roles: Some(st.roles.clone()),
        holdings: st
            .models
            .iter()
            .filter(|ms| ms.state == server::STATE_READY || ms.state == server::STATE_PARTIAL)
            .map(|ms| MentatHolding {
                model: ms.model.clone(),
                revision: ms.revision.clone(),
                state: ms.state.clone(),
            })
            .collect(),
        truncated: false,
    }
}

/// The discoverer `build_discoverer` made, by kind (Go's concrete type
/// behind the `discovery.Discoverer`).
enum Disc {
    Static(Static),
    K8s(K8sDns),
    Mentat(Mentat),
    Multi(Multi),
}

impl Disc {
    fn into_arc(self) -> Arc<dyn Discoverer> {
        match self {
            Disc::Static(d) => Arc::new(d),
            Disc::K8s(d) => Arc::new(d),
            Disc::Mentat(d) => Arc::new(d),
            Disc::Multi(d) => Arc::new(d),
        }
    }
}

/// Returns the discoverer cfg names, and with -discovery=mentat the Mentat
/// inside it, through which the box publishes its record.
fn build_discoverer(cfg: &Config) -> Result<(Disc, Option<Mentat>), String> {
    let st = static_peers(&cfg.static_peers)?;
    let (d, mentat) = match cfg.discovery_kind.as_str() {
        "k8s" => (
            Disc::K8s(K8sDns::new(cfg.k8s_service.clone(), cfg.k8s_port)),
            None,
        ),
        "mentat" => {
            let m = Mentat::new(
                &cfg.mentat_url,
                cfg.mentat_port,
                split_list(&cfg.mentat_prefer),
            )
            .map_err(|e| e.to_string())?;
            (Disc::Mentat(m.clone()), Some(m))
        }
        _ => return Ok((Disc::Static(st), None)),
    };
    // -peers adds boxes the backend cannot find, such as a NAS root outside
    // the cluster or with no mentatd. Multi keeps them while the backend is
    // down.
    if cfg.static_peers.trim().is_empty() {
        return Ok((d, mentat));
    }
    Ok((
        Disc::Multi(Multi::new(vec![d.into_arc(), Arc::new(st)])),
        mentat,
    ))
}

/// The items of a comma-separated list, trimmed, without empty ones.
fn split_list(list: &str) -> Vec<String> {
    list.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// Parses -peers, a comma-separated host:port list.
fn static_peers(list: &str) -> Result<Static, String> {
    let addrs = split_list(list);
    for a in &addrs {
        if let Err(e) = split_host_port(a) {
            return Err(format!("-peers: invalid address {}: {e}", quote(a)));
        }
    }
    Ok(Static::new(addrs))
}

#[cfg(test)]
#[path = "cmd/main_test.rs"]
mod main_test;

#[cfg(test)]
#[path = "cmd/local_test.rs"]
mod local_test;
