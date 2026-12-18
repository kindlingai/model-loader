//! The `model-loader` CLI binary: runs one node of the model-loader mesh
//! (`serve`) or probes the local request API (`check`).

mod cmd;

use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use cmd::local::{check_local, listen_local};
use cmd::net::{listen_tcp, parse_positive_duration, split_host_port};
use model_loader::daemon;
use model_loader::discovery::{
    DEFAULT_MENTAT_URL, Discoverer, K8sDns, Mentat, MentatHolding, MentatRecord, Multi, Static,
};
use model_loader::env::{LOCAL_TOKEN_ENV, hf_token, local_token};
use model_loader::p2p::{
    P2pConfig,
    publish::{DEFAULT_PIECE_LENGTH, PublishOptions},
};
use model_loader::server::{self, Handler, StatusResponse};
use model_loader::{catalog, logf, request, source, store};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Default LAN HTTP port.
const DEFAULT_PORT: u16 = 7762;

/// Default local request API address: a unix socket where they exist, loopback TCP otherwise.
#[cfg(unix)]
const DEFAULT_LOCAL_LISTEN: &str = "unix:model-loader.sock";
#[cfg(windows)]
const DEFAULT_LOCAL_LISTEN: &str = "127.0.0.1:7763";

/// Binary version printed by `--version` / `-V`.
const VERSION: &str = match option_env!("MODEL_LOADER_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

#[derive(Parser, Debug)]
#[command(
    name = "model-loader",
    version = VERSION,
    about = "Fetch large model files once and fan out over LAN"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run a model-loader node and serve its LAN and local APIs.
    Serve(Box<ServeArgs>),
    /// Check that the local request API answers HTTP 200.
    Check(CheckArgs),
    /// Build peer-to-peer metadata for a model directory and print its magnet URI.
    P2pMeta(P2pMetaArgs),
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Root,
    Peer,
    Both,
}

impl Mode {
    fn roles(self) -> Vec<String> {
        match self {
            Mode::Root => vec!["root".to_string()],
            Mode::Peer => vec!["peer".to_string()],
            Mode::Both => vec!["root".to_string(), "peer".to_string()],
        }
    }
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum DiscoveryKind {
    Static,
    K8s,
    Mentat,
}

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum DedupMode {
    Off,
    Copy,
}

#[derive(Args, Debug, Clone)]
struct ServeArgs {
    /// Node role: root, peer, or both.
    #[arg(long, value_enum)]
    mode: Mode,

    /// Path to the fleet-wide catalog.toml.
    #[arg(long, value_name = "PATH")]
    catalog: String,

    /// Path to this node's selection.toml, re-read on each reconcile.
    #[arg(long, value_name = "PATH")]
    selection: Option<String>,

    /// Local content store directory.
    #[arg(long, value_name = "PATH", default_value = "/var/lib/model-loader")]
    store: String,

    /// Read verified ranges from this read-only store before trying peers. Repeatable.
    #[arg(long, value_name = "PATH")]
    seed_store: Vec<PathBuf>,

    /// Address to serve the LAN HTTP API on (`:port` or `host:port`).
    #[arg(long, value_name = "ADDR", default_value = ":7762")]
    listen: String,

    /// Node identifier (defaults to system hostname).
    #[arg(long, value_name = "ID")]
    node_id: Option<String>,

    /// Peer discovery backend.
    #[arg(long, value_enum, default_value_t = DiscoveryKind::Static)]
    discovery: DiscoveryKind,

    /// Comma-separated host:port peer list; adds static seeds when used with k8s or mentat.
    #[arg(long, value_name = "CSV", default_value = "")]
    peers: String,

    /// Headless Service DNS name for `--discovery k8s`.
    #[arg(
        long,
        value_name = "NAME",
        default_value = "",
        required_if_eq("discovery", "k8s")
    )]
    k8s_service: String,

    /// Peer port for `--discovery k8s` (1..=65535).
    #[arg(
        long,
        value_name = "PORT",
        default_value_t = DEFAULT_PORT,
        value_parser = clap::value_parser!(u16).range(1..)
    )]
    k8s_port: u16,

    /// Local mentatd HTTP base URL for `--discovery mentat`.
    #[arg(long, value_name = "URL", default_value = DEFAULT_MENTAT_URL)]
    mentat_url: String,

    /// Fallback peer port for `--discovery mentat` (1..=65535).
    #[arg(
        long,
        value_name = "PORT",
        default_value_t = DEFAULT_PORT,
        value_parser = clap::value_parser!(u16).range(1..)
    )]
    mentat_port: u16,

    /// Comma-separated preferred mentat address tags (e.g. `connectx`).
    #[arg(long, value_name = "CSV", default_value = "")]
    mentat_prefer_tags: String,

    /// How often to reconcile desired state against local disk.
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "30s",
        value_parser = parse_positive_duration
    )]
    reconcile_interval: Duration,

    /// Maximum simultaneous segment transfers.
    #[arg(long, value_name = "N", default_value_t = 2)]
    max_concurrent_transfers: i64,

    /// Root only: maximum segments fetched from origins concurrently.
    #[arg(long, value_name = "N", default_value_t = 4)]
    pull_workers: i64,

    /// Cap on origin read rate in bytes/sec (e.g. `50M`); empty or `0` disables.
    #[arg(long, value_name = "RATE", default_value = "")]
    origin_rate: String,

    /// Cap on peer read rate in bytes/sec (e.g. `500M`); empty or `0` disables.
    #[arg(long, value_name = "RATE", default_value = "")]
    peer_rate: String,

    /// Root only: allow HTTP/2 negotiation on origin connections.
    #[arg(long)]
    origin_http2: bool,

    /// Re-hash all held segments at startup and re-fetch any that fail.
    #[arg(long)]
    verify_on_start: bool,

    /// Disk budget as bytes (e.g. `500G`, `2T`) or filesystem percentage (`80%`).
    #[arg(long, value_name = "BUDGET", default_value = "")]
    disk_budget: String,

    /// Free space to keep on the store's filesystem as bytes (e.g. `50G`) or its percentage (`5%`); off by default.
    #[arg(long, value_name = "FREE", default_value = "")]
    min_free: String,

    /// Deduplication mode: `off` or `copy` (clone/copy matching SHA-256 files already in store).
    #[arg(long, value_enum, default_value_t = DedupMode::Off)]
    dedup: DedupMode,

    /// Local request API listen address (`unix:PATH` relative to `--store`, or `host:port`; empty disables).
    #[arg(long, value_name = "ADDR", default_value = DEFAULT_LOCAL_LISTEN)]
    local_listen: String,

    /// Comma-separated `host:port` peers to relay for.
    #[arg(long, value_name = "CSV", default_value = "")]
    relay: String,

    /// Disable peer-to-peer downloads (enabled by default).
    #[arg(long)]
    no_p2p: bool,

    /// Opt in to seeding verified peer-to-peer files back to the public network.
    #[arg(long)]
    p2p_seed: bool,

    /// Cap on peer-to-peer download rate in bytes/sec (e.g. `50M`); empty or `0` disables.
    #[arg(long, value_name = "RATE", default_value = "")]
    p2p_rate: String,

    /// Cap on peer-to-peer upload/seeding rate in bytes/sec (e.g. `10M`); empty or `0` disables.
    #[arg(long, value_name = "RATE", default_value = "")]
    p2p_seed_rate: String,

    /// Enable NAT-PMP port mapping for peer-to-peer on home networks (off by default).
    #[arg(long)]
    p2p_port_map: bool,

    /// Peer-to-peer TCP listen port (`0` chooses an available port).
    #[arg(long, value_name = "PORT", default_value_t = 0)]
    p2p_port: u16,
}

#[derive(Args, Debug, Clone)]
struct CheckArgs {
    /// Local request API address (`unix:PATH` or `host:port`).
    addr: String,

    /// Store directory used to resolve relative `unix:PATH` addresses.
    #[arg(long, value_name = "PATH", default_value = "/var/lib/model-loader")]
    store: String,
}

#[derive(Args, Debug, Clone)]
struct P2pMetaArgs {
    /// Directory holding the model revision files.
    dir: PathBuf,

    /// Output path for the peer-to-peer metadata file.
    #[arg(long, value_name = "PATH")]
    out: PathBuf,

    /// Optional root name recorded in metadata (defaults to directory name).
    #[arg(long, value_name = "NAME", default_value = "")]
    name: String,

    /// Piece length as bytes (power of two, e.g. `4M` or `16M`).
    #[arg(long, value_name = "SIZE", default_value = "4M")]
    piece_length: String,

    /// Optional tracker announce URL (repeatable).
    #[arg(long, value_name = "URL")]
    tracker: Vec<String>,

    /// Optional comment (e.g. `commit:<40-hex>`).
    #[arg(long, value_name = "TEXT")]
    comment: Option<String>,
}

/// Validated configuration derived from [`ServeArgs`].
#[derive(Debug, Clone)]
struct ValidatedServe {
    args: ServeArgs,
    origin_bps: i64,
    peer_bps: i64,
    p2p_bps: i64,
    p2p_seed_bps: i64,
    local_token: String,
}

fn validate_serve(args: ServeArgs, tok: &str) -> Result<ValidatedServe, String> {
    let mut errs = Vec::new();
    if args.catalog.trim().is_empty() {
        errs.push("--catalog is required".to_string());
    }
    if args.discovery == DiscoveryKind::K8s && args.k8s_service.trim().is_empty() {
        errs.push("--k8s-service is required when --discovery k8s".to_string());
    }
    if args.discovery == DiscoveryKind::Mentat
        && let Err(e) = Mentat::new(
            &args.mentat_url,
            i64::from(args.mentat_port),
            split_list(&args.mentat_prefer_tags),
        )
    {
        errs.push(format!("--mentat-url, --mentat-port: {e}"));
    }
    #[cfg(windows)]
    if args.local_listen.starts_with("unix:") {
        errs.push(format!(
            "--local-listen {}: unix sockets are not available on Windows; use host:port with {LOCAL_TOKEN_ENV}",
            args.local_listen
        ));
    }
    if !args.local_listen.is_empty() && !args.local_listen.starts_with("unix:") && tok.is_empty() {
        errs.push(format!(
            "--local-listen {}: a TCP local API requires {LOCAL_TOKEN_ENV} to be set",
            args.local_listen
        ));
    }
    let origin_bps = match store::parse_bytes(&args.origin_rate) {
        Ok(n) => n,
        Err(e) => {
            errs.push(format!("--origin-rate: {e}"));
            0
        }
    };
    let peer_bps = match store::parse_bytes(&args.peer_rate) {
        Ok(n) => n,
        Err(e) => {
            errs.push(format!("--peer-rate: {e}"));
            0
        }
    };
    let p2p_bps = match store::parse_bytes(&args.p2p_rate) {
        Ok(n) => n,
        Err(e) => {
            errs.push(format!("--p2p-rate: {e}"));
            0
        }
    };
    let p2p_seed_bps = match store::parse_bytes(&args.p2p_seed_rate) {
        Ok(n) => n,
        Err(e) => {
            errs.push(format!("--p2p-seed-rate: {e}"));
            0
        }
    };
    for a in daemon::parse_relay_for(&args.relay) {
        if let Err(e) = split_host_port(&a) {
            errs.push(format!("--relay: invalid address {a:?}: {e}"));
        }
    }
    for a in split_list(&args.peers) {
        if let Err(e) = split_host_port(&a) {
            errs.push(format!("--peers: invalid address {a:?}: {e}"));
        }
    }
    if !errs.is_empty() {
        return Err(errs.join("\n"));
    }
    Ok(ValidatedServe {
        args,
        origin_bps,
        peer_bps,
        p2p_bps,
        p2p_seed_bps,
        local_token: tok.to_string(),
    })
}

fn main() -> ExitCode {
    // Store files are created 0644 and directories 0755 so local consumers
    // running under another user can read materialized weights.
    // SAFETY: umask sets only this process's file mode creation mask.
    #[cfg(unix)]
    unsafe {
        libc::umask(0o022);
    }

    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let _ = e.print();
            let _ = io::stdout().flush();
            return ExitCode::from(e.exit_code() as u8);
        }
    };

    #[cfg(windows)]
    let cli = slash_paths(cli);

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("model-loader: start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let result = rt.block_on(run_command(cli.command));
    rt.shutdown_timeout(Duration::from_secs(2));
    let _ = io::stdout().flush();

    if let Err(e) = result {
        eprintln!("model-loader: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

/// The store layer splits paths on `/` only, which Windows accepts too.
#[cfg(windows)]
fn slash_paths(mut cli: Cli) -> Cli {
    if let Command::Serve(args) = &mut cli.command {
        args.store = args.store.replace('\\', "/");
        args.catalog = args.catalog.replace('\\', "/");
    }
    cli
}

async fn run_command(cmd: Command) -> Result<(), String> {
    match cmd {
        Command::Check(c) => check_local(&c.addr, &c.store).await,
        Command::Serve(args) => {
            let tok = local_token();
            let cfg = validate_serve(*args, &tok)?;
            serve(cfg, None).await
        }
        Command::P2pMeta(args) => run_p2p_meta(args),
    }
}

fn run_p2p_meta(args: P2pMetaArgs) -> Result<(), String> {
    #[cfg(not(feature = "p2p"))]
    {
        let _ = args;
        return Err("peer-to-peer support is not compiled into this binary".to_string());
    }
    #[cfg(feature = "p2p")]
    {
        let piece_len_i64 =
            store::parse_bytes(&args.piece_length).map_err(|e| format!("--piece-length: {e}"))?;
        let piece_length = if piece_len_i64 <= 0 {
            DEFAULT_PIECE_LENGTH
        } else {
            usize::try_from(piece_len_i64)
                .map_err(|_| "--piece-length overflows usize".to_string())?
        };
        let opts = PublishOptions {
            name: args.name,
            piece_length,
            trackers: args.tracker,
            comment: args.comment,
        };
        let pub_meta = model_loader::p2p::publish::build_p2p_metadata(&args.dir, &opts)?;
        if let Some(parent) = args.out.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create {}: {e}", parent.display()))?;
        }
        std::fs::write(&args.out, &pub_meta.bytes)
            .map_err(|e| format!("write {}: {e}", args.out.display()))?;
        println!("{}", pub_meta.magnet);
        Ok(())
    }
}

/// Formats a bandwidth cap in bytes/sec for logging; `<= 0` means uncapped.
fn rate_label(bps: i64) -> String {
    if bps <= 0 {
        return "uncapped".to_string();
    }
    format!("{:.1} MiB/s", bps as f64 / f64::from(1u32 << 20))
}

/// Runs the node until SIGINT/SIGTERM (or `stop` cancellation in tests), then
/// shuts down the local API, LAN HTTP server, mentat publisher, and reconciler.
async fn serve(cfg: ValidatedServe, stop: Option<CancellationToken>) -> Result<(), String> {
    let args = &cfg.args;
    let roles = args.mode.roles();
    let node_id = match args.node_id.as_deref().filter(|s| !s.is_empty()) {
        Some(id) => id.to_string(),
        None => hostname().map_err(|e| format!("determine node id: {e}"))?,
    };

    let cat = catalog::load(&args.catalog).map_err(|e| e.to_string())?;
    let mut selection = catalog::Selection {
        wanted: vec!["*".to_string()],
        ..Default::default()
    };
    let sel_path = args.selection.as_deref().unwrap_or("");
    if !sel_path.is_empty() {
        selection = match catalog::load_selection(sel_path) {
            Ok(s) => s,
            Err(e) if e.is_not_found() => {
                logf!("model-loader: warning: {e}; selecting no models until it exists");
                catalog::Selection::default()
            }
            Err(e) => return Err(e.to_string()),
        };
    }

    let st = store::Store::open(&args.store).map_err(|e| e.to_string())?;
    let budget = store::parse_budget(&args.disk_budget, Path::new(&args.store))?;
    let min_free = store::parse_min_free(&args.min_free, Path::new(&args.store))?;
    let reqs = match request::Registry::open(Path::new(&args.store).join("requests")) {
        Err(e) => return Err(e.to_string()),
        Ok((reqs, warning)) => {
            if let Some(w) = warning {
                logf!("model-loader: warning: {w}");
            }
            reqs
        }
    };

    let (disc, mentat) = build_discoverer(args)?;

    let token = hf_token();
    let sources = source::Registry::new(args.origin_http2, &token).map_err(|e| e.to_string())?;
    let d = daemon::new(daemon::Config {
        node_id: node_id.clone(),
        roles: roles.clone(),
        store: st.clone(),
        catalog: cat,
        seed_stores: args.seed_store.clone(),
        catalog_path: args.catalog.clone(),
        selection,
        sources,
        discoverer: disc.into_arc(),
        selection_path: sel_path.to_string(),
        peers: None,
        max_concurrent_transfers: args.max_concurrent_transfers,
        verify_on_start: args.verify_on_start,
        pull_workers: args.pull_workers,
        origin_rate: cfg.origin_bps,
        peer_rate: cfg.peer_bps,
        segment_size: 0,
        requests: Some(reqs),
        disk_budget: budget,
        min_free,
        dedup: args.dedup == DedupMode::Copy,
        relay_for: daemon::parse_relay_for(&args.relay),
        p2p: P2pConfig {
            enabled: !args.no_p2p,
            seed: args.p2p_seed,
            download_rate: cfg.p2p_bps,
            seed_rate: cfg.p2p_seed_bps,
            port_map: args.p2p_port_map,
            listen_port: args.p2p_port,
            ..P2pConfig::default()
        },
    });

    let mut srv = server::Server::new(st, d.clone());
    if d.is_wan_eligible() {
        srv.set_puller(d.clone());
    }
    if !args.relay.is_empty() {
        srv.set_relayer(d.clone());
    }

    let ln = listen_tcp(&args.listen)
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
        "model-loader {VERSION}: node {:?} ({}) serving on {lan_addr}",
        node_id,
        roles.join("+")
    );
    if cfg.origin_bps > 0 || cfg.peer_bps > 0 || cfg.p2p_bps > 0 || cfg.p2p_seed_bps > 0 {
        logf!(
            "model-loader: rate caps: origin {}, peers {}, p2p {}, p2p-seed {}",
            rate_label(cfg.origin_bps),
            rate_label(cfg.peer_bps),
            rate_label(cfg.p2p_bps),
            rate_label(cfg.p2p_seed_bps)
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

    let local_stop = CancellationToken::new();
    let mut local = None;
    if !args.local_listen.is_empty() {
        let ln = match listen_local(&args.local_listen, &args.store).await {
            Ok(ln) => ln,
            Err(e) => {
                lan_stop.cancel();
                lan.abort();
                let _ = lan.await;
                return Err(e);
            }
        };
        let h = server::with_token(server::new_local(d.clone()), &cfg.local_token);
        logf!("model-loader: local request API on {}", ln.addr());
        let tx = err_tx.clone();
        let lstop = local_stop.clone();
        local = Some(tokio::spawn(async move {
            if let Err(e) = ln.serve(h, lstop).await {
                let _ = tx.send(Some(format!("local api: {e}"))).await;
            }
        }));
    }
    drop(err_tx);

    let reconcile = {
        let (d, ctx) = (d.clone(), ctx.clone());
        let interval = args.reconcile_interval;
        tokio::spawn(async move {
            d.run(ctx, interval, |err| logf!("model-loader: reconcile: {err}"))
                .await;
        })
    };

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

    // Always cancel shared context and close local API before draining err_rx
    // so shutdown can never deadlock even if err_rx closed without an error.
    ctx.cancel();
    shutdown_local(local, local_stop).await;

    let mut lan_err = None;
    lan_stop.cancel();
    if first.is_some() {
        lan.abort();
        let _ = lan.await;
    } else {
        let mut lan = lan;
        tokio::select! {
            _ = &mut lan => {}
            () = tokio::time::sleep(Duration::from_secs(10)) => {
                lan.abort();
                let _ = lan.await;
                lan_err = Some("shut down http server: context deadline exceeded".to_string());
            }
        }
    }

    await_with_abort(published, Duration::from_secs(10)).await;
    await_with_abort(reconcile, Duration::from_secs(10)).await;

    let mut final_err = first.or(lan_err);
    while let Some(item) = err_rx.recv().await {
        if final_err.is_none() {
            final_err = item;
        }
    }
    match final_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

async fn shutdown_local(task: Option<JoinHandle<()>>, stop: CancellationToken) {
    stop.cancel();
    if let Some(t) = task {
        await_with_abort(t, Duration::from_secs(5)).await;
    }
}

async fn await_with_abort(mut task: JoinHandle<()>, timeout: Duration) {
    tokio::select! {
        _ = &mut task => {}
        () = tokio::time::sleep(timeout) => {
            task.abort();
            let _ = task.await;
        }
    }
}

/// Aborts a background task when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Returns a token cancelled on the first SIGINT or SIGTERM.
#[cfg(unix)]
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

/// Returns a token cancelled on the first Ctrl-C.
#[cfg(windows)]
fn notify_signals() -> io::Result<(CancellationToken, JoinHandle<()>)> {
    let mut ctrl_c = tokio::signal::windows::ctrl_c()?;
    let ctx = CancellationToken::new();
    let done = ctx.clone();
    let watcher = tokio::spawn(async move {
        ctrl_c.recv().await;
        done.cancel();
    });
    Ok((ctx, watcher))
}

#[cfg(windows)]
fn hostname() -> Result<String, String> {
    model_loader::env::computer_name()
        .ok_or_else(|| "hostname: COMPUTERNAME is not set".to_string())
}

#[cfg(unix)]
fn hostname() -> Result<String, String> {
    use cmd::net::errno_text;
    if let Ok(s) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let s = s.strip_suffix('\n').unwrap_or(&s);
        if !s.is_empty() {
            return Ok(s.to_string());
        }
    }
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is writable for its entire length.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } != 0 {
        let e = io::Error::last_os_error();
        return Err(format!("hostname: {}", errno_text(&e)));
    }
    let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
    Ok(String::from_utf8_lossy(&buf[..end]).into_owned())
}

const MENTAT_PUBLISH_INTERVAL: Duration = Duration::from_secs(5);
const MENTAT_UNPUBLISH_TIMEOUT: Duration = Duration::from_secs(5);

/// Publishes this node's holdings record to `mentatd` until `ctx` is cancelled,
/// then deletes the record before exiting.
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

fn build_discoverer(args: &ServeArgs) -> Result<(Disc, Option<Mentat>), String> {
    let st = static_peers(&args.peers)?;
    let (d, mentat) = match args.discovery {
        DiscoveryKind::K8s => (
            Disc::K8s(K8sDns::new(
                args.k8s_service.clone(),
                i64::from(args.k8s_port),
            )),
            None,
        ),
        DiscoveryKind::Mentat => {
            let m = Mentat::new(
                &args.mentat_url,
                i64::from(args.mentat_port),
                split_list(&args.mentat_prefer_tags),
            )
            .map_err(|e| e.to_string())?;
            (Disc::Mentat(m.clone()), Some(m))
        }
        DiscoveryKind::Static => return Ok((Disc::Static(st), None)),
    };
    if args.peers.trim().is_empty() {
        return Ok((d, mentat));
    }
    Ok((
        Disc::Multi(Multi::new(vec![d.into_arc(), Arc::new(st)])),
        mentat,
    ))
}

fn split_list(list: &str) -> Vec<String> {
    list.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn static_peers(list: &str) -> Result<Static, String> {
    let addrs = split_list(list);
    for a in &addrs {
        if let Err(e) = split_host_port(a) {
            return Err(format!("--peers: invalid address {a:?}: {e}"));
        }
    }
    Ok(Static::new(addrs))
}

#[cfg(test)]
#[path = "cmd/main_test.rs"]
mod main_test;

#[cfg(all(test, unix))]
#[path = "cmd/local_test.rs"]
mod local_test;
