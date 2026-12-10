//! Kubernetes headless Service DNS peer discovery.

use std::io;
#[cfg(test)]
use std::net::SocketAddr;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::time::SystemTime;

use hickory_resolver::TokioResolver;
#[cfg(test)]
use hickory_resolver::config::ResolveHosts;
use hickory_resolver::config::{LookupIpStrategy, NameServerConfig, ResolverConfig, ResolverOpts};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::system_conf::read_system_conf;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::{BoxFuture, Discoverer, Error, Peer, join_host_port};

/// Abstraction over DNS host resolution for [`K8sDns`] testability.
pub(super) trait HostLookuper: Send + Sync {
    /// Resolves `host` to IP address strings.
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>>;
}

struct CachedResolver {
    resolv_mtime: Option<SystemTime>,
    resolver: Arc<TokioResolver>,
}

/// Pure-Rust DNS resolver configured from `/etc/resolv.conf`.
///
/// Uses `hickory-resolver` instead of `getaddrinfo` (musl caps responses at 48
/// addresses), caches the resolver instance, disables internal DNS caching so
/// pod IP changes are observed immediately, and runs blocking `/etc/resolv.conf`
/// reads on Tokio's blocking pool.
pub(super) struct SystemResolver {
    /// Fixed config for tests; `None` reads `/etc/resolv.conf` with mtime tracking.
    config: Option<(ResolverConfig, ResolverOpts)>,
    cached: Mutex<Option<CachedResolver>>,
}

impl SystemResolver {
    fn new() -> SystemResolver {
        SystemResolver {
            config: None,
            cached: Mutex::new(None),
        }
    }

    /// Creates a resolver querying only `addr` (UDP with TCP fallback), skipping `/etc/hosts`.
    #[cfg(test)]
    pub(super) fn with_nameserver(addr: SocketAddr) -> SystemResolver {
        let mut ns = NameServerConfig::udp_and_tcp(addr.ip());
        for c in &mut ns.connections {
            c.port = addr.port();
        }
        let mut opts = ResolverOpts::default();
        opts.use_hosts_file = ResolveHosts::Never;
        SystemResolver {
            config: Some((ResolverConfig::from_name_servers(vec![ns]), opts)),
            cached: Mutex::new(None),
        }
    }

    fn build_resolver(config: ResolverConfig, mut opts: ResolverOpts) -> io::Result<TokioResolver> {
        opts.edns0 = true;
        opts.ip_strategy = LookupIpStrategy::Ipv4AndIpv6;
        // Disable internal caching so every discovery round sees fresh pod IPs.
        opts.cache_size = 0;
        TokioResolver::builder_with_config(config, TokioRuntimeProvider::default())
            .with_options(opts)
            .build()
            .map_err(io::Error::other)
    }

    async fn resolver(&self) -> io::Result<Arc<TokioResolver>> {
        let mut guard = self.cached.lock().await;
        if let Some((config, opts)) = &self.config {
            if let Some(c) = guard.as_ref() {
                return Ok(Arc::clone(&c.resolver));
            }
            let r = Arc::new(Self::build_resolver(config.clone(), opts.clone())?);
            *guard = Some(CachedResolver {
                resolv_mtime: None,
                resolver: Arc::clone(&r),
            });
            return Ok(r);
        }

        let prev_mtime = guard.as_ref().and_then(|c| c.resolv_mtime);
        let have_cached = guard.is_some();
        let loaded = tokio::task::spawn_blocking(move || {
            let mtime = std::fs::metadata("/etc/resolv.conf")
                .and_then(|m| m.modified())
                .ok();
            if have_cached && mtime == prev_mtime {
                return (mtime, None);
            }
            let conf = read_system_conf().unwrap_or_else(|_| {
                let ns = [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()]
                    .map(NameServerConfig::udp_and_tcp);
                (
                    ResolverConfig::from_name_servers(ns.into()),
                    ResolverOpts::default(),
                )
            });
            (mtime, Some(conf))
        })
        .await
        .map_err(io::Error::other)?;

        match loaded {
            (_, None) => Ok(Arc::clone(
                &guard.as_ref().expect("cached resolver").resolver,
            )),
            (mtime, Some((config, opts))) => {
                let r = Arc::new(Self::build_resolver(config, opts)?);
                *guard = Some(CachedResolver {
                    resolv_mtime: mtime,
                    resolver: Arc::clone(&r),
                });
                Ok(r)
            }
        }
    }
}

impl HostLookuper for SystemResolver {
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        Box::pin(async move {
            let resolver = self.resolver().await?;
            let ips = resolver.lookup_ip(host).await.map_err(io::Error::other)?;
            Ok(ips.iter().map(|ip| ip.to_string()).collect())
        })
    }
}

/// Discovers peers via A/AAAA lookups against a Kubernetes headless Service DNS name.
pub struct K8sDns {
    resolver: Box<dyn HostLookuper>,
    service: String,
    port: i64,
}

impl K8sDns {
    /// Creates a discoverer resolving `service` and pairing each IP with `port`.
    pub fn new(service: impl Into<String>, port: i64) -> K8sDns {
        K8sDns::with_resolver(Box::new(SystemResolver::new()), service, port)
    }

    pub(super) fn with_resolver(
        resolver: Box<dyn HostLookuper>,
        service: impl Into<String>,
        port: i64,
    ) -> K8sDns {
        K8sDns {
            resolver,
            service: service.into(),
            port,
        }
    }
}

impl Discoverer for K8sDns {
    fn peers<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<Peer>, Error>> {
        Box::pin(async move {
            let ips = tokio::select! {
                r = self.resolver.lookup_host(&self.service) => r
                    .map_err(|e| Error::new(format!("k8s discovery: lookup {}: {e}", self.service)))?,
                () = cancel.cancelled() => {
                    return Err(Error::canceled(format!(
                        "k8s discovery: lookup {}: context canceled",
                        self.service
                    )));
                }
            };
            Ok(ips
                .iter()
                .map(|ip| Peer::new(join_host_port(ip, self.port)))
                .collect())
        })
    }
}
