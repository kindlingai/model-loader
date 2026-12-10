//! Port of `k8s.go`: peers from a headless Service's DNS name.

use std::io;
#[cfg(test)]
use std::net::SocketAddr;
use std::net::{Ipv4Addr, Ipv6Addr};

use hickory_resolver::TokioResolver;
#[cfg(test)]
use hickory_resolver::config::ResolveHosts;
use hickory_resolver::config::{LookupIpStrategy, NameServerConfig, ResolverConfig, ResolverOpts};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::system_conf::read_system_conf;

use tokio_util::sync::CancellationToken;

use super::{BoxFuture, Discoverer, Error, Peer, join_host_port};

/// The host lookup K8sDns uses, as a trait so tests can substitute a fake without a real DNS
/// server (Go `hostLookuper`).
pub(super) trait HostLookuper: Send + Sync {
    /// The addresses `host` resolves to, as IP strings.
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>>;
}

/// The system resolver (Go `net.DefaultResolver` with the pure-Go resolver): a DNS client
/// configured from /etc/resolv.conf. Not getaddrinfo, as musl's returns at most 48 addresses.
pub(super) struct SystemResolver {
    /// Fixed config for tests; None reads /etc/resolv.conf on every lookup.
    config: Option<(ResolverConfig, ResolverOpts)>,
}

impl SystemResolver {
    fn new() -> SystemResolver {
        SystemResolver { config: None }
    }

    /// A resolver that queries only `addr` (UDP, then TCP on truncation), skipping /etc/hosts.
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
        }
    }

    /// A fresh resolver per lookup: no cache between discovery rounds, and resolv.conf changes
    /// are picked up, as with Go.
    fn resolver(&self) -> io::Result<TokioResolver> {
        let (config, mut opts) = match &self.config {
            Some(c) => c.clone(),
            // Go falls back to localhost when resolv.conf is missing or names no server.
            None => read_system_conf().unwrap_or_else(|_| {
                let ns = [Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into()]
                    .map(NameServerConfig::udp_and_tcp);
                (
                    ResolverConfig::from_name_servers(ns.into()),
                    ResolverOpts::default(),
                )
            }),
        };
        // Go always sends EDNS0 and asks for A and AAAA.
        opts.edns0 = true;
        opts.ip_strategy = LookupIpStrategy::Ipv4AndIpv6;
        TokioResolver::builder_with_config(config, TokioRuntimeProvider::default())
            .with_options(opts)
            .build()
            .map_err(io::Error::other)
    }
}

impl HostLookuper for SystemResolver {
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        Box::pin(async move {
            let ips = self
                .resolver()?
                .lookup_ip(host)
                .await
                .map_err(io::Error::other)?;
            Ok(ips.iter().map(|ip| ip.to_string()).collect())
        })
    }
}

/// Discovers peers via a headless Service: Kubernetes answers an A/AAAA query for a headless
/// Service's DNS name with every ready pod's IP directly, with no extra API server calls needed.
pub struct K8sDns {
    resolver: Box<dyn HostLookuper>,
    service: String,
    port: i64,
}

impl K8sDns {
    /// A discoverer for a headless Service's DNS name (e.g.
    /// "model-loader-headless.default.svc.cluster.local"), combining each resolved IP with port.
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
