//! Port of `k8s.go`: peers from a headless Service's DNS name.

use std::io;

use tokio_util::sync::CancellationToken;

use super::{BoxFuture, Discoverer, Error, Peer, join_host_port};

/// The host lookup K8sDns uses, as a trait so tests can substitute a fake without a real DNS
/// server (Go `hostLookuper`).
pub(super) trait HostLookuper: Send + Sync {
    /// The addresses `host` resolves to, as IP strings.
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>>;
}

/// The system resolver (Go `net.DefaultResolver`).
struct SystemResolver;

impl HostLookuper for SystemResolver {
    fn lookup_host<'a>(&'a self, host: &'a str) -> BoxFuture<'a, io::Result<Vec<String>>> {
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host, 0u16)).await?;
            Ok(addrs.map(|a| a.ip().to_string()).collect())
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
        K8sDns::with_resolver(Box::new(SystemResolver), service, port)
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
