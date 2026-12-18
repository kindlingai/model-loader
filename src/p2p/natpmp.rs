//! Pure-Rust RFC 6886 NAT-PMP port mapping for home networks.
//!
//! Only activated when `--p2p-port-map` is explicitly enabled; off by default
//! and off in Kubernetes and Compose deployments.

use std::net::{Ipv4Addr, SocketAddrV4, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const NATPMP_PORT: u16 = 5351;
const OP_MAP_UDP: u8 = 1;
const OP_MAP_TCP: u8 = 2;
const MAPPING_LIFETIME_SECS: u32 = 3600;
const RENEW_INTERVAL: Duration = Duration::from_secs(1800);

/// Active NAT-PMP port mapping handle; releases mappings on drop.
pub(crate) struct PortMapGuard {
    gateway: Ipv4Addr,
    port: u16,
    stop: Arc<AtomicBool>,
}

impl PortMapGuard {
    /// Starts a background renewal loop mapping TCP and UDP on `port`.
    pub(crate) fn start(port: u16) -> Option<Self> {
        if port == 0 {
            return None;
        }
        let gateway = guess_gateway()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = stop.clone();
        let _ = std::thread::Builder::new()
            .name("p2p-port-map".to_string())
            .spawn(move || {
                while !stop_bg.load(Ordering::Relaxed) {
                    let _ = send_mapping(gateway, OP_MAP_TCP, port, MAPPING_LIFETIME_SECS);
                    let _ = send_mapping(gateway, OP_MAP_UDP, port, MAPPING_LIFETIME_SECS);
                    let deadline = std::time::Instant::now() + RENEW_INTERVAL;
                    while std::time::Instant::now() < deadline && !stop_bg.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            });
        Some(PortMapGuard {
            gateway,
            port,
            stop,
        })
    }
}

impl Drop for PortMapGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = send_mapping(self.gateway, OP_MAP_TCP, self.port, 0);
        let _ = send_mapping(self.gateway, OP_MAP_UDP, self.port, 0);
    }
}

fn build_request(op: u8, port: u16, lifetime_secs: u32) -> [u8; 12] {
    let mut pkt = [0u8; 12];
    pkt[0] = 0; // RFC 6886 version 0
    pkt[1] = op;
    pkt[4..6].copy_from_slice(&port.to_be_bytes());
    pkt[6..8].copy_from_slice(&port.to_be_bytes());
    pkt[8..12].copy_from_slice(&lifetime_secs.to_be_bytes());
    pkt
}

fn send_mapping(gateway: Ipv4Addr, op: u8, port: u16, lifetime_secs: u32) -> std::io::Result<u16> {
    let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))?;
    sock.set_read_timeout(Some(Duration::from_secs(2)))?;
    sock.set_write_timeout(Some(Duration::from_secs(2)))?;
    let pkt = build_request(op, port, lifetime_secs);
    sock.send_to(&pkt, SocketAddrV4::new(gateway, NATPMP_PORT))?;
    let mut resp = [0u8; 16];
    let n = sock.recv(&mut resp)?;
    if n < 16 || resp[0] != 0 || resp[1] != (op | 0x80) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "unexpected NAT-PMP reply",
        ));
    }
    let result_code = u16::from_be_bytes([resp[2], resp[3]]);
    if result_code != 0 {
        return Err(std::io::Error::other(format!(
            "NAT-PMP error code {result_code}"
        )));
    }
    Ok(u16::from_be_bytes([resp[10], resp[11]]))
}

/// Infers the local LAN gateway (x.y.z.1) by probing outbound interface selection.
fn guess_gateway() -> Option<Ipv4Addr> {
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("192.0.2.1:80").ok()?;
    let std::net::SocketAddr::V4(local) = sock.local_addr().ok()? else {
        return None;
    };
    let octets = local.ip().octets();
    if octets[0] == 127 {
        return None;
    }
    Some(Ipv4Addr::new(octets[0], octets[1], octets[2], 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_packet_layout() {
        let pkt = build_request(OP_MAP_TCP, 6881, 3600);
        assert_eq!(pkt[0], 0);
        assert_eq!(pkt[1], OP_MAP_TCP);
        assert_eq!(u16::from_be_bytes([pkt[4], pkt[5]]), 6881);
        assert_eq!(u16::from_be_bytes([pkt[6], pkt[7]]), 6881);
        assert_eq!(u32::from_be_bytes([pkt[8], pkt[9], pkt[10], pkt[11]]), 3600);
    }
}
