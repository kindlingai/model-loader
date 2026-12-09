//! `TCP_USER_TIMEOUT` on peer connections. Port of `usertimeout_linux.go`
//! and `usertimeout_other.go`.

use std::time::Duration;

/// Bounds how long data sent to a peer, a keepalive probe included, may go
/// unacknowledged before the connection is dropped (see
/// [`set_user_timeout`]). Within a LAN an ack takes well under a second.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) const PEER_USER_TIMEOUT: Duration = Duration::from_secs(30);

/// Sets `TCP_USER_TIMEOUT` to [`PEER_USER_TIMEOUT`] on every connection the
/// client makes: data, or a keepalive probe, left unacknowledged that long
/// drops the connection.
#[cfg(target_os = "linux")]
pub(crate) fn set_user_timeout(b: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    b.tcp_user_timeout(PEER_USER_TIMEOUT)
}

/// Does nothing here: `TCP_USER_TIMEOUT` is Linux's. Keepalive still finds
/// a peer that went away while a read waits on it.
#[cfg(not(target_os = "linux"))]
pub(crate) fn set_user_timeout(b: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    b
}
