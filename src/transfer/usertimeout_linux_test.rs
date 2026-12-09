//! Port of `usertimeout_linux_test.go`.

use std::net::SocketAddr;
use std::os::fd::RawFd;

use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

use super::usertimeout::PEER_USER_TIMEOUT;
use super::*;

/// The local address of socket `fd`, if it is an IPv4 one.
fn local_v4(fd: RawFd) -> Option<SocketAddr> {
    // SAFETY: getsockname writes at most `len` bytes into `sa`.
    let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
    let r = unsafe { libc::getsockname(fd, (&raw mut sa).cast(), &mut len) };
    if r != 0 || i32::from(sa.sin_family) != libc::AF_INET {
        return None;
    }
    let ip = std::net::Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr));
    Some(SocketAddr::from((ip, u16::from_be(sa.sin_port))))
}

fn user_timeout(fd: RawFd) -> i32 {
    let mut v: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: getsockopt writes at most `len` bytes into `v`.
    let r = unsafe {
        libc::getsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            (&raw mut v).cast(),
            &mut len,
        )
    };
    assert_eq!(r, 0, "getsockopt: {}", std::io::Error::last_os_error());
    v
}

// A peer connection drops data left unacknowledged for PEER_USER_TIMEOUT,
// so a request to a peer that went away fails rather than waiting out the
// kernel's retransmissions (#58).
#[tokio::test]
async fn peer_transport_sets_user_timeout() {
    let ln = TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let addr = ln.local_addr().expect("addr").to_string();
    let req =
        tokio::spawn(async move { PeerClient::new(None).status(&Ctx::default(), &addr).await });
    let (mut conn, client) = ln.accept().await.expect("accept");
    // The request has arrived: the client set up its socket.
    let mut b = [0u8; 1];
    conn.read_exact(&mut b).await.expect("read request");
    let fd = (0..4096)
        .find(|&fd| local_v4(fd) == Some(client))
        .expect("the client's socket");
    let want = PEER_USER_TIMEOUT.as_millis() as i32;
    assert_eq!(user_timeout(fd), want, "TCP_USER_TIMEOUT ms");
    req.abort();
}
