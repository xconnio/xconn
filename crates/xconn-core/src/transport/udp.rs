//! Large UDP buffers reduce packet loss under load on QUIC connections.
use std::{io, net::SocketAddr};

pub(crate) const BUFFER: usize = 4 << 20;
const MIN_BUFFER: usize = 256 << 10;

/// Flow-control windows for relaying: quinn's 1.25 MB stream window caps a stream at 60 MB/s over a 20 ms round trip.
pub fn transport_config() -> quinn::TransportConfig {
    let mut config = quinn::TransportConfig::default();
    config
        .stream_receive_window(quinn::VarInt::from_u32(8 << 20))
        .receive_window(quinn::VarInt::from_u32(32 << 20))
        .send_window(16 << 20);
    config
}

/// Clients ping an idle connection, so it outlasts the 30-second idle timeout.
pub(crate) fn client_transport_config() -> quinn::TransportConfig {
    let mut config = transport_config();
    config.keep_alive_interval(Some(std::time::Duration::from_secs(15)));
    config
}

#[cfg(feature = "webtransport")]
pub(crate) fn socket(addr: SocketAddr) -> io::Result<std::net::UdpSocket> {
    bind(addr, true)
}

/// Only clients go dual-stack: listeners on `0.0.0.0` and `[::]` must be able to share a port.
fn bind(addr: SocketAddr, dual_stack: bool) -> io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    if dual_stack && addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    // BSDs reject a size above their limit instead of capping it.
    let mut size = BUFFER;
    while socket.set_recv_buffer_size(size).is_err() && size > MIN_BUFFER {
        size /= 2;
    }
    let mut size = BUFFER;
    while socket.set_send_buffer_size(size).is_err() && size > MIN_BUFFER {
        size /= 2;
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

pub(crate) fn endpoint(addr: SocketAddr, server: Option<quinn::ServerConfig>) -> io::Result<quinn::Endpoint> {
    let socket = bind(addr, server.is_none())?;
    if server.is_some() {
        for (name, size, limit) in capped(&socket) {
            tracing::warn!(
                "UDP {name} buffer is {size} bytes, less than the {BUFFER} requested; raise {limit} to avoid packet loss under load"
            );
        }
    }
    let runtime = quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime found"))?;
    quinn::Endpoint::new(quinn::EndpointConfig::default(), server, socket, runtime)
}

fn capped(socket: &std::net::UdpSocket) -> Vec<(&'static str, usize, &'static str)> {
    let socket = socket2::SockRef::from(socket);
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let (receive, send, reported) = ("net.core.rmem_max", "net.core.wmem_max", 2);
    #[cfg(target_os = "macos")]
    let (receive, send, reported) = ("kern.ipc.maxsockbuf", "kern.ipc.maxsockbuf", 1);
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    let (receive, send, reported) = ("the OS socket buffer limit", "the OS socket buffer limit", 1);
    [
        ("receive", socket.recv_buffer_size(), receive),
        ("send", socket.send_buffer_size(), send),
    ]
    .into_iter()
    // Linux reports double the size it granted.
    .filter_map(|(name, size, limit)| Some((name, size.ok()? / reported, limit)))
    .filter(|&(_, size, _)| size < BUFFER)
    .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    fn ipv6_client_sockets_also_reach_ipv4() {
        let Ok(socket) = super::bind("[::]:0".parse().unwrap(), true) else {
            return;
        };
        assert!(!socket2::SockRef::from(&socket).only_v6().unwrap());
    }

    #[test]
    fn small_buffers_are_reported() {
        let socket = super::bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let reference = socket2::SockRef::from(&socket);
        reference.set_recv_buffer_size(4096).unwrap();
        reference.set_send_buffer_size(4096).unwrap();
        let capped: Vec<_> = super::capped(&socket).into_iter().map(|(name, _, _)| name).collect();
        assert_eq!(capped, ["receive", "send"]);
    }
}
