mod ping;
pub mod rawsocket;
pub mod websocket;

#[cfg(any(feature = "quic", feature = "webtransport", feature = "yamux"))]
mod multiplex;
#[cfg(any(feature = "quic", feature = "webtransport"))]
mod udp;

#[cfg(all(feature = "quic", feature = "yamux"))]
pub(crate) mod auto;
#[cfg(feature = "quic")]
pub mod quic;
#[cfg(all(feature = "quic", feature = "webtransport"))]
pub mod quic_webtransport;
#[cfg(feature = "stun")]
pub mod stun;
#[cfg(feature = "webtransport")]
pub mod webtransport;
#[cfg(feature = "yamux")]
pub mod yamux;
#[cfg(feature = "yamux")]
pub(crate) mod yamux_websocket;

/// Connects to each address of `host` in turn, with Nagle off, logging each try.
pub(crate) async fn tcp_connect(host: &str, port: u16) -> Result<tokio::net::TcpStream, crate::Error> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let addresses = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| crate::Error::new(e.to_string()))?;
    let mut last = None;
    for address in addresses {
        tracing::debug!("TCP: connecting to {address}");
        match tokio::net::TcpStream::connect(address).await {
            Ok(stream) => {
                // WAMP messages are small; Nagle would hold back every pipelined request.
                stream.set_nodelay(true).map_err(|e| crate::Error::new(e.to_string()))?;
                return Ok(stream);
            }
            Err(e) => {
                tracing::debug!("TCP: {address} failed: {e}");
                last = Some(e);
            }
        }
    }
    Err(crate::Error::new(
        last.map_or_else(|| format!("{host} has no addresses"), |e| e.to_string()),
    ))
}

/// Like [`tcp_connect`], but the connection fails within about 30 seconds of losing the network
/// without being closed, as QUIC connections do.
#[cfg(feature = "yamux")]
pub(crate) async fn tcp_connect_keepalive(host: &str, port: u16) -> Result<tokio::net::TcpStream, crate::Error> {
    let stream = tcp_connect(host, port).await?;
    if let Err(error) = keep_alive(&stream) {
        tracing::debug!("TCP: could not enable keepalive: {error}");
    }
    Ok(stream)
}

/// Let the system probe an idle connection. Probes stop while sent data is unacknowledged, which
/// Linux and Android limit separately. Other systems stop retransmitting after their own limit.
#[cfg(feature = "yamux")]
fn keep_alive(stream: &tokio::net::TcpStream) -> std::io::Result<()> {
    use std::time::Duration;
    let socket = socket2::SockRef::from(stream);
    socket.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(15))
            .with_interval(Duration::from_secs(5))
            .with_retries(3),
    )?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket.set_tcp_user_timeout(Some(Duration::from_secs(30)))?;
    Ok(())
}

/// Connects to the Unix socket at `path`, logging the try.
#[cfg(unix)]
pub(crate) async fn unix_connect(path: &str) -> Result<tokio::net::UnixStream, crate::Error> {
    tracing::debug!("Unix: connecting to {path}");
    tokio::net::UnixStream::connect(path).await.map_err(|e| {
        tracing::debug!("Unix: {path} failed: {e}");
        crate::Error::new(e.to_string())
    })
}

#[cfg(all(test, feature = "yamux", target_os = "linux"))]
mod tests {
    #[tokio::test]
    async fn keepalive_connections_probe_the_peer_and_limit_unacknowledged_data() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let stream = super::tcp_connect_keepalive("127.0.0.1", port).await.unwrap();
        let socket = socket2::SockRef::from(&stream);
        let seconds = std::time::Duration::from_secs;
        assert!(socket.keepalive().unwrap());
        assert_eq!(socket.tcp_keepalive_time().unwrap(), seconds(15));
        assert_eq!(socket.tcp_keepalive_interval().unwrap(), seconds(5));
        assert_eq!(socket.tcp_keepalive_retries().unwrap(), 3);
        assert_eq!(socket.tcp_user_timeout().unwrap(), Some(seconds(30)));
    }
}

#[cfg(any(feature = "quic", feature = "yamux"))]
pub(crate) mod reuse;
