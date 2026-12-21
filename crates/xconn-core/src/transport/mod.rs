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

/// Connects to the Unix socket at `path`, logging the try.
#[cfg(unix)]
pub(crate) async fn unix_connect(path: &str) -> Result<tokio::net::UnixStream, crate::Error> {
    tracing::debug!("Unix: connecting to {path}");
    tokio::net::UnixStream::connect(path).await.map_err(|e| {
        tracing::debug!("Unix: {path} failed: {e}");
        crate::Error::new(e.to_string())
    })
}
