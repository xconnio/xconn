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
