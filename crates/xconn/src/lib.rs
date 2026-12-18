#![doc = include_str!("../README.md")]

//! WAMP client and router runtime built on the sans-I/O `wampproto` engine.
//!
//! The async API (enabled by default) lives at the crate root. Enable the `sync`
//! feature for blocking APIs in the `sync` module. Optional features enable the
//! QUIC, WebTransport and yamux transports, RPC byte streams, and connectivity
//! services.
#[cfg(feature = "async")]
pub mod client;
#[cfg(feature = "async")]
pub mod joiner;
#[cfg(feature = "async")]
pub mod peer;
#[cfg(feature = "async")]
pub mod rawsocket;
#[cfg(feature = "async")]
pub mod session;
#[cfg(feature = "async")]
pub mod types;
#[cfg(feature = "async")]
pub mod websocket;

#[cfg(feature = "async")]
pub use types::{EventFn, RegisterFn};

#[cfg(feature = "async")]
mod guard;
#[cfg(feature = "async")]
mod probe;
#[cfg(feature = "async")]
pub mod router;
#[cfg(feature = "async")]
pub mod server;

#[cfg(any(feature = "quic", feature = "webtransport", feature = "yamux"))]
mod multiplex;

#[cfg(feature = "quic")]
pub mod quic;

#[cfg(feature = "webtransport")]
pub mod webtransport;

#[cfg(all(feature = "quic", feature = "webtransport"))]
pub mod quic_webtransport;

#[cfg(any(feature = "quic", feature = "webtransport"))]
mod udp;

#[cfg(feature = "async")]
pub mod management;

#[cfg(feature = "async")]
pub mod call;
#[cfg(feature = "async")]
mod ping;
#[cfg(feature = "async")]
pub mod requests;

#[cfg(feature = "services")]
pub mod services;

#[cfg(feature = "yamux")]
pub mod yamux;

#[cfg(feature = "rpc-streams")]
mod rpc_streams;
#[cfg(feature = "rpc-streams")]
mod stream_ids;

#[cfg(feature = "stun")]
pub mod stun;

#[cfg(feature = "async")]
pub use client::Client;
#[cfg(feature = "async")]
pub use router::Router;
#[cfg(feature = "async")]
pub use session::Session;

#[cfg(feature = "sync")]
pub mod sync;

mod common;

pub use common::payload::{Payload, PayloadError};
pub use common::types::*;
// Keep std::result::Result unambiguous inside the runtime.
pub(crate) use common::types::Result as RpcResult;
pub use wampproto;

#[cfg(feature = "crypto")]
pub use xconn_crypto as crypto;
