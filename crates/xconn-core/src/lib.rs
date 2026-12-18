//! WAMP client and router runtime built on the sans-I/O `wampproto` engine.
//!
//! The async client API lives at the crate root. Enable the `router` feature for
//! the embedded router and its listeners, and the `sync` feature for blocking
//! APIs in the `sync` module. Optional features enable the QUIC, WebTransport and
//! yamux transports, RPC byte streams, and connectivity services.
pub mod client;
pub mod joiner;
pub mod peer;
pub mod session;
mod transport;
pub mod types;
pub use transport::*;

pub use types::{EventFn, RegisterFn};

#[cfg(feature = "router")]
mod guard;
#[cfg(feature = "router")]
mod probe;
#[cfg(feature = "router")]
pub mod router;
#[cfg(feature = "router")]
pub mod server;

#[cfg(feature = "router")]
pub mod management;

pub mod call;
pub mod requests;

#[cfg(feature = "services")]
pub mod services;

#[cfg(all(feature = "rpc-streams", any(feature = "router", feature = "services")))]
mod rpc_streams;
#[cfg(feature = "rpc-streams")]
mod stream_ids;

pub use client::Client;
#[cfg(feature = "router")]
pub use router::Router;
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

// A Cargo feature cannot require two others, so these dependencies come with one feature
// and are only used together with another.
#[cfg(all(feature = "router", not(any(feature = "quic", feature = "webtransport"))))]
use rcgen as _;
#[cfg(all(feature = "services", not(any(feature = "router", feature = "rpc-streams"))))]
use tracing as _;
