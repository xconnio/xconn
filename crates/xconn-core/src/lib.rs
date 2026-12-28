//! WAMP client and router runtime built on the sans-I/O `wampproto` engine.
//!
//! The async API lives at the crate root. Enable the `sync` feature for blocking
//! APIs in the `sync` module. Optional features enable the
//! QUIC, WebTransport and yamux transports, RPC byte streams, connectivity
//! services, and links between the routers of a cluster.
pub mod client;
pub mod joiner;
pub mod peer;
pub mod session;
mod transport;
pub mod types;
pub use transport::*;

pub use types::{EventFn, RegisterFn};

mod guard;
mod probe;
pub mod router;
pub mod server;

pub mod management;

pub mod call;
pub mod requests;

#[cfg(feature = "services")]
pub mod services;

#[cfg(feature = "cluster")]
pub mod cluster;

#[cfg(feature = "rpc-streams")]
mod rpc_streams;
#[cfg(feature = "rpc-streams")]
mod stream_ids;

pub use client::{Client, TransportPool};
pub use router::{Admission, Router};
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

#[cfg(test)]
#[path = "../tests/internal/multiplex.rs"]
mod multiplex_tests;
