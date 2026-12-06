#![doc = include_str!("../README.md")]

//! WAMP client and router runtime built on the sans-I/O `wampproto` engine.
//!
//! The `async_` module is enabled by default. Enable the `sync` feature for
//! blocking APIs. Optional features enable the QUIC, WebTransport and yamux
//! transports, RPC byte streams, and connectivity services.
#[cfg(feature = "async")]
pub mod async_;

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
