//! Sans-I/O WAMP protocol components for clients and routers.
//!
//! This crate owns message validation, codecs, authentication, and routing state.
//! The host application owns network I/O, scheduling, and connection lifetimes.
//!
//! With `alloc` instead of `std`, the CBOR client builds without the standard library.
#![cfg_attr(not(any(feature = "std", test)), no_std)]

#[cfg(not(any(feature = "std", feature = "alloc")))]
compile_error!("enable the std or alloc feature");

extern crate alloc;

// std takes precedence, leaving the alloc-only dependencies unused when both features are enabled.
#[cfg(all(feature = "alloc", feature = "std"))]
use {hashbrown as _, spin as _};

#[cfg(feature = "router")]
pub mod acceptor;
pub mod authenticators;
#[cfg(feature = "router")]
pub mod broker;
#[cfg(feature = "router")]
pub mod dealer;
pub mod guard;
#[cfg(feature = "std")]
pub mod history;
pub mod idgen;
pub mod joiner;
pub mod messages;
pub mod options;
#[cfg(feature = "router")]
pub mod routing;
pub mod serializers;
pub mod transports;
pub mod types;
pub mod uris;

mod roles;
mod sync;

/// The map that holds WAMP dictionaries, `hashbrown::HashMap` without the `std` feature.
#[cfg(not(feature = "std"))]
pub use hashbrown::HashMap;
/// The map that holds WAMP dictionaries, `std::collections::HashMap` with the `std` feature.
#[cfg(feature = "std")]
pub use std::collections::HashMap;
