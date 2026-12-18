//! Sans-I/O WAMP protocol components for clients and routers.
//!
//! This crate owns message validation, codecs, authentication, and routing state.
//! The host application owns network I/O, scheduling, and connection lifetimes.
#[cfg(feature = "router")]
pub mod acceptor;
pub mod authenticators;
#[cfg(feature = "router")]
pub mod broker;
#[cfg(feature = "router")]
pub mod dealer;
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
