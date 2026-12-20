//! Protocol for the links between routers in one xconn cluster. It has no I/O: callers own the
//! sockets and timers and pass bytes and the current time in.
pub mod batch;
pub mod calls;
pub mod claims;
pub mod handshake;
pub mod intern;
pub mod liveness;
pub mod members;
pub mod peer;
pub mod registry;
pub mod wire;
