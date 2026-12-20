//! Protocol for the links between routers in one xconn cluster. It has no I/O: callers own the
//! sockets and timers and pass bytes and the current time in.
pub mod handshake;
pub mod liveness;
pub mod wire;
