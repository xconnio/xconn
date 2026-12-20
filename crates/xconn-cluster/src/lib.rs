//! Protocol for the links between routers in one xconn cluster. It has no I/O: callers own the
//! sockets and pass bytes in and out.
pub mod wire;
