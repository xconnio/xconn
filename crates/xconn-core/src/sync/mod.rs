pub mod client;
pub mod joiner;
pub mod peer;
pub mod session;
pub mod types;
pub mod websocket;

pub use types::*;

pub mod router;

pub mod call;

pub mod requests;

#[cfg(any(feature = "quic", feature = "webtransport"))]
pub mod stream;

#[cfg(any(feature = "quic", feature = "webtransport"))]
macro_rules! blocking_listener {
    ($transport:ident) => {
        pub mod $transport {
            use super::{
                session::block_on,
                stream::{AuthenticatedStream, Stream},
            };
            use crate::Error;

            pub struct Listener {
                inner: crate::$transport::Listener,
            }

            impl Listener {
                pub fn bind(router: &super::router::Router, addr: std::net::SocketAddr) -> Result<Self, Error> {
                    super::session::server_block_on(crate::$transport::Listener::bind(router.as_async().clone(), addr))
                        .map(|inner| Self { inner })
                }

                pub fn local_addr(&self) -> std::net::SocketAddr {
                    self.inner.local_addr
                }

                pub fn accept_raw(&self) -> Option<AuthenticatedStream> {
                    block_on(self.inner.accept_raw()).map(|raw| AuthenticatedStream {
                        stream: Stream(raw.stream),
                        session: raw.session,
                    })
                }

                pub fn close(&self) {
                    self.inner.close();
                }
            }
        }
    };
}

#[cfg(feature = "quic")]
blocking_listener!(quic);
#[cfg(feature = "webtransport")]
blocking_listener!(webtransport);
