use super::{
    session::block_on,
    stream::{AuthenticatedStream, Stream},
};
use crate::Error;

pub struct Listener {
    inner: crate::webtransport::Listener,
}

impl Listener {
    pub fn bind(router: &super::router::Router, addr: std::net::SocketAddr) -> Result<Self, Error> {
        super::session::server_block_on(crate::webtransport::Listener::bind(router.as_async().clone(), addr))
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
