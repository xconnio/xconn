#[cfg(feature = "router")]
use super::stream::AuthenticatedStream;
use super::{
    session::{Session, block_on},
    stream::Stream,
};
use crate::{Error, Serializer};

pub struct Connection {
    inner: crate::quic::Connection,
}

impl Connection {
    pub fn connect(addr: std::net::SocketAddr, name: &str, config: quinn::ClientConfig) -> Result<Self, crate::Error> {
        block_on(crate::quic::Connection::connect(addr, name, config)).map(|inner| Self { inner })
    }

    pub fn open_session(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        block_on(self.inner.open_session(realm, serializer, auth)).map(Session::from_async)
    }

    pub fn open_raw(&self) -> Result<Stream, Error> {
        block_on(self.inner.open_raw()).map(|stream| Stream(Box::new(stream)))
    }

    pub fn accept_raw(&self) -> Result<Stream, Error> {
        block_on(self.inner.accept_raw()).map(|stream| Stream(Box::new(stream)))
    }

    pub fn close(&self) {
        self.inner.close();
    }
}

#[cfg(feature = "router")]
pub struct Listener {
    inner: crate::quic::Listener,
}

#[cfg(feature = "router")]
impl Listener {
    pub fn bind(router: &super::router::Router, addr: std::net::SocketAddr) -> Result<Self, Error> {
        super::session::server_block_on(crate::quic::Listener::bind(router.as_async().clone(), addr))
            .map(|inner| Self { inner })
    }

    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.inner.local_addr
    }

    pub fn client_config(&self) -> Result<quinn::ClientConfig, crate::Error> {
        self.inner.client_config()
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
