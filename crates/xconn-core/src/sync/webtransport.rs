#[cfg(feature = "router")]
use super::stream::AuthenticatedStream;
use super::{
    session::{Session, block_on},
    stream::Stream,
};
use crate::{Error, Serializer};

pub struct Connection {
    inner: crate::webtransport::Connection,
}

impl Connection {
    pub fn connect(url: &str, config: crate::webtransport::ClientConfig) -> Result<Self, crate::Error> {
        block_on(crate::webtransport::Connection::connect(url, config)).map(|inner| Self { inner })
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
    inner: crate::webtransport::Listener,
}

#[cfg(feature = "router")]
impl Listener {
    pub fn bind(router: &super::router::Router, addr: std::net::SocketAddr) -> Result<Self, Error> {
        super::session::server_block_on(crate::webtransport::Listener::bind(router.as_async().clone(), addr))
            .map(|inner| Self { inner })
    }

    pub fn local_addr(&self) -> std::net::SocketAddr {
        self.inner.local_addr
    }

    pub fn client_config(&self) -> Result<crate::webtransport::ClientConfig, Error> {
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
