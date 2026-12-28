use crate::common::types::{Error, Serializer};
use crate::sync::session::Session;

use wampproto::authenticators::authenticator::ClientAuthenticator;

#[derive(Default)]
pub struct Client(crate::client::Client);

impl Client {
    pub fn new(serializer: Box<dyn Serializer>, authenticator: Box<dyn ClientAuthenticator + Send + Sync>) -> Self {
        Self(crate::client::Client::new(serializer, authenticator))
    }

    /// See [`crate::client::Client::with_tls`].
    pub fn with_tls(self, tls: rustls::ClientConfig) -> Self {
        Self(self.0.with_tls(tls))
    }

    /// See [`crate::client::Client::with_certificate_fingerprint`].
    pub fn with_certificate_fingerprint(self, fingerprint: [u8; 32]) -> Result<Self, Error> {
        self.0.with_certificate_fingerprint(fingerprint).map(Self)
    }

    /// See [`crate::client::Client::with_root_certificates`].
    pub fn with_root_certificates(self, certificates: impl IntoIterator<Item = Vec<u8>>) -> Result<Self, Error> {
        self.0.with_root_certificates(certificates).map(Self)
    }

    /// See [`crate::client::Client::with_certificate_hashes`].
    pub fn with_certificate_hashes(self, hashes: impl IntoIterator<Item = [u8; 32]>) -> Self {
        Self(self.0.with_certificate_hashes(hashes))
    }

    pub fn into_transport_pool(self) -> Result<crate::TransportPool, Error> {
        self.0.into_transport_pool()
    }
    pub fn with_transport_pool(self, pool: &crate::TransportPool) -> Self {
        Self(self.0.with_transport_pool(pool))
    }

    pub fn connect(self, uri: &str, realm: &str) -> Result<Session, Error> {
        super::session::block_on(self.0.connect(uri, realm)).map(Session::from_async)
    }
}

pub fn connect_anonymous(uri: &str, realm: &str) -> Result<Session, Error> {
    let client = Client::default();
    client.connect(uri, realm)
}

pub fn connect_ticket(uri: &str, realm: &str, authid: &str, ticket: &str) -> Result<Session, Error> {
    super::session::block_on(crate::client::connect_ticket(uri, realm, authid, ticket)).map(Session::from_async)
}

pub fn connect_wampcra(uri: &str, realm: &str, authid: &str, secret: &str) -> Result<Session, Error> {
    super::session::block_on(crate::client::connect_wampcra(uri, realm, authid, secret)).map(Session::from_async)
}

pub fn connect_cryptosign(uri: &str, realm: &str, authid: &str, private_key_hex: &str) -> Result<Session, Error> {
    super::session::block_on(crate::client::connect_cryptosign(uri, realm, authid, private_key_hex))
        .map(Session::from_async)
}
