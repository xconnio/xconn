use crate::common::types::{Codec, Error, Serializer};
use crate::sync::session::Session;

use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use wampproto::authenticators::authenticator::ClientAuthenticator;

pub struct Client {
    serializer: Box<dyn Serializer>,
    authenticator: Box<dyn ClientAuthenticator + Send + Sync>,
}

impl Client {
    pub fn new(serializer: Box<dyn Serializer>, authenticator: Box<dyn ClientAuthenticator + Send + Sync>) -> Self {
        Self {
            serializer,
            authenticator,
        }
    }

    pub fn connect(self, uri: &str, realm: &str) -> Result<Session, Error> {
        super::session::block_on(crate::client::Client::new(self.serializer, self.authenticator).connect(uri, realm))
            .map(Session::from_async)
    }
}

impl Default for Client {
    fn default() -> Self {
        Self {
            serializer: Box::new(Codec::MsgPack),
            authenticator: Box::new(AnonymousAuthenticator::new("", Default::default())),
        }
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
