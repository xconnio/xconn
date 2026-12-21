use crate::common::types::{Codec, Error, Serializer};
use crate::joiner::{RawSocketJoiner, WebSocketJoiner};
use crate::session::Session;

use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use wampproto::authenticators::authenticator::ClientAuthenticator;
use wampproto::authenticators::cryptosign::CryptoSignAuthenticator;
use wampproto::authenticators::ticket::TicketAuthenticator;
use wampproto::authenticators::wampcra::WAMPCRAAuthenticator;

const DEFAULT_SERIALIZER: Codec = Codec::MsgPack;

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

    pub async fn connect(self, uri: &str, realm: &str) -> Result<Session, Error> {
        self.connect_with_timeout(uri, realm, Some(std::time::Duration::from_secs(20)))
            .await
    }

    pub async fn connect_with_timeout(
        self,
        uri: &str,
        realm: &str,
        timeout: Option<std::time::Duration>,
    ) -> Result<Session, Error> {
        match timeout {
            Some(timeout) => tokio::time::timeout(timeout, self.connect_inner(uri, realm))
                .await
                .map_err(|_| Error::new("connection handshake timeout"))?,
            None => self.connect_inner(uri, realm).await,
        }
    }

    async fn connect_inner(self, uri: &str, realm: &str) -> Result<Session, Error> {
        // An address without a scheme, such as localhost:8080, is an xconn:// URL.
        let with_scheme;
        let uri = if uri.contains("://") {
            uri
        } else {
            if !uri.starts_with('[') && uri.matches(':').count() > 1 {
                return Err(Error::new(format!(
                    "put an IPv6 address in brackets, as in [::1]:8080: {uri}"
                )));
            }
            with_scheme = format!("xconn://{uri}");
            &with_scheme
        };
        if uri.starts_with("xconn://") {
            #[cfg(all(feature = "quic", feature = "yamux"))]
            return crate::transport::auto::connect_uri(uri, realm, self.serializer, self.authenticator).await;
            #[cfg(not(all(feature = "quic", feature = "yamux")))]
            return Err(Error::new("xconn:// URLs need the quic and yamux features"));
        }
        #[cfg(feature = "quic")]
        if uri.starts_with("quic://") {
            return super::quic::connect_uri(uri, realm, self.serializer, self.authenticator).await;
        }
        #[cfg(feature = "webtransport")]
        if uri.starts_with("https://") {
            return super::webtransport::connect_uri(uri, realm, self.serializer, self.authenticator).await;
        }
        #[cfg(feature = "yamux")]
        if uri.starts_with("unix+yamux://") || uri.starts_with("yamux://") || uri.starts_with("yamuxs://") {
            return super::yamux::connect_uri(uri, realm, self.serializer, self.authenticator).await;
        }
        let (peer, details) = if uri.starts_with("ws://") || uri.starts_with("wss://") || uri.starts_with("unix+ws://")
        {
            WebSocketJoiner::new(self.serializer.clone(), self.authenticator)
                .join(uri, realm)
                .await?
        } else if uri.starts_with("rs://")
            || uri.starts_with("unix://")
            || uri.starts_with("unix+rs://")
            || uri.starts_with("tcp://")
        {
            RawSocketJoiner::new(self.serializer.clone(), self.authenticator)
                .join(uri, realm)
                .await?
        } else {
            return Err(Error::new("Invalid URI scheme"));
        };

        Ok(Session::new(details, peer, self.serializer))
    }
}

impl Default for Client {
    fn default() -> Self {
        Self {
            serializer: Box::new(DEFAULT_SERIALIZER),
            authenticator: Box::new(AnonymousAuthenticator::new("", Default::default())),
        }
    }
}

pub async fn connect_anonymous(uri: &str, realm: &str) -> Result<Session, Error> {
    let client = Client::default();
    client.connect(uri, realm).await
}

pub async fn connect_ticket(uri: &str, realm: &str, authid: &str, ticket: &str) -> Result<Session, Error> {
    let serializer = Box::new(DEFAULT_SERIALIZER);
    let authenticator = Box::new(TicketAuthenticator::new(authid, ticket, Default::default()));

    let client = Client::new(serializer, authenticator);
    client.connect(uri, realm).await
}

pub async fn connect_wampcra(uri: &str, realm: &str, authid: &str, secret: &str) -> Result<Session, Error> {
    let serializer = Box::new(DEFAULT_SERIALIZER);
    let authenticator = Box::new(WAMPCRAAuthenticator::new(authid, secret, Default::default()));

    let client = Client::new(serializer, authenticator);
    client.connect(uri, realm).await
}

pub async fn connect_cryptosign(uri: &str, realm: &str, authid: &str, private_key_hex: &str) -> Result<Session, Error> {
    let serializer = Box::new(DEFAULT_SERIALIZER);
    let authenticator = CryptoSignAuthenticator::try_new(authid, private_key_hex, Default::default())
        .map_err(|e| Error::new(e.to_string()))?;

    let client = Client::new(serializer, Box::new(authenticator));
    client.connect(uri, realm).await
}
