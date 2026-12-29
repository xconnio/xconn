use crate::common::types::{Codec, Error, Serializer};
use crate::joiner::{WebSocketJoiner, join};
use crate::session::Session;
use std::time::Duration;

use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use wampproto::authenticators::authenticator::ClientAuthenticator;
use wampproto::authenticators::cryptosign::CryptoSignAuthenticator;
use wampproto::authenticators::ticket::TicketAuthenticator;
use wampproto::authenticators::wampcra::WAMPCRAAuthenticator;

const DEFAULT_SERIALIZER: Codec = Codec::MsgPack;

/// How long a connect waits for another one dialing the same URL, so a stalled dial does not
/// use up every waiter's timeout.
const DIAL_WAIT: Duration = Duration::from_secs(5);

/// Shared secure connections for one network and TLS configuration.
/// Drop all clones to retire the pool. Active sessions retain their own streams.
#[derive(Clone, Default)]
pub struct TransportPool {
    tls: Option<std::sync::Arc<rustls::ClientConfig>>,
    #[cfg(any(feature = "quic", feature = "yamux"))]
    connections: std::sync::Arc<crate::transport::reuse::Connections>,
}

type Authenticator = Box<dyn ClientAuthenticator + Send + Sync>;

pub struct Client {
    pool: Option<TransportPool>,
    serializer: Box<dyn Serializer>,
    authenticator: Authenticator,
    tls: Option<rustls::ClientConfig>,
    certificate_hashes: Option<Vec<[u8; 32]>>,
}

impl Client {
    pub fn new(serializer: Box<dyn Serializer>, authenticator: Authenticator) -> Self {
        Self {
            serializer,
            authenticator,
            tls: None,
            pool: None,
            certificate_hashes: None,
        }
    }

    /// Use this client's WAMP settings on a transport that handles its own connection security.
    #[cfg(feature = "services")]
    pub fn into_peer_settings(self) -> Result<(Box<dyn Serializer>, Authenticator), Error> {
        if self.tls.is_some() || self.certificate_hashes.is_some() || self.pool.is_some() {
            return Err(Error::new(
                "TLS settings and transport pools cannot be applied to peer connections",
            ));
        }
        Ok((self.serializer, self.authenticator))
    }

    /// Create a pool using only this client's TLS settings. WAMP credentials stay per session.
    pub fn into_transport_pool(self) -> Result<TransportPool, Error> {
        if self.pool.is_some() || self.certificate_hashes.is_some() {
            return Err(Error::new("expected TLS settings for a new transport pool"));
        }
        Ok(TransportPool {
            tls: self.tls.map(std::sync::Arc::new),
            ..Default::default()
        })
    }

    /// Reuse secure multiplexed connections. Configure trust on the pool.
    pub fn with_transport_pool(mut self, pool: &TransportPool) -> Self {
        self.pool = Some(pool.clone());
        self
    }

    /// Use this configuration for TLS and reject plaintext URLs. Without it,
    /// clients trust the system's certificate authorities, and `xconn://`, `quic://`, `https://`
    /// and `yamuxs://` also trust any certificate from a loopback host.
    pub fn with_tls(mut self, tls: rustls::ClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Trust only the leaf certificate with this SHA-256 digest of its DER bytes.
    /// This replaces CA, hostname and validity checks, including on loopback and TCP fallback.
    /// Fails if a TLS configuration is already set.
    pub fn with_certificate_fingerprint(self, fingerprint: [u8; 32]) -> Result<Self, Error> {
        self.require_no_tls()?;
        Ok(self.with_tls(crate::common::tls::certificate_config(Some(fingerprint))?))
    }

    /// Trust only these DER root certificates, retaining hostname and validity checks.
    /// Fails if a TLS configuration is already set.
    pub fn with_root_certificates(self, certificates: impl IntoIterator<Item = Vec<u8>>) -> Result<Self, Error> {
        self.require_no_tls()?;
        let mut roots = rustls::RootCertStore::empty();
        for certificate in certificates {
            roots
                .add(certificate.into())
                .map_err(|e| Error::new(format!("invalid root certificate: {e}")))?;
        }
        if roots.is_empty() {
            return Err(Error::new("provide at least one root certificate"));
        }
        let tls =
            rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|e| Error::new(e.to_string()))?
                .with_root_certificates(roots)
                .with_no_client_auth();
        Ok(self.with_tls(tls))
    }

    fn require_no_tls(&self) -> Result<(), Error> {
        if self.tls.is_some() {
            return Err(Error::new("choose only one certificate trust method"));
        }
        Ok(())
    }

    /// Trust an `https://` WebTransport server by the SHA-256 hash of its certificate, as browsers
    /// do with `serverCertificateHashes`. The certificate must be ECDSA P-256 and valid for at
    /// most two weeks. Supply at least one hash and omit `with_tls`.
    pub fn with_certificate_hashes(mut self, hashes: impl IntoIterator<Item = [u8; 32]>) -> Self {
        self.certificate_hashes = Some(hashes.into_iter().collect());
        self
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
            Some(timeout) => {
                // Leave a waiter time for its own dial.
                let dial_wait = DIAL_WAIT.min(timeout / 2);
                tokio::time::timeout(timeout, self.connect_inner(uri, realm, dial_wait))
                    .await
                    .map_err(|_| Error::new("connection handshake timeout"))?
            }
            None => self.connect_inner(uri, realm, DIAL_WAIT).await,
        }
    }

    async fn connect_inner(
        self,
        uri: &str,
        realm: &str,
        #[cfg_attr(not(any(feature = "quic", feature = "yamux")), allow(unused_variables))] dial_wait: Duration,
    ) -> Result<Session, Error> {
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
        let Self {
            serializer,
            authenticator,
            mut tls,
            pool,
            certificate_hashes,
        } = self;
        if let Some(pool) = &pool {
            if tls.is_some() || certificate_hashes.is_some() {
                return Err(Error::new("configure TLS on the transport pool"));
            }
            tls = pool.tls.as_deref().cloned();
        }
        if let Some(hashes) = &certificate_hashes {
            if hashes.is_empty() {
                return Err(Error::new("provide at least one WebTransport certificate hash"));
            }
            if tls.is_some() {
                return Err(Error::new("choose either a TLS configuration or certificate hashes"));
            }
            if !uri.starts_with("https://") {
                return Err(Error::new("certificate hashes need an https:// WebTransport URL"));
            }
        }
        if tls.is_some()
            && !matches!(
                uri.split_once("://"),
                Some(("xconn" | "quic" | "https" | "yamuxs" | "wss" | "rss", _))
            )
        {
            return Err(Error::new("a TLS configuration requires a secure router URL"));
        }
        #[cfg(any(feature = "quic", feature = "yamux"))]
        let slot = if let Some(pool) = pool
            .as_ref()
            .filter(|_| uri.starts_with("xconn://") || uri.starts_with("quic://") || uri.starts_with("yamuxs://"))
        {
            loop {
                let mut slot = pool.connections.lock(uri, dial_wait).await;
                let Some(connection) = slot.clone().filter(|c| !c.closed()) else {
                    *slot = None;
                    break Some(slot);
                };
                drop(slot);
                let result = match connection.clone().handshake(serializer.codec()).await {
                    Ok(handshake) => {
                        handshake
                            .join(realm, serializer.clone(), authenticator.clone_box())
                            .await
                    }
                    Err(error) => Err(error),
                };
                // Something that isn't a WAMP router took the TCP connection. Only a new dial can use QUIC.
                if result.is_err() && uri.starts_with("xconn://") && connection.failed_unanswered() {
                    continue;
                }
                return result;
            }
        } else {
            None
        };
        if uri.starts_with("xconn://") {
            #[cfg(all(feature = "quic", feature = "yamux"))]
            return crate::transport::auto::connect_uri(uri, realm, serializer, authenticator, tls, slot).await;
            #[cfg(not(all(feature = "quic", feature = "yamux")))]
            return Err(Error::new("xconn:// URLs need the quic and yamux features"));
        }
        #[cfg(feature = "quic")]
        if uri.starts_with("quic://") {
            return super::quic::connect_uri(uri, realm, serializer, authenticator, tls, slot).await;
        }
        #[cfg(feature = "webtransport")]
        if uri.starts_with("https://") {
            return super::webtransport::connect_uri(uri, realm, serializer, authenticator, tls, certificate_hashes)
                .await;
        }
        #[cfg(feature = "yamux")]
        if uri.starts_with("unix+yamux://") || uri.starts_with("yamux://") || uri.starts_with("yamuxs://") {
            return super::yamux::connect_uri(uri, realm, serializer, authenticator, tls, slot).await;
        }
        let (peer, details, transport) =
            if uri.starts_with("ws://") || uri.starts_with("wss://") || uri.starts_with("unix+ws://") {
                let joiner = WebSocketJoiner::new(serializer.clone(), authenticator);
                let (peer, details) = match tls {
                    Some(tls) => joiner.join_with_tls(uri, realm, tls).await?,
                    None => joiner.join(uri, realm).await?,
                };
                (peer, details, "websocket")
            } else if uri.starts_with("rs://")
                || uri.starts_with("rss://")
                || uri.starts_with("unix://")
                || uri.starts_with("unix+rs://")
                || uri.starts_with("tcp://")
            {
                let peer = crate::rawsocket::connect_rawsocket_with_tls(uri, serializer.clone(), tls)
                    .await
                    .map_err(|e| Error::new(format!("failed to connect: {e}")))?;
                let (peer, details) = join(peer, realm, serializer.clone(), authenticator).await?;
                (peer, details, "rawsocket")
            } else {
                return Err(Error::new("Invalid URI scheme"));
            };

        Ok(Session::new(details, peer, serializer).with_transport(transport))
    }
}

impl Default for Client {
    fn default() -> Self {
        Self {
            serializer: Box::new(DEFAULT_SERIALIZER),
            authenticator: Box::new(AnonymousAuthenticator::new("", Default::default())),
            tls: None,
            pool: None,
            certificate_hashes: None,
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
