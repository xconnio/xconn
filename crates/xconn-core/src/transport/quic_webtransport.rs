//! QUIC and WebTransport on one UDP port, told apart by the ALPN each client offers.
use super::{
    quic,
    webtransport::{self, HANDSHAKE_TIMEOUT, PendingHandshake, admit},
};
use crate::{
    Error,
    router::{ConnectionSlot, Router},
};
use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use std::{
    net::SocketAddr,
    sync::{Arc, atomic::AtomicUsize},
};
use tokio::{sync::mpsc, task::JoinHandle};
use wampproto::serializers::codec::Codec;

/// A certificate chain and its private key.
pub struct Identity {
    pub certificates: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
}

/// QUIC and WebTransport listeners sharing one endpoint.
/// `webtransport.served_certificate()` replaces the WebTransport certificate.
/// Closing either listener closes the endpoint, and so both.
pub struct Listener {
    pub quic: quic::Listener,
    pub webtransport: webtransport::Listener,
    task: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Listener {
    /// Serve QUIC clients with the `quic` identity and WebTransport clients with the
    /// `webtransport` identity, which may be the same.
    /// Empty serializer lists allow all supported serializers.
    pub async fn bind(
        router: Router,
        addr: SocketAddr,
        quic: (Identity, Vec<Codec>),
        webtransport: (Identity, Vec<Codec>),
        path: Option<String>,
    ) -> Result<Self, Error> {
        let (quic, quic_serializers) = quic;
        let (webtransport, webtransport_serializers) = webtransport;
        let quic_certificate = leaf(&quic)?;
        let webtransport_certificate = leaf(&webtransport)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let served = Arc::new(webtransport::ServedCertificate::new(
            webtransport.certificates,
            webtransport.key,
        )?);
        let identities = Arc::new(IdentityByAlpn {
            quic: certified(quic, &provider)?,
            webtransport: served.clone(),
        });
        let mut tls = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| Error::new(e.to_string()))?
            .with_no_client_auth()
            .with_cert_resolver(identities);
        tls.alpn_protocols = vec![quic::ALPN.to_vec(), webtransport::ALPN.to_vec()];
        let config = webtransport::with_limits(quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(|e| Error::new(e.to_string()))?,
        )));
        let (endpoint, port) = super::udp::listener(addr, config).map_err(|e| Error::new(e.to_string()))?;

        let (quic_connections, routed_quic) = mpsc::channel(64);
        let (webtransport_connections, routed_webtransport) = mpsc::channel(64);
        let quic = quic::Listener::with_source(
            router.clone(),
            endpoint.clone(),
            quic::Source::Routed(routed_quic, port.clone()),
            quic_certificate,
            quic_serializers,
        )?;
        let webtransport = webtransport::Listener::with_source(
            router.clone(),
            endpoint.clone(),
            webtransport::Source::Routed(routed_webtransport, port),
            webtransport_certificate,
            Some(served),
            path,
            webtransport_serializers,
        )?;
        let task = tokio::spawn(route(router, endpoint, quic_connections, webtransport_connections));
        Ok(Self {
            quic,
            webtransport,
            task,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.quic.local_addr
    }

    pub fn close(&self) {
        self.quic.close();
        self.webtransport.close();
        self.task.abort();
    }
}

/// Hands each connection to the listener for the protocol its client negotiated.
/// A QUIC connection is routed once its handshake completes; a WebTransport one
/// carries its pending-handshake count on to the WebTransport listener.
async fn route(
    router: Router,
    endpoint: quinn::Endpoint,
    quic: mpsc::Sender<(quinn::Connection, ConnectionSlot)>,
    webtransport: mpsc::Sender<(quinn::Connecting, PendingHandshake, ConnectionSlot)>,
) {
    let pending = Arc::new(AtomicUsize::new(0));
    let mut handlers = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            incoming = super::udp::accept(&endpoint, &router) => {
                let Some((incoming, slot)) = incoming else { break };
                let Some((incoming, handshake)) = admit(&endpoint, incoming, &pending) else { continue };
                let Ok(mut connecting) = incoming.accept() else { continue };
                let quic = quic.clone();
                let webtransport = webtransport.clone();
                handlers.spawn(async move {
                    let deadline = tokio::time::Instant::now() + HANDSHAKE_TIMEOUT;
                    let Ok(Ok(data)) = tokio::time::timeout_at(deadline, connecting.handshake_data()).await else {
                        return;
                    };
                    let protocol = data
                        .downcast::<quinn::crypto::rustls::HandshakeData>()
                        .ok()
                        .and_then(|data| data.protocol);
                    match protocol.as_deref() {
                        Some(quic::ALPN) => {
                            let Ok(Ok(connection)) = tokio::time::timeout_at(deadline, connecting).await else {
                                return;
                            };
                            drop(handshake);
                            let _ = quic.send((connection, slot)).await;
                        }
                        Some(webtransport::ALPN) => {
                            let _ = webtransport.send((connecting, handshake, slot)).await;
                        }
                        _ => {}
                    }
                });
            }
            Some(_) = handlers.join_next(), if !handlers.is_empty() => {}
        }
    }
}

fn leaf(identity: &Identity) -> Result<Vec<u8>, Error> {
    Ok(identity
        .certificates
        .first()
        .ok_or_else(|| Error::new("empty certificate chain"))?
        .to_vec())
}

fn certified(identity: Identity, provider: &CryptoProvider) -> Result<Arc<CertifiedKey>, Error> {
    CertifiedKey::from_der(identity.certificates, identity.key, provider)
        .map(Arc::new)
        .map_err(|e| Error::new(e.to_string()))
}

/// Presents the QUIC identity to clients offering the QUIC ALPN, and the
/// WebTransport identity to everyone else.
#[derive(Debug)]
struct IdentityByAlpn {
    quic: Arc<CertifiedKey>,
    webtransport: Arc<webtransport::ServedCertificate>,
}

impl ResolvesServerCert for IdentityByAlpn {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let quic = hello
            .alpn()
            .is_some_and(|mut protocols| protocols.any(|protocol| protocol == quic::ALPN));
        Some(if quic {
            self.quic.clone()
        } else {
            self.webtransport.current()
        })
    }
}
