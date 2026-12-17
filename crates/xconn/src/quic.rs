//! WAMP and authenticated raw streams over QUIC (ALPN wamp.2.quic).
pub use super::multiplex::AuthenticatedStream;
pub use super::udp::transport_config;
use super::{joiner::join, rawsocket::client_handshake, router::Router, session::Session};
use crate::{Error, Serializer};
use std::{future::IntoFuture, net::SocketAddr, sync::Arc};
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Mutex, mpsc, watch},
    task::JoinHandle,
};
use wampproto::serializers::codec::Codec;

pub const ALPN: &[u8] = b"wamp.2.quic";

type Accepting = Pin<Box<dyn std::future::Future<Output = Result<quinn::Connection, quinn::ConnectionError>> + Send>>;

/// Where a listener gets connections: its own endpoint, or one shared with WebTransport,
/// which completes the handshake before routing a connection here.
pub(crate) enum Source {
    Endpoint,
    #[cfg(feature = "webtransport")]
    Routed(mpsc::Receiver<quinn::Connection>),
}

impl Source {
    async fn next(&mut self, endpoint: &quinn::Endpoint) -> Option<Accepting> {
        match self {
            Self::Endpoint => endpoint
                .accept()
                .await
                .map(|incoming| Box::pin(incoming.into_future()) as Accepting),
            #[cfg(feature = "webtransport")]
            Self::Routed(connections) => connections
                .recv()
                .await
                .map(|connection| Box::pin(std::future::ready(Ok(connection))) as Accepting),
        }
    }
}

pub struct Stream {
    pub send: quinn::SendStream,
    pub recv: quinn::RecvStream,
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.recv).poll_read(cx, buf)
    }
}

impl AsyncWrite for Stream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        AsyncWrite::poll_write(Pin::new(&mut self.send), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        AsyncWrite::poll_flush(Pin::new(&mut self.send), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        AsyncWrite::poll_shutdown(Pin::new(&mut self.send), cx)
    }
}

#[derive(Clone)]
pub struct Connection {
    #[cfg(feature = "rpc-streams")]
    rpc_session: Arc<Mutex<bool>>,
    pub connection: quinn::Connection,
    _endpoint: quinn::Endpoint,
}

impl Connection {
    pub async fn connect(addr: SocketAddr, name: &str, config: quinn::ClientConfig) -> Result<Self, Error> {
        let bind = if addr.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
        let mut endpoint = super::udp::endpoint(bind.parse().unwrap(), None).map_err(|e| Error::new(e.to_string()))?;
        endpoint.set_default_client_config(config);
        let connection = endpoint
            .connect(addr, name)
            .map_err(|e| Error::new(e.to_string()))?
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        Ok(Self {
            connection,
            _endpoint: endpoint,
            #[cfg(feature = "rpc-streams")]
            rpc_session: Arc::new(Mutex::new(false)),
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, Error> {
        self._endpoint.local_addr().map_err(|e| Error::new(e.to_string()))
    }

    pub async fn open_raw(&self) -> Result<Stream, Error> {
        let (send, recv) = self.connection.open_bi().await.map_err(|e| Error::new(e.to_string()))?;
        Ok(Stream { send, recv })
    }

    pub async fn accept_raw(&self) -> Result<Stream, Error> {
        let (send, recv) = self
            .connection
            .accept_bi()
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        Ok(Stream { send, recv })
    }

    pub async fn open_session(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        #[cfg(feature = "rpc-streams")]
        let primary = super::multiplex::reserve_primary(&self.rpc_session).await;
        let stream = self.open_raw().await?;
        let peer = client_handshake(Box::new(stream), serializer.codec()).await?;
        let (peer, details) = join(peer, realm, serializer.clone(), auth).await?;
        let session = Session::new(details, peer, serializer);
        #[cfg(feature = "rpc-streams")]
        let session = {
            let secondary = primary.is_none().then(|| session.details().id());
            if let Some(mut primary) = primary {
                *primary = true;
            }
            let connection = self.clone();
            session.with_stream_opener(Arc::new(move || {
                let connection = connection.clone();
                Box::pin(async move {
                    let mut stream: super::rawsocket::BoxStream = Box::new(connection.open_raw().await?);
                    if let Some(id) = secondary {
                        super::rpc_streams::identify(&mut stream, id).await?;
                    }
                    Ok(stream)
                })
            }))
        };
        Ok(session)
    }

    pub fn close(&self) {
        self.connection.close(0u32.into(), b"");
    }
}

pub struct AuthenticatedConnection {
    pub connection: Connection,
    pub session: wampproto::types::SessionDetails,
}

pub struct Listener {
    pub local_addr: SocketAddr,
    pub certificate: Vec<u8>,
    raw: Option<Mutex<mpsc::Receiver<AuthenticatedStream>>>,
    authenticated: Mutex<mpsc::Receiver<AuthenticatedConnection>>,
    notifications_enabled: Arc<std::sync::atomic::AtomicBool>,
    endpoint: quinn::Endpoint,
    task: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.endpoint.close(0u32.into(), b"");
        self.task.abort();
    }
}

impl Listener {
    pub async fn bind(router: Router, addr: SocketAddr) -> Result<Self, Error> {
        let generated =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).map_err(|e| Error::new(e.to_string()))?;
        let certificate = generated.cert.der().to_vec();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der());
        let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::new(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(vec![generated.cert.der().clone()], key.into())
            .map_err(|e| Error::new(e.to_string()))?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(|e| Error::new(e.to_string()))?,
        ));
        config.transport_config(Arc::new(transport_config()));
        Self::with_config(router, addr, config, certificate).await
    }

    pub async fn with_certificate(
        router: Router,
        addr: SocketAddr,
        certificates: Vec<Vec<u8>>,
        private_key: Vec<u8>,
    ) -> Result<Self, Error> {
        Self::with_certificate_and_serializers(router, addr, certificates, private_key, Vec::new()).await
    }

    /// Restrict the serializers accepted during WAMP stream negotiation.
    /// An empty list allows all supported serializers.
    pub async fn with_certificate_and_serializers(
        router: Router,
        addr: SocketAddr,
        certificates: Vec<Vec<u8>>,
        private_key: Vec<u8>,
        serializers: Vec<Codec>,
    ) -> Result<Self, Error> {
        let certificate = certificates
            .first()
            .cloned()
            .ok_or_else(|| Error::new("empty certificate chain"))?;
        let key = rustls::pki_types::PrivateKeyDer::try_from(private_key).map_err(Error::new)?;
        let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::new(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(
                certificates
                    .into_iter()
                    .map(rustls::pki_types::CertificateDer::from)
                    .collect(),
                key,
            )
            .map_err(|e| Error::new(e.to_string()))?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(|e| Error::new(e.to_string()))?,
        ));
        config.transport_config(Arc::new(transport_config()));
        Self::bind_with_config(router, addr, config, certificate, serializers).await
    }

    pub async fn with_config(
        router: Router,
        addr: SocketAddr,
        config: quinn::ServerConfig,
        certificate: Vec<u8>,
    ) -> Result<Self, Error> {
        Self::bind_with_config(router, addr, config, certificate, Vec::new()).await
    }

    async fn bind_with_config(
        router: Router,
        addr: SocketAddr,
        config: quinn::ServerConfig,
        certificate: Vec<u8>,
        serializers: Vec<Codec>,
    ) -> Result<Self, Error> {
        let endpoint = super::udp::endpoint(addr, Some(config)).map_err(|e| Error::new(e.to_string()))?;
        Self::with_source(router, endpoint, Source::Endpoint, certificate, serializers)
    }

    pub(crate) fn with_source(
        router: Router,
        endpoint: quinn::Endpoint,
        mut source: Source,
        certificate: Vec<u8>,
        serializers: Vec<Codec>,
    ) -> Result<Self, Error> {
        let local_addr = endpoint.local_addr().map_err(|e| Error::new(e.to_string()))?;
        let incoming = endpoint.clone();
        let (tx, raw) = mpsc::channel(64);
        let (notifications, authenticated_connections) = mpsc::channel(64);
        let notifications_enabled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let enabled = notifications_enabled.clone();
        let serializers: Arc<[Codec]> = serializers.into();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();

            loop {
                tokio::select! {
                    connection = source.next(&incoming) => {
                        let Some(connection) = connection else { break };
                        let router = router.clone();
                        let raw = tx.clone();
                        let serializers = serializers.clone();
                        let notifications = notifications.clone();
                        let enabled = enabled.clone();
                        let endpoint = incoming.clone();
                        connections.spawn(async move {
                            let Ok(connection) = connection.await else {
                                return;
                            };
                            let (authenticated, mut identity) = watch::channel(None);
                            let accepted = Connection {
                                connection: connection.clone(),
                                _endpoint: endpoint,
                                #[cfg(feature = "rpc-streams")]
                                rpc_session: Arc::new(Mutex::new(false)),
                            };
                            let sessions = super::multiplex::ConnectionSessions::new(authenticated);
                            let mut identified = false;
                            let mut pending_notification = None;
                            let mut streams = tokio::task::JoinSet::new();

                            loop {
                                tokio::select! {
                                    changed = identity.changed(), if !identified => {
                                        if changed.is_err() { break; }
                                        let session = identity.borrow_and_update().clone();
                                        if let Some(session) = session {
                                            if enabled.load(std::sync::atomic::Ordering::Acquire) {
                                                pending_notification = Some(AuthenticatedConnection {
                                                    connection: accepted.clone(),
                                                    session,
                                                });
                                            }
                                            identified = true;
                                        }
                                    }
                                    // A full notification queue must not block stream acceptance.
                                    permit = notifications.reserve(), if pending_notification.is_some() => {
                                        let Ok(permit) = permit else { break };
                                        permit.send(pending_notification.take().unwrap());
                                    }
                                    incoming = connection.accept_bi() => {
                                        let Ok((send, recv)) = incoming else { break };
                                        let router = router.clone();
                                        let raw = raw.clone();
                                        let serializers = serializers.clone();
                                        let sessions = sessions.clone();
                                        streams.spawn(async move {
                                            let _ = super::multiplex::serve_stream(
                                                router,
                                                Box::new(Stream { send, recv }),
                                                sessions,
                                                Some(raw),
                                                &serializers,
                                            )
                                                .await;
                                        });
                                    }
                                    Some(_) = streams.join_next(), if !streams.is_empty() => {}
                                }
                            }
                        });
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            local_addr,
            certificate,
            raw: Some(Mutex::new(raw)),
            authenticated: Mutex::new(authenticated_connections),
            notifications_enabled,
            endpoint,
            task,
        })
    }

    /// Enable bounded authenticated-connection events before accepting clients.
    pub fn enable_connection_notifications(&self) {
        self.notifications_enabled
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub async fn accept_connection(&self) -> Option<AuthenticatedConnection> {
        self.authenticated.lock().await.recv().await
    }

    /// Reject unassociated raw streams while continuing to accept WAMP and RPC streams.
    pub fn disable_raw_streams(&mut self) {
        self.raw = None;
    }

    pub async fn accept_raw(&self) -> Option<AuthenticatedStream> {
        self.raw.as_ref()?.lock().await.recv().await
    }

    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"");
    }

    pub fn client_config(&self) -> Result<quinn::ClientConfig, Error> {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(self.certificate.clone()))
            .map_err(|e| Error::new(e.to_string()))?;
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::new(e.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(|e| Error::new(e.to_string()))?,
        ));
        config.transport_config(Arc::new(transport_config()));
        Ok(config)
    }
}
