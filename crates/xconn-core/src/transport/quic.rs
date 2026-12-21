//! WAMP and RPC streams over QUIC (ALPN wamp.2.quic).
pub use super::multiplex::AuthenticatedStream;
use super::multiplex::client_handshake;
pub use super::udp::transport_config;
use crate::{Error, Serializer, joiner::join, router::Router, session::Session};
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
    streams: Arc<crate::stream_ids::Streams>,
    pub connection: quinn::Connection,
    _endpoint: quinn::Endpoint,
}

#[cfg(feature = "rpc-streams")]
fn opener(connection: quinn::Connection, incoming: bool) -> crate::peer::StreamOpener {
    Arc::new(move || {
        let connection = connection.clone();
        Box::pin(async move {
            let (send, recv) = if incoming {
                connection.accept_bi().await.map_err(|e| Error::new(e.to_string()))?
            } else {
                connection.open_bi().await.map_err(|e| Error::new(e.to_string()))?
            };
            Ok(Box::new(Stream { send, recv }) as super::rawsocket::BoxStream)
        })
    })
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
            #[cfg(feature = "rpc-streams")]
            streams: crate::stream_ids::Streams::client(
                opener(connection.clone(), false),
                opener(connection.clone(), true),
            ),
            connection,
            _endpoint: endpoint,
        })
    }

    /// Connect to `host`, trying up to eight of its addresses at once. `tls` gets the QUIC ALPN.
    pub async fn connect_host(host: &str, port: u16, mut tls: rustls::ClientConfig) -> Result<Self, Error> {
        use futures_util::{StreamExt, stream::FuturesUnordered};
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut config = quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(|e| Error::new(e.to_string()))?,
        ));
        config.transport_config(Arc::new(super::udp::client_transport_config()));
        let mut attempts: FuturesUnordered<_> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| Error::new(e.to_string()))?
            .take(8)
            .map(|address| Self::connect(address, host, config.clone()))
            .collect();
        let mut last_error = None;
        while let Some(result) = attempts.next().await {
            match result {
                Ok(connection) => return Ok(connection),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| Error::new(format!("{host} resolved to no addresses"))))
    }

    pub fn local_addr(&self) -> Result<SocketAddr, Error> {
        self._endpoint.local_addr().map_err(|e| Error::new(e.to_string()))
    }

    /// Open a transport stream. Write a valid multiplexed prefix before sending data.
    pub async fn open_raw(&self) -> Result<Stream, Error> {
        let (send, recv) = self.connection.open_bi().await.map_err(|e| Error::new(e.to_string()))?;
        Ok(Stream { send, recv })
    }

    /// Return an error. Unassociated raw streams are reserved.
    pub async fn accept_raw(&self) -> Result<Stream, Error> {
        Err(Error::new("raw streams are reserved"))
    }

    pub async fn open_session(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        let stream = self.open_raw().await?;
        let peer = client_handshake(Box::new(stream), serializer.codec()).await?;
        let (peer, details) = join(peer, realm, serializer.clone(), auth).await?;
        let session = Session::new(details, peer, serializer);
        #[cfg(feature = "rpc-streams")]
        let session = session.with_streams(self.streams.clone());
        Ok(session)
    }

    pub fn close(&self) {
        self.connection.close(0u32.into(), b"");
    }
}

/// Connect to a `quic://host[:port]` URL, UDP 443 by default, and join `realm`.
/// The session keeps the connection open until it ends.
pub(crate) async fn connect_uri(
    uri: &str,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
) -> Result<Session, Error> {
    let uri = crate::common::uri::Uri::parse(uri)?;
    let host = uri.host()?;
    let connection =
        Connection::connect_host(host, uri.port.unwrap_or(443), crate::common::tls::client_config(host)?).await?;
    connection.open_session(realm, serializer, auth).await
}

pub struct AuthenticatedConnection {
    pub connection: Connection,
    pub session: wampproto::types::SessionDetails,
}

pub struct Listener {
    pub local_addr: SocketAddr,
    pub certificate: Vec<u8>,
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
                                #[cfg(feature = "rpc-streams")]
                                streams: crate::stream_ids::Streams::new(opener(connection.clone(),false)),
                                connection: connection.clone(),
                                _endpoint: endpoint,
                            };
                            let transport = crate::router::SessionTransport {
                                authenticated: Some(authenticated),
                                #[cfg(feature = "rpc-streams")]
                                streams: Some(accepted.streams.clone()),
                            };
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
                                        let serializers = serializers.clone();
                                        let transport = transport.clone();
                                        streams.spawn(async move {
                                            let _ = super::multiplex::serve_stream(router, Box::new(Stream { send, recv }), transport, &serializers).await;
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

    /// Raw streams are reserved and always disabled.
    pub fn disable_raw_streams(&mut self) {}

    pub async fn accept_raw(&self) -> Option<AuthenticatedStream> {
        None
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
