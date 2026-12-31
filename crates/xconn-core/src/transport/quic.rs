//! WAMP and RPC streams over QUIC (ALPN wamp.2.quic).
pub use super::multiplex::AuthenticatedStream;
pub use super::udp::transport_config;
use crate::{
    Error, Serializer,
    router::{ConnectionSlot, Router},
    session::Session,
};
use std::{future::IntoFuture, net::SocketAddr, sync::Arc};
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite};
use wampproto::serializers::codec::Codec;

pub const ALPN: &[u8] = b"wamp.2.quic";

type Accepting = Pin<Box<dyn std::future::Future<Output = Result<quinn::Connection, quinn::ConnectionError>> + Send>>;

/// Where a listener gets connections: its own endpoint, or one shared with WebTransport,
/// which completes the handshake before routing a connection here.
pub(crate) enum Source {
    Endpoint(Option<super::udp::Port>),
    #[cfg(feature = "webtransport")]
    Routed(
        tokio::sync::mpsc::Receiver<(quinn::Connection, ConnectionSlot)>,
        super::udp::Port,
    ),
}

impl Source {
    async fn next(&mut self, endpoint: &quinn::Endpoint, router: &Router) -> Option<(Accepting, ConnectionSlot)> {
        match self {
            Self::Endpoint(_) => super::udp::accept(endpoint, router)
                .await
                .map(|(incoming, slot)| (Box::pin(incoming.into_future()) as Accepting, slot)),
            #[cfg(feature = "webtransport")]
            Self::Routed(connections, _) => connections
                .recv()
                .await
                .map(|(connection, slot)| (Box::pin(std::future::ready(Ok(connection))) as Accepting, slot)),
        }
    }

    fn port(self) -> Option<super::udp::Port> {
        match self {
            Self::Endpoint(port) => port,
            #[cfg(feature = "webtransport")]
            Self::Routed(_, port) => Some(port),
        }
    }
}

pub(crate) struct Stream {
    pub(crate) send: quinn::SendStream,
    pub(crate) recv: quinn::RecvStream,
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
pub(crate) struct Connection {
    #[cfg(feature = "rpc-streams")]
    pub(super) streams: Arc<crate::stream_ids::Streams>,
    connection: quinn::Connection,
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
    pub(crate) async fn connect(addr: SocketAddr, name: &str, config: quinn::ClientConfig) -> Result<Self, Error> {
        let bind = if addr.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
        let mut endpoint = super::udp::client(bind.parse().unwrap()).map_err(|e| Error::new(e.to_string()))?;
        endpoint.set_default_client_config(config);
        tracing::debug!("QUIC: connecting to {addr}");
        let connection = endpoint
            .connect(addr, name)
            .map_err(|e| Error::new(e.to_string()))?
            .await
            .map_err(|e| {
                tracing::debug!("QUIC: {addr} failed: {e}");
                Error::new(e.to_string())
            })?;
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
    pub(crate) async fn connect_host(host: &str, port: u16, mut tls: rustls::ClientConfig) -> Result<Self, Error> {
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

    pub(crate) fn closed(&self) -> bool {
        self.connection.close_reason().is_some()
    }

    /// Open a transport stream. Write a valid multiplexed prefix before sending data.
    pub(crate) async fn open_raw(&self) -> Result<Stream, Error> {
        let (send, recv) = self.connection.open_bi().await.map_err(|e| Error::new(e.to_string()))?;
        Ok(Stream { send, recv })
    }

    pub(super) async fn join(
        self,
        slot: Option<super::reuse::Dial>,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        if slot.is_none() {
            return self.open_session(realm, serializer, auth).await;
        }
        let connection = super::reuse::Transport::Quic(self).shared();
        connection.publish(slot);
        connection
            .handshake(serializer.codec())
            .await?
            .join(realm, serializer, auth)
            .await
    }

    pub(crate) async fn open_session(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        super::multiplex::open_session(
            Box::new(self.open_raw().await?),
            "quic",
            realm,
            serializer,
            auth,
            #[cfg(feature = "rpc-streams")]
            &self.streams,
        )
        .await
    }

    pub(crate) fn close(&self) {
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
    tls: Option<rustls::ClientConfig>,
    slot: Option<super::reuse::Dial>,
) -> Result<Session, Error> {
    let uri = crate::common::uri::Uri::parse(uri)?;
    let host = uri.host()?;
    let tls = match tls {
        Some(tls) => tls,
        None => crate::common::tls::client_config(host)?,
    };
    let connection = Connection::connect_host(host, uri.port.unwrap_or(443), tls).await?;
    connection.join(slot, realm, serializer, auth).await
}

pub struct Listener {
    pub local_addr: SocketAddr,
    pub certificate: Vec<u8>,
    endpoint: quinn::Endpoint,
    accepting: tokio::sync::watch::Receiver<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.close();
    }
}

impl Listener {
    #[cfg(test)]
    pub(crate) fn open_connections(&self) -> usize {
        self.endpoint.open_connections()
    }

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
        let (endpoint, port) = super::udp::listener(addr, config).map_err(|e| Error::new(e.to_string()))?;
        Self::with_source(router, endpoint, Source::Endpoint(Some(port)), certificate, serializers)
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
        let serializers: Arc<[Codec]> = serializers.into();
        let (running, accepting) = tokio::sync::watch::channel(());
        tokio::spawn(async move {
            let _running = running;
            let mut connections = tokio::task::JoinSet::new();

            loop {
                tokio::select! {
                    connection = source.next(&incoming, &router) => {
                        let Some((connection, slot)) = connection else { break };
                        let router = router.clone();
                        let serializers = serializers.clone();
                        connections.spawn(async move {
                            let Ok(connection) = connection.await else {
                                return;
                            };
                            let transport = crate::router::SessionTransport {
                                client: slot.client(),
                                authenticated: None,
                                #[cfg(feature = "rpc-streams")]
                                streams: Some(crate::stream_ids::Streams::new(opener(connection.clone(), false))),
                            };
                            let mut streams = tokio::task::JoinSet::new();

                            loop {
                                tokio::select! {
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

            // The address is free again once `stopped` resolves.
            if let Some(port) = source.port() {
                port.free(&incoming).await;
            }
        });
        Ok(Self {
            local_addr,
            certificate,
            endpoint,
            accepting,
        })
    }

    /// Resolves once the listener no longer accepts connections, because it was closed or its
    /// socket failed. The future does not keep the listener open.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + 'static {
        crate::server::ended(self.accepting.clone())
    }

    /// Raw streams are reserved and always disabled.
    pub fn disable_raw_streams(&mut self) {}

    pub async fn accept_raw(&self) -> Option<AuthenticatedStream> {
        None
    }

    pub fn close(&self) {
        self.endpoint.close(0u32.into(), b"");
    }

    #[cfg(test)]
    pub(crate) fn client_config(&self) -> Result<quinn::ClientConfig, Error> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use quinn::udp::{RecvMeta, Transmit};
    use std::{
        io::{self, IoSliceMut},
        sync::atomic::{AtomicBool, Ordering},
        task::Waker,
        time::Duration,
    };

    /// A UDP socket that receives nothing, then fails.
    #[derive(Debug, Default)]
    struct FailingSocket {
        failed: AtomicBool,
        reader: std::sync::Mutex<Option<Waker>>,
    }

    #[derive(Debug)]
    struct Writable;

    impl quinn::UdpPoller for Writable {
        fn poll_writable(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl quinn::AsyncUdpSocket for FailingSocket {
        fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn quinn::UdpPoller>> {
            Box::pin(Writable)
        }

        fn try_send(&self, _: &Transmit<'_>) -> io::Result<()> {
            Ok(())
        }

        fn poll_recv(
            &self,
            cx: &mut Context<'_>,
            _: &mut [IoSliceMut<'_>],
            _: &mut [RecvMeta],
        ) -> Poll<io::Result<usize>> {
            *self.reader.lock().unwrap() = Some(cx.waker().clone());
            if self.failed.load(Ordering::SeqCst) {
                return Poll::Ready(Err(io::Error::other("socket failed")));
            }
            Poll::Pending
        }

        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok("127.0.0.1:1".parse().unwrap())
        }
    }

    #[tokio::test]
    async fn a_listener_reports_a_failed_socket() {
        let socket = Arc::new(FailingSocket::default());
        let endpoint = quinn::Endpoint::new_with_abstract_socket(
            quinn::EndpointConfig::default(),
            None,
            socket.clone(),
            quinn::default_runtime().unwrap(),
        )
        .unwrap();
        let listener =
            Listener::with_source(Router::new(), endpoint, Source::Endpoint(None), Vec::new(), Vec::new()).unwrap();
        let stopped = listener.stopped();
        tokio::pin!(stopped);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut stopped)
                .await
                .is_err(),
            "a working listener must not report that it stopped"
        );

        socket.failed.store(true, Ordering::SeqCst);
        socket.reader.lock().unwrap().take().unwrap().wake();
        tokio::time::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the listener did not report the failure");
    }
}
