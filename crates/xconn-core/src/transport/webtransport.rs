//! WebTransport over HTTP/3, with wtransport sessions on quinn endpoints.
pub use super::multiplex::AuthenticatedStream;
use crate::{
    Error, Serializer,
    router::{ConnectionSlot, Router},
    session::Session,
};
use backend::{
    VarInt,
    config::{DnsLookupFuture, DnsResolver},
    endpoint::{IncomingSessionFuture, endpoint_side},
};
#[cfg(test)]
use rustls::{
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, WebPkiSupportedAlgorithms},
    pki_types::{ServerName, UnixTime},
};
use rustls::{
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncWrite};
use wampproto::serializers::codec::Codec;
use wtransport as backend;
type ClientConfig = backend::ClientConfig;

/// The HTTP/3 ALPN that WebTransport negotiates.
pub const ALPN: &[u8] = b"h3";

pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONNECTIONS: usize = 1024;
const MAX_PENDING_HANDSHAKES: usize = 256;
const MAX_ENDPOINT_MEMORY: u64 = 64 * 1024 * 1024;

/// Where a listener gets connections: its own endpoint, or one shared with QUIC,
/// which passes on the handshake it admitted along with the connection.
pub(crate) enum Source {
    Endpoint(Option<super::udp::Port>),
    #[cfg(feature = "quic")]
    Routed(
        tokio::sync::mpsc::Receiver<(quinn::Connecting, PendingHandshake, ConnectionSlot)>,
        super::udp::Port,
    ),
}

impl Source {
    fn port(self) -> Option<super::udp::Port> {
        match self {
            Self::Endpoint(port) => port,
            #[cfg(feature = "quic")]
            Self::Routed(_, port) => Some(port),
        }
    }
}

pub(crate) struct Stream {
    send: backend::SendStream,
    recv: backend::RecvStream,
    /// Dropping the last handle to a WebTransport connection closes it, so a session's stream keeps one.
    _connection: Option<Connection>,
}

#[cfg(feature = "rpc-streams")]
impl Stream {
    pub(crate) fn quinn_halves(&mut self) -> (&mut quinn::SendStream, &mut quinn::RecvStream) {
        (self.send.quic_stream_mut(), self.recv.quic_stream_mut())
    }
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
        Pin::new(&mut self.send).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.send).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.send).poll_shutdown(cx)
    }
}

#[derive(Clone)]
pub(crate) struct Connection {
    #[cfg(feature = "rpc-streams")]
    streams: Arc<crate::stream_ids::Streams>,
    connection: backend::Connection,
    _endpoint: Arc<backend::Endpoint<endpoint_side::Client>>,
}

/// Resolves every host to one address, so each dial attempt targets the address it was given.
#[derive(Debug)]
struct ResolvedAddress(SocketAddr);

impl DnsResolver for ResolvedAddress {
    fn resolve(&self, _host: &str) -> Pin<Box<dyn DnsLookupFuture>> {
        let address = self.0;
        Box::pin(async move { Ok(Some(address)) })
    }
}

#[cfg(feature = "rpc-streams")]
fn opener(connection: backend::Connection, incoming: bool) -> crate::peer::StreamOpener {
    Arc::new(move || {
        let connection = connection.clone();
        Box::pin(async move {
            let (send, recv) = if incoming {
                connection.accept_bi().await.map_err(|e| Error::new(e.to_string()))?
            } else {
                connection
                    .open_bi()
                    .await
                    .map_err(|e| Error::new(e.to_string()))?
                    .await
                    .map_err(|e| Error::new(e.to_string()))?
            };
            Ok(Box::new(Stream {
                send,
                recv,
                _connection: None,
            }) as super::rawsocket::BoxStream)
        })
    })
}

impl Connection {
    fn new(connection: backend::Connection, endpoint: backend::Endpoint<endpoint_side::Client>) -> Self {
        Self {
            #[cfg(feature = "rpc-streams")]
            streams: crate::stream_ids::Streams::client(
                opener(connection.clone(), false),
                opener(connection.clone(), true),
            ),
            connection,
            _endpoint: Arc::new(endpoint),
        }
    }

    pub(crate) async fn connect(url: &str, config: ClientConfig) -> Result<Self, Error> {
        tracing::debug!("WebTransport: connecting to {url}");
        let endpoint = backend::Endpoint::client(config).map_err(|e| Error::new(e.to_string()))?;
        let connection = connect_within_timeout(&endpoint, url)
            .await
            .inspect_err(|e| tracing::debug!("WebTransport: {url} failed: {e}"))?;
        Ok(Self::new(connection, endpoint))
    }

    /// Dial with application-configured TLS and try both DNS address families.
    /// Each attempt owns its endpoint; dropping a losing attempt releases it.
    async fn connect_with_tls(url: &url::Url, mut tls: rustls::ClientConfig) -> Result<Self, Error> {
        let name = url
            .host_str()
            .ok_or_else(|| Error::new("missing WebTransport host"))?
            .trim_matches(['[', ']']);
        let addresses = tokio::net::lookup_host((name, url.port().unwrap_or(443)))
            .await
            .map_err(|e| Error::new(e.to_string()))?
            .take(8)
            .collect::<Vec<_>>();
        if !tls
            .crypto_provider()
            .cipher_suites
            .iter()
            .any(|suite| suite.suite() == rustls::CipherSuite::TLS13_AES_128_GCM_SHA256)
        {
            return Err(Error::new("WebTransport TLS requires TLS13_AES_128_GCM_SHA256"));
        }
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut attempts = tokio::task::JoinSet::new();
        for (index, address) in addresses.into_iter().enumerate() {
            let tls = tls.clone();
            let url = url.clone();
            attempts.spawn(async move {
                tokio::time::sleep(Duration::from_millis(250 * index as u64)).await;
                let local = if address.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
                let mut config = ClientConfig::builder()
                    .with_bind_socket(
                        super::udp::socket(local.parse().unwrap()).map_err(|e| Error::new(e.to_string()))?,
                    )
                    .with_custom_tls_and_transport(tls, super::udp::client_transport_config())
                    .build();
                config.set_dns_resolver(ResolvedAddress(address));
                let endpoint = backend::Endpoint::client(config).map_err(|e| Error::new(e.to_string()))?;
                tracing::debug!("WebTransport: connecting to {address}");
                let connection = connect_within_timeout(&endpoint, url.as_str())
                    .await
                    .inspect_err(|e| tracing::debug!("WebTransport: {address} failed: {e}"))?;
                Ok::<_, Error>(Self::new(connection, endpoint))
            });
        }
        let mut last_error = Error::new("WebTransport address resolved to no addresses");
        while let Some(result) = attempts.join_next().await {
            match result {
                Ok(Ok(connection)) => return Ok(connection),
                Ok(Err(error)) => last_error = error,
                Err(error) => last_error = Error::new(error.to_string()),
            }
        }
        Err(last_error)
    }

    /// Open a transport stream. Write a valid multiplexed prefix before sending data.
    pub(crate) async fn open_raw(&self) -> Result<Stream, Error> {
        let (send, recv) = self
            .connection
            .open_bi()
            .await
            .map_err(|e| Error::new(e.to_string()))?
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        Ok(Stream {
            send,
            recv,
            _connection: Some(self.clone()),
        })
    }

    pub(crate) async fn open_session(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        super::multiplex::open_session(
            Box::new(self.open_raw().await?),
            "webtransport",
            realm,
            serializer,
            auth,
            #[cfg(feature = "rpc-streams")]
            &self.streams,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) fn close(&self) {
        self.connection.close(VarInt::from_u32(0), b"");
    }
}

/// Fails a WebTransport handshake that takes longer than [`HANDSHAKE_TIMEOUT`].
async fn connect_within_timeout(
    endpoint: &backend::Endpoint<endpoint_side::Client>,
    url: &str,
) -> Result<backend::Connection, Error> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, endpoint.connect(url))
        .await
        .map_err(|_| Error::new("WebTransport handshake timed out"))?
        .map_err(|e| Error::new(e.to_string()))
}

/// Connect to an `https://` WebTransport URL and join `realm`.
/// The session keeps the connection open until it ends.
pub(crate) async fn connect_uri(
    uri: &str,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    tls: Option<rustls::ClientConfig>,
    certificate_hashes: Option<Vec<[u8; 32]>>,
) -> Result<Session, Error> {
    let url = url::Url::parse(uri).map_err(|e| Error::new(e.to_string()))?;
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err(Error::new(
            "WebTransport requires an https URL without userinfo or fragment",
        ));
    }
    let connection = if let Some(hashes) = certificate_hashes {
        Connection::connect(url.as_str(), client_config_with_certificate_hashes(hashes)).await?
    } else {
        let tls = match tls {
            Some(tls) => tls,
            None => crate::common::tls::client_config(
                url.host_str().ok_or_else(|| Error::new("missing WebTransport host"))?,
            )?,
        };
        Connection::connect_with_tls(&url, tls).await?
    };
    connection.open_session(realm, serializer, auth).await
}

/// Trust servers by certificate SHA-256 hashes, as browsers do for `serverCertificateHashes`.
/// The same rules apply: an ECDSA P-256 certificate valid for at most two weeks.
fn client_config_with_certificate_hashes(hashes: impl IntoIterator<Item = [u8; 32]>) -> ClientConfig {
    let builder = ClientConfig::builder();
    let socket =
        super::udp::socket("[::]:0".parse().unwrap()).or_else(|_| super::udp::socket("0.0.0.0:0".parse().unwrap()));
    let builder = match socket {
        Ok(socket) => builder.with_bind_socket(socket),
        Err(_) => builder.with_bind_default(),
    };
    let mut config = builder
        .with_server_certificate_hashes(hashes.into_iter().map(backend::tls::Sha256Digest::new))
        .build();
    config
        .quic_config_mut()
        .transport_config(Arc::new(super::udp::transport_config()));
    config
}

/// The quinn server configuration for a WebTransport endpoint with the listener's limits.
pub fn server_config(
    certificates: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<quinn::ServerConfig, Error> {
    served_config(Arc::new(ServedCertificate::new(certificates, key)?))
}

fn served_config(certificate: Arc<ServedCertificate>) -> Result<quinn::ServerConfig, Error> {
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| Error::new(e.to_string()))?
        .with_no_client_auth()
        .with_cert_resolver(certificate);
    tls.alpn_protocols = vec![ALPN.to_vec()];
    Ok(with_limits(quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls).map_err(|e| Error::new(e.to_string()))?,
    ))))
}

/// The certificate a WebTransport listener presents. Replacing it affects only new connections,
/// so a listener can renew a short-lived certificate while it runs.
#[derive(Debug)]
pub struct ServedCertificate(std::sync::RwLock<Arc<CertifiedKey>>);

impl ServedCertificate {
    pub fn new(certificates: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>) -> Result<Self, Error> {
        Ok(Self(std::sync::RwLock::new(certified(certificates, key)?)))
    }

    /// Present `certificates` and `key` to new connections.
    pub fn replace(
        &self,
        certificates: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
    ) -> Result<(), Error> {
        *self.0.write().unwrap() = certified(certificates, key)?;
        Ok(())
    }

    /// The end-entity certificate, DER encoded.
    pub fn leaf(&self) -> Vec<u8> {
        self.0
            .read()
            .unwrap()
            .end_entity_cert()
            .map(|cert| cert.to_vec())
            .unwrap_or_default()
    }

    pub(crate) fn current(&self) -> Arc<CertifiedKey> {
        self.0.read().unwrap().clone()
    }
}

impl ResolvesServerCert for ServedCertificate {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }
}

fn certified(
    certificates: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<Arc<CertifiedKey>, Error> {
    if certificates.is_empty() {
        return Err(Error::new("empty certificate chain"));
    }
    CertifiedKey::from_der(certificates, key, &rustls::crypto::ring::default_provider())
        .map(Arc::new)
        .map_err(|e| Error::new(e.to_string()))
}

/// Bounds the handshakes an endpoint queues and the memory they buffer.
pub(crate) fn with_limits(mut config: quinn::ServerConfig) -> quinn::ServerConfig {
    config
        .max_incoming(MAX_PENDING_HANDSHAKES)
        .incoming_buffer_size_total(MAX_ENDPOINT_MEMORY)
        .transport_config(Arc::new(super::udp::transport_config()));
    config
}

/// Counts a handshake until it completes, fails or is dropped.
pub(crate) struct PendingHandshake(Arc<AtomicUsize>);

impl PendingHandshake {
    fn start(pending: &Arc<AtomicUsize>) -> Option<Self> {
        // Dropping the guard undoes the increment when the limit is already reached.
        let handshake = Self(pending.clone());
        (pending.fetch_add(1, Ordering::AcqRel) < MAX_PENDING_HANDSHAKES).then_some(handshake)
    }
}

/// Applies the endpoint's connection and pending-handshake limits to a new connection.
pub(crate) fn admit(
    endpoint: &quinn::Endpoint,
    incoming: quinn::Incoming,
    pending: &Arc<AtomicUsize>,
) -> Option<(quinn::Incoming, PendingHandshake)> {
    if endpoint.open_connections() >= MAX_CONNECTIONS {
        incoming.refuse();
        return None;
    }
    let Some(handshake) = PendingHandshake::start(pending) else {
        incoming.refuse();
        return None;
    };
    Some((incoming, handshake))
}

impl Drop for PendingHandshake {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub struct Listener {
    pub local_addr: SocketAddr,
    pub certificate: Vec<u8>,
    served: Option<Arc<ServedCertificate>>,
    connections: Arc<StdMutex<Vec<backend::Connection>>>,
    endpoint: quinn::Endpoint,
    accepting: tokio::sync::watch::Receiver<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.close();
    }
}

impl Listener {
    pub async fn bind(router: Router, addr: SocketAddr) -> Result<Self, Error> {
        let generated =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).map_err(|e| Error::new(e.to_string()))?;
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der());
        Self::with_certificate(router, addr, vec![generated.cert.der().clone()], key.into(), None).await
    }

    pub async fn with_certificate(
        router: Router,
        addr: SocketAddr,
        certificates: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        path: Option<String>,
    ) -> Result<Self, Error> {
        Self::with_certificate_and_serializers(router, addr, certificates, key, path, Vec::new()).await
    }

    /// Restrict the serializers accepted during WAMP stream negotiation.
    /// An empty list allows all supported serializers.
    pub async fn with_certificate_and_serializers(
        router: Router,
        addr: SocketAddr,
        certificates: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        path: Option<String>,
        serializers: Vec<Codec>,
    ) -> Result<Self, Error> {
        let certificate = certificates
            .first()
            .ok_or_else(|| Error::new("empty certificate chain"))?
            .to_vec();
        let served = Arc::new(ServedCertificate::new(certificates, key)?);
        let (endpoint, port) =
            super::udp::listener(addr, served_config(served.clone())?).map_err(|e| Error::new(e.to_string()))?;
        Self::with_source(
            router,
            endpoint,
            Source::Endpoint(Some(port)),
            certificate,
            Some(served),
            path,
            serializers,
        )
    }

    /// Serve WebTransport on an endpoint whose server configuration negotiates [`ALPN`].
    pub async fn with_server(router: Router, endpoint: quinn::Endpoint, certificate: Vec<u8>) -> Result<Self, Error> {
        Self::with_server_path(router, endpoint, certificate, None).await
    }

    /// Restrict CONNECT requests to the configured path before accepting a session.
    pub async fn with_server_path(
        router: Router,
        endpoint: quinn::Endpoint,
        certificate: Vec<u8>,
        path: Option<String>,
    ) -> Result<Self, Error> {
        Self::with_source(
            router,
            endpoint,
            Source::Endpoint(None),
            certificate,
            None,
            path,
            Vec::new(),
        )
    }

    pub(crate) fn with_source(
        router: Router,
        endpoint: quinn::Endpoint,
        mut source: Source,
        certificate: Vec<u8>,
        served: Option<Arc<ServedCertificate>>,
        path: Option<String>,
        serializers: Vec<Codec>,
    ) -> Result<Self, Error> {
        let local_addr = endpoint.local_addr().map_err(|e| Error::new(e.to_string()))?;
        let connections = Arc::new(StdMutex::new(Vec::<backend::Connection>::new()));
        let peers = connections.clone();
        let serializers: Arc<[Codec]> = serializers.into();
        let incoming = endpoint.clone();
        let (running, accepting) = tokio::sync::watch::channel(());
        tokio::spawn(async move {
            let _running = running;
            let pending = Arc::new(AtomicUsize::new(0));
            let mut handlers = tokio::task::JoinSet::new();

            loop {
                tokio::select! {
                    session = next_session(&mut source, &incoming, &router, &pending) => {
                        let Some((session, handshake, slot)) = session else { break };
                        let router = router.clone();
                        let serializers = serializers.clone();
                        let peers = peers.clone();
                        let path = path.clone();
                        handlers.spawn(async move {
                            let request = tokio::time::timeout(HANDSHAKE_TIMEOUT, session).await;
                            drop(handshake);
                            let Ok(Ok(request)) = request else { return };
                            serve_request(request, path, router, slot, serializers, peers).await;
                        });
                    }
                    Some(_) = handlers.join_next(), if !handlers.is_empty() => {}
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
            served,
            connections,
            endpoint,
            accepting,
        })
    }

    /// The certificate the listener presents, unless its endpoint came with its own
    /// server configuration. `certificate` keeps the one it started with.
    pub fn served_certificate(&self) -> Option<Arc<ServedCertificate>> {
        self.served.clone()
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
        for peer in self.connections.lock().unwrap().drain(..) {
            peer.close(VarInt::from_u32(0), b"");
        }

        self.endpoint.close(0u32.into(), b"");
    }

    /// A client configuration that trusts exactly this listener's certificate.
    #[cfg(test)]
    pub(crate) fn client_config(&self) -> Result<ClientConfig, Error> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut tls = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| Error::new(e.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(pin::PinnedCertificate {
                certificate: self.certificate.clone(),
                provider,
            }))
            .with_no_client_auth();
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let local = if self.local_addr.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        Ok(ClientConfig::builder()
            .with_bind_socket(super::udp::socket(local.parse().unwrap()).map_err(|e| Error::new(e.to_string()))?)
            .with_custom_tls_and_transport(tls, super::udp::transport_config())
            .build())
    }
}

/// The next session handshake, counted until the session is accepted or times out.
/// A shared endpoint applies the limits before routing a connection here.
async fn next_session(
    source: &mut Source,
    endpoint: &quinn::Endpoint,
    router: &Router,
    pending: &Arc<AtomicUsize>,
) -> Option<(IncomingSessionFuture, PendingHandshake, ConnectionSlot)> {
    match source {
        Source::Endpoint(_) => loop {
            let (incoming, slot) = super::udp::accept(endpoint, router).await?;
            if let Some((incoming, handshake)) = admit(endpoint, incoming, pending) {
                return Some((IncomingSessionFuture::with_quic_incoming(incoming), handshake, slot));
            }
        },
        #[cfg(feature = "quic")]
        Source::Routed(connections, _) => {
            let (connecting, handshake, slot) = connections.recv().await?;
            Some((IncomingSessionFuture::with_quic_connecting(connecting), handshake, slot))
        }
    }
}

async fn serve_request(
    request: backend::endpoint::SessionRequest,
    path: Option<String>,
    router: Router,
    slot: ConnectionSlot,
    serializers: Arc<[Codec]>,
    peers: Arc<StdMutex<Vec<backend::Connection>>>,
) {
    let requested = request.path().split(['?', '#']).next().unwrap_or_default();
    if path.as_ref().is_some_and(|path| requested != path) {
        request.not_found().await;
        return;
    }
    let Ok(connection) = request.accept().await else {
        return;
    };
    {
        let mut peers = peers.lock().unwrap();
        peers.retain(|peer| peer.quic_connection().close_reason().is_none());
        peers.push(connection.clone());
    }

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
                    let _ = super::multiplex::serve_stream(router, Box::new(Stream { send, recv, _connection: None }), transport, &serializers).await;
                });
            }
            Some(_) = streams.join_next(), if !streams.is_empty() => {}
        }
    }
}

#[cfg(test)]
mod pin {
    use super::*;
    /// Trusts exactly one certificate, whatever its names or validity period.
    #[derive(Debug)]
    pub(super) struct PinnedCertificate {
        pub(super) certificate: Vec<u8>,
        pub(super) provider: Arc<CryptoProvider>,
    }

    impl PinnedCertificate {
        fn algorithms(&self) -> &WebPkiSupportedAlgorithms {
            &self.provider.signature_verification_algorithms
        }
    }

    impl ServerCertVerifier for PinnedCertificate {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            if end_entity.as_ref() == self.certificate {
                Ok(ServerCertVerified::assertion())
            } else {
                Err(rustls::CertificateError::UnknownIssuer.into())
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            signature: &rustls::DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(message, cert, signature, self.algorithms())
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            signature: &rustls::DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(message, cert, signature, self.algorithms())
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            self.algorithms().supported_schemes()
        }
    }
}
