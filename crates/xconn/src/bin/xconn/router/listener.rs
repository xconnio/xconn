use super::{
    cert_hash::CertHashServer,
    config::{Result, Tls, Transport},
};
use futures_util::StreamExt;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    sync::watch,
    task::{JoinHandle, JoinSet},
};
use tokio_rustls::TlsAcceptor;
use wampproto::transports::rawsocket::{self as rs, SerializerID};
use xconn::async_::{
    quic,
    quic_webtransport::{self, Identity},
    rawsocket::{BoxStream, RawSocketPeer},
    router::{Router, serializer},
    websocket::WebSocketPeer,
    webtransport,
};

const WEBTRANSPORT_PATH: &str = "/xconn";

pub enum Listener {
    Stream(StreamListener),
    Quic(quic::Listener),
    WebTransport(webtransport::Listener, Option<CertHashServer>),
    /// QUIC and WebTransport on one UDP port.
    Shared(Box<quic_webtransport::Listener>, Option<CertHashServer>),
}

impl Listener {
    /// Bind `config`, serving `webtransport` on the same port when `config` is QUIC.
    pub async fn bind(router: Router, config: &Transport, webtransport: Option<&Transport>) -> Result<Self> {
        if let Some(webtransport) = webtransport {
            return Self::bind_shared(router, config, webtransport).await;
        }
        if config.kind == "quic" {
            let tls = config.tls.as_ref().ok_or("QUIC requires a TLS certificate and key")?;
            let (chain, key) = tls_identity(tls)?;
            let mut listener = quic::Listener::with_certificate_and_serializers(
                router,
                config.address.parse()?,
                chain.into_iter().map(|cert| cert.to_vec()).collect(),
                key.secret_der().to_vec(),
                codecs(config),
            )
            .await?;
            listener.disable_raw_streams();
            return Ok(Self::Quic(listener));
        }
        if config.kind == "webtransport" {
            let (chain, key) = webtransport_identity(config)?;
            let serializers = codecs(config);
            let mut listener = webtransport::Listener::with_certificate_and_serializers(
                router,
                config.address.parse()?,
                chain,
                key,
                Some(webtransport_path(config).into()),
                serializers,
            )
            .await?;
            listener.disable_raw_streams();
            let hash_server = cert_hash_server(config, &listener.certificate).await?;
            return Ok(Self::WebTransport(listener, hash_server));
        }
        Ok(Self::Stream(StreamListener::bind(router, config).await?))
    }

    async fn bind_shared(router: Router, quic: &Transport, webtransport: &Transport) -> Result<Self> {
        let tls = quic.tls.as_ref().ok_or("QUIC requires a TLS certificate and key")?;
        let (certificates, key) = tls_identity(tls)?;
        let quic_identity = Identity { certificates, key };
        let (certificates, key) = webtransport_identity(webtransport)?;
        let webtransport_identity = Identity { certificates, key };
        let mut listener = quic_webtransport::Listener::bind(
            router,
            quic.address.parse()?,
            (quic_identity, codecs(quic)),
            (webtransport_identity, codecs(webtransport)),
            Some(webtransport_path(webtransport).into()),
        )
        .await?;
        listener.quic.disable_raw_streams();
        listener.webtransport.disable_raw_streams();
        let hash_server = cert_hash_server(webtransport, &listener.webtransport.certificate).await?;
        Ok(Self::Shared(Box::new(listener), hash_server))
    }

    /// The WebTransport URL of a listener serving `config`.
    pub fn webtransport_endpoint(&self, config: &Transport) -> String {
        format!("https://{}{}", self.address(), webtransport_path(config))
    }

    pub fn endpoints(&self, config: &Transport) -> (String, Option<String>) {
        let address = self.address();
        let (websocket, rawsocket) = match (config.listener.as_str(), config.tls.is_some()) {
            ("unix", false) => ("unix+ws", "unix"),
            ("unix", true) => return (address, None),
            (_, false) => ("ws", "rs"),
            (_, true) => ("wss", "rss"),
        };

        match config.kind.as_str() {
            "webtransport" => (self.webtransport_endpoint(config), None),
            "quic" => (format!("quic://{address}"), None),
            "yamux" => (self.yamux_endpoint(config), None),
            "rawsocket" => (format!("{rawsocket}://{address}"), None),
            "universal" => (
                format!("{websocket}://{address}"),
                Some(format!("{rawsocket}://{address}")),
            ),
            _ => (format!("{websocket}://{address}"), None),
        }
    }

    /// The yamux URL of a listener serving `config`.
    pub fn yamux_endpoint(&self, config: &Transport) -> String {
        let scheme = match (config.listener.as_str(), config.tls.is_some()) {
            ("unix", _) => "unix+yamux",
            (_, true) => "yamuxs",
            (_, false) => "yamux",
        };
        format!("{scheme}://{}", self.address())
    }

    fn address(&self) -> String {
        match self {
            Self::Stream(listener) => listener.address.clone(),
            Self::Quic(listener) => listener.local_addr.to_string(),
            Self::WebTransport(listener, _) => listener.local_addr.to_string(),
            Self::Shared(listener, _) => listener.local_addr().to_string(),
        }
    }

    /// The base64 SHA-256 fingerprint of a WebTransport certificate, for `--cert-hash`.
    pub fn certificate_hash(&self) -> Option<String> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use sha2::{Digest, Sha256};
        match self {
            Self::WebTransport(listener, _) => Some(STANDARD.encode(Sha256::digest(&listener.certificate))),
            Self::Shared(listener, _) => Some(STANDARD.encode(Sha256::digest(&listener.webtransport.certificate))),
            _ => None,
        }
    }

    pub fn cert_hash_address(&self) -> Option<std::net::SocketAddr> {
        match self {
            Self::WebTransport(_, Some(server)) | Self::Shared(_, Some(server)) => Some(server.address),
            _ => None,
        }
    }

    pub fn stop(&self) {
        if let Self::Stream(listener) = self {
            listener.stop.send_replace(true);
        }
    }

    pub async fn finish(self, drain_clients: bool) {
        match self {
            Self::Stream(mut listener) => {
                if let Some(task) = listener.task.take() {
                    let _ = task.await;
                }
            }
            listener if drain_clients => {
                // Keep the endpoint alive while WAMP GOODBYE is written and delivered.
                tokio::time::sleep(Duration::from_secs(1)).await;
                drop(listener);
            }
            _ => {}
        }
    }
}

enum Established {
    Yamux(BoxStream),
    Session(Box<dyn xconn::async_::peer::Peer>, SerializerID),
}

pub struct StreamListener {
    address: String,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    unix_path: Option<PathBuf>,
}

impl Drop for StreamListener {
    fn drop(&mut self) {
        self.stop.send_replace(true);

        if let Some(task) = &self.task {
            task.abort();
        }

        if let Some(path) = &self.unix_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

enum Socket {
    Tcp(tokio::net::TcpListener),
    #[cfg(unix)]
    Unix(tokio::net::UnixListener),
}

impl Socket {
    async fn accept(&self) -> std::io::Result<BoxStream> {
        match self {
            Self::Tcp(socket) => {
                let (stream, _) = socket.accept().await?;
                let _ = stream.set_nodelay(true);
                Ok(Box::new(stream))
            }

            #[cfg(unix)]
            Self::Unix(socket) => {
                let (stream, _) = socket.accept().await?;
                Ok(Box::new(stream))
            }
        }
    }
}

type TlsIdentity = (
    Vec<rustls::pki_types::CertificateDer<'static>>,
    rustls::pki_types::PrivateKeyDer<'static>,
);

fn webtransport_identity(config: &Transport) -> Result<TlsIdentity> {
    match &config.tls {
        Some(tls) => tls_identity(tls),
        None => self_signed_webtransport_identity(),
    }
}

fn webtransport_path(config: &Transport) -> &str {
    config.path.as_deref().unwrap_or(WEBTRANSPORT_PATH)
}

async fn cert_hash_server(config: &Transport, certificate: &[u8]) -> Result<Option<CertHashServer>> {
    Ok(match config.cert_hash_address {
        Some(address) => Some(CertHashServer::bind(address, certificate).await?),
        None => None,
    })
}

fn self_signed_webtransport_identity() -> Result<TlsIdentity> {
    let (cert, key) = generate_loopback_tls_identity(time::Duration::days(13))?;
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der());
    Ok((vec![cert.der().clone()], key.into()))
}

pub(super) fn generate_loopback_tls_identity(validity: time::Duration) -> Result<(rcgen::Certificate, rcgen::KeyPair)> {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)?;
    let mut params = rcgen::CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into(), "::1".into()])?;
    let now = time::OffsetDateTime::now_utc();
    params.not_before = now - time::Duration::minutes(1);
    params.not_after = now + validity;
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let cert = params.self_signed(&key)?;
    Ok((cert, key))
}

fn tls_identity(tls: &Tls) -> Result<TlsIdentity> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    let certificates = CertificateDer::pem_file_iter(&tls.cert)?.collect::<std::result::Result<Vec<_>, _>>()?;
    let key = match PrivateKeyDer::from_pem_file(&tls.key) {
        Err(rustls::pki_types::pem::Error::NoItemsFound) => return Err("TLS private key missing".into()),
        key => key?,
    };
    Ok((certificates, key))
}

pub fn tls_config(tls: &Tls) -> Result<Arc<rustls::ServerConfig>> {
    let (certificates, key) = tls_identity(tls)?;
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(certificates, key)?,
    ))
}

impl StreamListener {
    async fn bind(router: Router, config: &Transport) -> Result<Self> {
        // Parse credentials before reserving a socket, so startup errors unwind cleanly.
        let tls = config.tls.as_ref().map(tls_config).transpose()?.map(TlsAcceptor::from);
        let (socket, address, unix_path) = match config.listener.as_str() {
            "tcp" => {
                let socket = tokio::net::TcpListener::bind(&config.address).await?;
                let address = socket.local_addr()?.to_string();
                (Socket::Tcp(socket), address, None)
            }

            #[cfg(unix)]
            "unix" => {
                let socket = tokio::net::UnixListener::bind(&config.address)?;
                (
                    Socket::Unix(socket),
                    config.address.clone(),
                    Some(PathBuf::from(&config.address)),
                )
            }
            _ => return Err("unsupported listener".into()),
        };
        let (stop, mut stopped) = watch::channel(false);
        let config = config.clone();
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            let capacity = Arc::new(tokio::sync::Semaphore::new(1024));

            loop {
                tokio::select! {
                    biased;
                    _ = stopped.wait_for(|v| *v) => {
                        break;
                    }
                    Some(_) = sessions.join_next(), if !sessions.is_empty() => {}
                    incoming = socket.accept() => {
                        let stream = match incoming {
                            Ok(stream) => stream,
                            Err(error) => {
                                tracing::error!(%error,"listener accept failed");
                                break;
                            }
                        };
                        let Ok(permit) = capacity.clone().try_acquire_owned() else {
                            continue;
                        };
                        let router = router.clone();
                        let config = config.clone();
                        let tls = tls.clone();
                        sessions.spawn(async move {
                            let _permit = permit;
                            let establish = async {
                                let stream: BoxStream = if let Some(tls) = tls {
                                    Box::new(tls.accept(stream).await?)
                                } else {
                                    stream
                                };
                                let established = if config.yamux {
                                    match shared_port_protocol(stream).await? {
                                        Shared::Yamux(stream) => Established::Yamux(stream),
                                        Shared::Wamp(stream) => {
                                            let (peer, codec) = negotiate(stream, &config).await?;
                                            Established::Session(peer, codec)
                                        }
                                    }
                                } else if config.kind == "yamux" {
                                    Established::Yamux(stream)
                                } else {
                                    let (peer, codec) = negotiate(stream, &config).await?;
                                    Established::Session(peer, codec)
                                };
                                Result::Ok(established)
                            };

                            match tokio::time::timeout(Duration::from_secs(10), establish).await {
                                Ok(Ok(Established::Yamux(stream))) => {
                                    let _ = xconn::async_::yamux::serve_with_serializers(router, stream, &codecs(&config)).await;
                                }
                                Ok(Ok(Established::Session(peer, codec))) => {
                                    let _ = router.accept(peer, serializer(codec)).await;
                                }
                                Ok(Err(error)) => tracing::debug!(%error,"connection handshake rejected"),
                                Err(_) => tracing::debug!("connection handshake timed out"),
                            }
                        });
                    }
                }
            }
            // Router.close() queues GOODBYE first. Give established sessions time
            // to flush and receive the peer's acknowledgement before forcing close.
            let _ = tokio::time::timeout(Duration::from_secs(3), async {
                while sessions.join_next().await.is_some() {}
            })
            .await;
            sessions.abort_all();

            while sessions.join_next().await.is_some() {}
        });
        Ok(Self {
            address,
            stop,
            task: Some(task),
            unix_path,
        })
    }
}

fn codec(name: &str) -> SerializerID {
    match name {
        "json" => SerializerID::JSON,
        "cbor" => SerializerID::CBOR,
        _ => SerializerID::MSGPACK,
    }
}

fn codecs(config: &Transport) -> Vec<SerializerID> {
    config
        .serializers
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|name| codec(name))
        .collect()
}

enum Shared {
    Yamux(BoxStream),
    Wamp(BoxStream),
}

/// Tells yamux from WebSocket and RawSocket on a shared port by the first byte:
/// RawSocket starts with 0x7f and HTTP with a method name, so other HTTP requests
/// still get an HTTP reply. Yamux starts with its version byte, so anything else
/// goes to yamux, which checks it.
async fn shared_port_protocol(stream: BoxStream) -> Result<Shared> {
    use tokio::io::AsyncBufReadExt;
    let mut stream = tokio::io::BufReader::new(stream);
    let first = stream.fill_buf().await?.first().copied();
    let stream: BoxStream = Box::new(stream);
    Ok(match first {
        Some(byte) if byte == 0x7f || byte.is_ascii_alphabetic() => Shared::Wamp(stream),
        _ => Shared::Yamux(stream),
    })
}

async fn negotiate(
    stream: BoxStream,
    config: &Transport,
) -> Result<(Box<dyn xconn::async_::peer::Peer>, SerializerID)> {
    let mut stream = tokio::io::BufReader::new(stream);
    let websocket = if config.kind == "universal" {
        use tokio::io::AsyncBufReadExt;
        stream.fill_buf().await?.first() != Some(&0x7f)
    } else {
        config.kind == "websocket"
    };
    let allowed = codecs(config);

    if !websocket {
        use tokio::io::AsyncWriteExt;
        let mut header = [0; 4];
        stream.read_exact(&mut header).await?;
        let handshake = rs::receive_handshake(&header)?;
        let id = handshake.serializer_id();

        if !allowed.iter().any(|v| *v as u8 == id as u8) {
            stream.write_all(&[0x7f, 0x10, 0, 0]).await?;
            return Err("serializer disabled".into());
        }

        stream
            .write_all(&rs::send_handshake(&rs::Handshake::new(id, rs::DEFAULT_MAX_MSG_SIZE))?)
            .await?;
        return Ok((
            RawSocketPeer::from_stream(Box::new(stream), rs::DEFAULT_MAX_MSG_SIZE, handshake.max_message_size()),
            id,
        ));
    }

    let selected = Arc::new(Mutex::new(None));
    let output = selected.clone();

    #[allow(clippy::result_large_err)]
    let callback = move |request: &tungstenite::handshake::server::Request,
                         mut response: tungstenite::handshake::server::Response|
          -> std::result::Result<_, tungstenite::handshake::server::ErrorResponse> {
        let proposed = request
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let found = proposed.split(',').map(str::trim).find_map(|name| {
            let id = match name {
                "wamp.2.json" => SerializerID::JSON,
                "wamp.2.cbor" => SerializerID::CBOR,
                "wamp.2.msgpack" => SerializerID::MSGPACK,
                _ => return None,
            };
            allowed.iter().any(|v| *v as u8 == id as u8).then_some((name, id))
        });

        if let Some((name, id)) = found {
            response
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", name.parse().unwrap());
            *output.lock().unwrap() = Some(id);
            Ok(response)
        } else {
            Err(tungstenite::http::Response::builder()
                .status(400)
                .body(Some("enabled WAMP subprotocol required".into()))
                .unwrap())
        }
    };
    let ws = tokio_tungstenite::accept_hdr_async(stream, callback).await?;
    let id = selected.lock().unwrap().take().ok_or("missing serializer")?;
    let (writer, reader) = ws.split();
    Ok((
        WebSocketPeer::new(reader, writer, !matches!(id, SerializerID::JSON)),
        id,
    ))
}
