//! Network listeners for the shared router runtime.
use super::{rawsocket::server_handshake, router::Router, websocket::WebSocketPeer};
use crate::{Error, Serializer};
use futures_util::StreamExt;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::JoinHandle,
};
use tungstenite::handshake::server::{ErrorResponse, Request, Response};
use wampproto::serializers::codec::Codec;

/// Default number of concurrent handshakes per TCP listener.
pub const MAX_PENDING_HANDSHAKES: usize = 1024;

pub async fn bind_tcp(addr: impl tokio::net::ToSocketAddrs) -> std::io::Result<TcpListener> {
    fn bind(addr: SocketAddr) -> std::io::Result<TcpListener> {
        let socket = if addr.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        #[cfg(not(windows))]
        socket.set_reuseaddr(true)?;
        socket.bind(addr)?;
        socket.listen(4096)
    }

    let mut error = None;
    for addr in tokio::net::lookup_host(addr).await? {
        match bind(addr) {
            Ok(listener) => return Ok(listener),
            Err(err) => error = Some(err),
        }
    }
    Err(error.unwrap_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "address did not resolve")))
}

pub type WebSocketProtocols = Arc<dyn Fn() -> Result<Vec<String>, Error> + Send + Sync>;

/// Start small for idle sessions. Tungstenite grows the buffer to fit incoming frames.
pub fn websocket_config() -> tungstenite::protocol::WebSocketConfig {
    crate::websocket::config().read_buffer_size(2 * 1024)
}

pub fn websocket_protocols() -> Vec<String> {
    Codec::ALL.map(|codec| codec.subprotocol().to_string()).to_vec()
}

pub fn select_websocket_protocol<'a>(offered: &'a str, supported: &[String]) -> Option<&'a str> {
    offered
        .split(',')
        .map(str::trim)
        .find(|protocol| Codec::from_subprotocol(protocol).is_some() && supported.iter().any(|value| value == protocol))
}

#[derive(Clone)]
enum Transport {
    RawSocket,
    WebSocket,
    #[cfg(feature = "yamux")]
    Yamux(Option<Arc<rustls::ServerConfig>>),
}

pub struct Server {
    pub local_addr: SocketAddr,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        self.task.abort();
    }
}

impl Server {
    pub fn close(&self) {
        self.stop.send_replace(true);
    }

    pub async fn rawsocket(router: Router, addr: SocketAddr) -> Result<Self, Error> {
        Self::listen(router, addr, Transport::RawSocket, None).await
    }

    pub async fn websocket(router: Router, addr: SocketAddr) -> Result<Self, Error> {
        Self::listen(router, addr, Transport::WebSocket, None).await
    }

    pub async fn websocket_with_protocols(
        router: Router,
        addr: SocketAddr,
        protocols: WebSocketProtocols,
    ) -> Result<Self, Error> {
        Self::listen(router, addr, Transport::WebSocket, Some(protocols)).await
    }

    #[cfg(feature = "yamux")]
    pub async fn yamux(router: Router, addr: SocketAddr) -> Result<Self, Error> {
        Self::listen(router, addr, Transport::Yamux(None), None).await
    }

    #[cfg(feature = "yamux")]
    pub async fn yamux_tls(router: Router, addr: SocketAddr, tls: Arc<rustls::ServerConfig>) -> Result<Self, Error> {
        Self::listen(router, addr, Transport::Yamux(Some(tls)), None).await
    }

    #[allow(clippy::result_large_err)] // Required by tungstenite's callback signature.
    async fn listen(
        router: Router,
        addr: SocketAddr,
        transport: Transport,
        protocols: Option<WebSocketProtocols>,
    ) -> Result<Self, Error> {
        let listener = bind_tcp(addr).await.map_err(|e| Error::new(e.to_string()))?;
        let local_addr = listener.local_addr().map_err(|e| Error::new(e.to_string()))?;
        let (stop, mut stopped) = watch::channel(false);
        let task = tokio::spawn(async move {
            let router = Arc::new(router);
            let mut connections = tokio::task::JoinSet::new();
            let handshakes = Arc::new(Semaphore::new(router.max_pending_handshakes()));

            loop {
                tokio::select! {
                    _ = stopped.wait_for(|v| *v) => {
                        break;
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                    (permit, incoming) = async {
                        let permit = handshakes.clone().acquire_owned().await.unwrap();
                        (permit, listener.accept().await)
                    } => {
                        let Ok((stream, _)) = incoming else { break };
                        let _ = stream.set_nodelay(true);
                        let router = router.clone();
                        let protocols = protocols.clone();
                        let transport = transport.clone();
                        connections.spawn(serve_connection(router, stream, transport, protocols, Some(permit)));
                    }
                }
            }

            connections.abort_all();

            while connections.join_next().await.is_some() {}
        });
        Ok(Self { local_addr, stop, task })
    }
}

#[allow(clippy::result_large_err)]
async fn serve_connection<S>(
    router: Arc<Router>,
    stream: S,
    transport: Transport,
    protocols: Option<WebSocketProtocols>,
    permit: Option<OwnedSemaphorePermit>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    // Box handshake futures so the largest handshake does not inflate every parked TCP task.
    #[cfg(feature = "yamux")]
    if let Transport::Yamux(tls) = transport {
        let stream: super::rawsocket::BoxStream = match tls {
            Some(config) => {
                let stream = tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    Box::pin(tokio_rustls::TlsAcceptor::from(config).accept(stream)),
                )
                .await;
                let Ok(Ok(stream)) = stream else { return };
                Box::new(stream)
            }
            None => Box::new(stream),
        };
        drop(permit);
        let _ = super::yamux::serve((*router).clone(), stream).await;
        return;
    }
    let websocket = matches!(transport, Transport::WebSocket);
    let session = async {
        if websocket {
            let selected = Arc::new(Mutex::new(None));
            let output = selected.clone();
            let protocols_provider = protocols;
            let callback = move |request: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
                let protocols = request
                    .headers()
                    .get("Sec-WebSocket-Protocol")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                let supported = match &protocols_provider {
                    Some(provider) => provider().unwrap_or_default(),
                    None => websocket_protocols(),
                };
                let found = select_websocket_protocol(protocols, &supported)
                    .and_then(|protocol| Some((protocol, Codec::from_subprotocol(protocol)?)));

                if let Some((protocol, id)) = found {
                    response
                        .headers_mut()
                        .insert("Sec-WebSocket-Protocol", protocol.parse().unwrap());
                    *output.lock().unwrap() = Some(id);
                    Ok(response)
                } else {
                    Err(tungstenite::http::Response::builder()
                        .status(400)
                        .body(Some("WAMP subprotocol required".into()))
                        .unwrap())
                }
            };
            let ws = tokio_tungstenite::accept_hdr_async_with_config(stream, callback, Some(websocket_config()))
                .await
                .map_err(|e| Error::new(e.to_string()))?;
            let id = selected
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| Error::new("missing serializer"))?;
            let (writer, reader) = ws.split();
            Ok::<_, Error>((
                WebSocketPeer::new(reader, writer, id.is_binary()),
                Box::new(id) as Box<dyn Serializer>,
            ))
        } else {
            let (peer, id) = server_handshake(Box::new(stream)).await?;
            Ok((peer, Box::new(id) as Box<dyn Serializer>))
        }
    };

    if let Ok(Ok((peer, serializer))) =
        tokio::time::timeout(std::time::Duration::from_secs(10), Box::pin(session)).await
    {
        let _ = router
            .accept_transport(peer, serializer, Default::default(), permit)
            .await;
    }
}

#[cfg(unix)]
pub struct UnixServer {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    path: std::path::PathBuf,
    identity: (u64, u64),
}

#[cfg(unix)]
impl UnixServer {
    fn socket_identity(path: &std::path::Path) -> std::io::Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::symlink_metadata(path)?;
        Ok((metadata.dev(), metadata.ino()))
    }

    pub fn close(&self) {
        self.stop.send_replace(true);
    }

    pub async fn listen(router: Router, path: &str, websocket: bool) -> Result<Self, Error> {
        let transport = if websocket {
            Transport::WebSocket
        } else {
            Transport::RawSocket
        };
        Self::listen_transport(router, path, transport).await
    }

    #[cfg(feature = "yamux")]
    pub async fn yamux(router: Router, path: &str) -> Result<Self, Error> {
        Self::listen_transport(router, path, Transport::Yamux(None)).await
    }

    async fn listen_transport(router: Router, path: &str, transport: Transport) -> Result<Self, Error> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        if let Ok(metadata) = std::fs::symlink_metadata(path) {
            if !metadata.file_type().is_socket() {
                return Err(Error::new("listener path is not a Unix socket"));
            }

            match tokio::net::UnixStream::connect(path).await {
                Ok(_) => return Err(Error::new("Unix socket is already listening")),
                Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {}
                Err(err) => return Err(Error::new(err.to_string())),
            }

            let current = Self::socket_identity(path.as_ref()).map_err(|e| Error::new(e.to_string()))?;
            if current != (metadata.dev(), metadata.ino()) {
                return Err(Error::new("Unix socket changed while checking the listener"));
            }
            std::fs::remove_file(path).map_err(|e| Error::new(e.to_string()))?;
        }

        let listener = tokio::net::UnixListener::bind(path).map_err(|e| Error::new(e.to_string()))?;
        let path = std::path::PathBuf::from(path);
        let identity = Self::socket_identity(&path).map_err(|e| Error::new(e.to_string()))?;
        let (stop, mut stopped) = watch::channel(false);
        let task = tokio::spawn(async move {
            let router = Arc::new(router);
            let mut connections = tokio::task::JoinSet::new();

            loop {
                tokio::select! {
                    _ = stopped.wait_for(|value| *value) => break,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {},
                    incoming = listener.accept() => {
                        let Ok((stream, _)) = incoming else {
                            break;
                        };
                        let router = router.clone();
                        let transport = transport.clone();
                        connections.spawn(serve_connection(router, stream, transport, None, None));
                    }
                }
            }

            connections.abort_all();

            while connections.join_next().await.is_some() {}
        });
        Ok(Self {
            stop,
            task,
            path,
            identity,
        })
    }
}

#[cfg(unix)]
impl Drop for UnixServer {
    fn drop(&mut self) {
        self.close();
        self.task.abort();
        if Self::socket_identity(&self.path).is_ok_and(|identity| identity == self.identity) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
