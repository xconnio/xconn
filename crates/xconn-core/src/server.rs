//! Network listeners for the shared router runtime.
use super::{
    rawsocket::server_handshake,
    router::{ConnectionSlot, Router},
    websocket::WebSocketPeer,
};
use crate::{Error, peer::TransportPeer};
use futures_util::StreamExt;
use std::{net::SocketAddr, sync::Arc};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::JoinHandle,
};
use tungstenite::handshake::server::{ErrorResponse, Request, Response};
use wampproto::serializers::codec::Codec;

/// Wait for an accept loop to drop the sender it owns.
pub(crate) async fn ended(mut accepting: watch::Receiver<()>) {
    while accepting.changed().await.is_ok() {}
}

/// Whether the system lacked descriptors or buffers for a connection. The listener itself still works.
fn exhausted(error: &std::io::Error) -> bool {
    #[cfg(not(windows))]
    let codes = [23, 24, 55, 105]; // ENFILE, EMFILE, and ENOBUFS on Apple systems and Linux.
    #[cfg(windows)]
    let codes = [10024, 10055]; // WSAEMFILE and WSAENOBUFS.
    error.kind() == std::io::ErrorKind::OutOfMemory || error.raw_os_error().is_some_and(|code| codes.contains(&code))
}

/// Whether only the incoming connection failed. Linux also reports its pending network errors.
fn connection_failed(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;

    #[cfg(any(target_os = "linux", target_os = "android"))]
    // ENONET, EPROTO, ENOPROTOOPT, EOPNOTSUPP and EHOSTDOWN, which have no error kind of their own.
    if matches!(error.raw_os_error(), Some(64 | 71 | 92 | 95 | 112)) {
        return true;
    }
    matches!(
        error.kind(),
        ConnectionAborted | ConnectionReset | HostUnreachable | Interrupted | NetworkDown | NetworkUnreachable
    )
}

/// Accept the next connection, and return an error only if the listener's socket failed.
pub async fn accept_next<T, F: Future<Output = std::io::Result<T>>>(
    mut accept: impl FnMut() -> F,
) -> std::io::Result<T> {
    loop {
        match accept().await {
            Err(error) if connection_failed(&error) => {}
            Err(error) if exhausted(&error) => {
                tracing::warn!("listener: {error}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
}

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
    websocket_protocols_for(&Codec::ALL)
}

/// Include io.xconn.1 only when the listener can serve at least one WAMP codec.
pub fn websocket_protocols_for(codecs: &[Codec]) -> Vec<String> {
    let mut protocols = Vec::with_capacity(codecs.len() + 1);
    #[cfg(feature = "yamux")]
    if !codecs.is_empty() {
        protocols.push(crate::yamux_websocket::PROTOCOL.to_owned());
    }
    protocols.extend(codecs.iter().map(|codec| codec.subprotocol().to_owned()));
    protocols
}

pub fn select_websocket_protocol<'a>(offered: &'a str, supported: &[String]) -> Option<&'a str> {
    offered.split(',').map(str::trim).find(|protocol| {
        if !supported.iter().any(|value| value == protocol) {
            return false;
        }
        #[cfg(feature = "yamux")]
        if *protocol == crate::yamux_websocket::PROTOCOL {
            return supported.iter().any(|name| Codec::from_subprotocol(name).is_some());
        }
        Codec::from_subprotocol(protocol).is_some()
    })
}

/// The protocol selected by the WebSocket upgrade.
pub enum WebSocketConnection {
    Session(Box<dyn TransportPeer>, Codec),
    #[cfg(feature = "yamux")]
    Yamux(crate::rawsocket::BoxStream, Vec<Codec>),
}

/// Negotiate the first supported protocol in client preference order. On a
/// multiplexed connection, check the serializer on every WAMP stream.
#[allow(clippy::result_large_err)]
pub async fn accept_websocket<S>(
    stream: S,
    protocols: impl FnOnce() -> Vec<String> + Unpin,
) -> Result<WebSocketConnection, Error>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut selected = None;
    let callback = |request: &Request, mut response: Response| -> Result<Response, ErrorResponse> {
        let supported = protocols();
        let offered = request
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let Some(name) = select_websocket_protocol(offered, &supported) else {
            return Err(tungstenite::http::Response::builder()
                .status(400)
                .body(Some("enabled WebSocket subprotocol required".into()))
                .unwrap());
        };
        response
            .headers_mut()
            .insert("Sec-WebSocket-Protocol", name.parse().unwrap());
        selected = Some((Codec::from_subprotocol(name), supported));
        Ok(response)
    };
    let ws = tokio_tungstenite::accept_hdr_async_with_config(stream, callback, Some(websocket_config()))
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    let (codec, _supported) = selected.ok_or_else(|| Error::new("missing WebSocket subprotocol"))?;
    #[cfg(feature = "yamux")]
    if codec.is_none() {
        let allowed = _supported
            .iter()
            .filter_map(|name| Codec::from_subprotocol(name))
            .collect();
        return Ok(WebSocketConnection::Yamux(
            Box::new(crate::yamux_websocket::Socket::new(ws)),
            allowed,
        ));
    }
    let id = codec.ok_or_else(|| Error::new("missing serializer"))?;
    let (writer, reader) = ws.split();
    Ok(WebSocketConnection::Session(
        WebSocketPeer::new(reader, writer, id.is_binary()),
        id,
    ))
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
    accepting: watch::Receiver<()>,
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

    /// Resolves once the listener no longer accepts connections, because it was closed or its
    /// socket failed. The future does not keep the listener open.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + 'static {
        crate::server::ended(self.accepting.clone())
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
        let (running, accepting) = watch::channel(());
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
                        (permit, accept_next(|| listener.accept()).await)
                    } => {
                        let Ok((stream, peer)) = incoming else { break };
                        let Some(slot) = router.admit_connection(Some(peer.ip())) else { continue };
                        let _ = stream.set_nodelay(true);
                        let router = router.clone();
                        let protocols = protocols.clone();
                        let transport = transport.clone();
                        connections.spawn(serve_connection(router, stream, slot, transport, protocols, Some(permit)));
                    }
                }
            }

            // The address is free again once `stopped` resolves.
            drop(listener);
            drop(running);
            connections.abort_all();

            while connections.join_next().await.is_some() {}
        });
        Ok(Self {
            local_addr,
            stop,
            accepting,
            task,
        })
    }
}

#[allow(clippy::result_large_err)]
async fn serve_connection<S>(
    router: Arc<Router>,
    stream: S,
    slot: ConnectionSlot,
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
        let _ = super::yamux::serve_from((*router).clone(), stream, &[], slot.client()).await;
        return;
    }
    let websocket = matches!(transport, Transport::WebSocket);
    let session = async {
        if websocket {
            accept_websocket(stream, move || match protocols {
                Some(provider) => provider().unwrap_or_default(),
                None => websocket_protocols(),
            })
            .await
        } else {
            let (peer, id) = server_handshake(Box::new(stream)).await?;
            Ok(WebSocketConnection::Session(peer, id))
        }
    };

    match tokio::time::timeout(std::time::Duration::from_secs(10), Box::pin(session)).await {
        Ok(Ok(WebSocketConnection::Session(peer, codec))) => {
            let _ = router.accept_from(peer, Box::new(codec), slot.client(), permit).await;
        }
        #[cfg(feature = "yamux")]
        Ok(Ok(WebSocketConnection::Yamux(stream, allowed))) => {
            drop(permit);
            let _ = super::yamux::serve_from((*router).clone(), stream, &allowed, slot.client()).await;
        }
        _ => {}
    }
}

#[cfg(unix)]
pub struct UnixServer {
    stop: watch::Sender<bool>,
    accepting: watch::Receiver<()>,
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

    /// Resolves once the listener no longer accepts connections, because it was closed or its
    /// socket failed. The future does not keep the listener open.
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + 'static {
        crate::server::ended(self.accepting.clone())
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
        let (running, accepting) = watch::channel(());
        let task = tokio::spawn(async move {
            let router = Arc::new(router);
            let mut connections = tokio::task::JoinSet::new();

            loop {
                tokio::select! {
                    _ = stopped.wait_for(|value| *value) => break,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {},
                    incoming = accept_next(|| listener.accept()) => {
                        let Ok((stream, _)) = incoming else {
                            break;
                        };
                        let Some(slot) = router.admit_connection(None) else { continue };
                        let router = router.clone();
                        let transport = transport.clone();
                        connections.spawn(serve_connection(router, stream, slot, transport, None, None));
                    }
                }
            }

            // The address is free again once `stopped` resolves.
            drop(listener);
            drop(running);
            connections.abort_all();

            while connections.join_next().await.is_some() {}
        });
        Ok(Self {
            stop,
            accepting,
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
