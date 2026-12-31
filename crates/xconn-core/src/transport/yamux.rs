//! WAMP over yamux on Unix sockets, TCP, or TLS.
use super::{
    rawsocket::BoxStream,
    reuse::{Handshake, Transport},
};
use crate::{Error, Serializer, router::Router, session::Session};
use futures_util::future::poll_fn;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc};
use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use wampproto::{authenticators::authenticator::ClientAuthenticator, serializers::codec::Codec};
use xconn_framing::yamux;

/// How long a connection without streams stays open, like the idle timeout of a QUIC connection.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

// Yamux requires the connection driver to keep polling, independently of any
// application stream's reads and writes. No mutex guard is held across an await.
type Socket = yamux::Connection<tokio_util::compat::Compat<tokio::io::BufStream<BoxStream>>>;
type Shared = Arc<Mutex<Option<Socket>>>;

struct Driver(tokio::task::JoinHandle<()>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Owner(Shared);

impl Drop for Owner {
    fn drop(&mut self) {
        self.0.lock().unwrap().take();
    }
}

#[derive(Clone)]
struct Connection {
    socket: Shared,
    progress: Arc<Notify>,
    incoming: Arc<AsyncMutex<mpsc::Receiver<BoxStream>>>,
    driver: Arc<Driver>,
}

impl Connection {
    fn new(stream: BoxStream, mode: yamux::Mode) -> Self {
        // Yamux writes the header and payload separately and flushes each frame.
        // Buffer small frames so one socket operation can handle both parts.
        let socket = Arc::new(Mutex::new(Some(yamux::Connection::new(
            tokio::io::BufStream::with_capacity(1024, 1024, stream).compat(),
            mode,
        ))));
        let (sender, incoming) = mpsc::channel(yamux::MAX_STREAMS);
        let owner = Owner(socket.clone());
        let progress = Arc::new(Notify::new());
        let wake = progress.clone();
        let driver = tokio::spawn(async move {
            let _owner = owner;
            loop {
                let incoming = tokio::select! {
                    _ = wake.notified() => continue,
                    incoming = poll_fn(|cx| match _owner.0.lock().unwrap().as_mut() {
                        Some(connection) => connection.poll_next_inbound(cx),
                        None => std::task::Poll::Ready(None),
                    }) => incoming,
                };
                match incoming {
                    Some(Ok(stream)) => {
                        if sender.try_send(Box::new(stream.compat()) as BoxStream).is_err() {
                            break;
                        }
                    }
                    Some(Err(_)) | None => break,
                }
            }
        });
        Self {
            socket,
            progress,
            incoming: Arc::new(AsyncMutex::new(incoming)),
            driver: Arc::new(Driver(driver)),
        }
    }

    #[cfg(feature = "rpc-streams")]
    fn opener(&self, incoming: bool) -> crate::peer::StreamOpener {
        let connection = self.clone();
        Arc::new(move || {
            let connection = connection.clone();
            Box::pin(async move {
                if incoming {
                    connection
                        .accept()
                        .await
                        .ok_or_else(|| Error::new("yamux connection closed"))
                } else {
                    connection.open().await.map_err(|e| Error::new(e.to_string()))
                }
            })
        })
    }

    async fn open(&self) -> Result<BoxStream, yamux::ConnectionError> {
        let stream = poll_fn(|cx| match self.socket.lock().unwrap().as_mut() {
            Some(connection) => connection.poll_new_outbound(cx),
            None => std::task::Poll::Ready(Err(yamux::ConnectionError::Closed)),
        })
        .await?;
        // Opening a stream mutates yamux outside the driver poll. Wake it so
        // the newly added command receiver is polled even on an idle socket.
        self.progress.notify_one();
        Ok(Box::new(stream.compat()))
    }

    async fn accept(&self) -> Option<BoxStream> {
        self.incoming.lock().await.recv().await
    }

    fn close(&self) {
        self.socket.lock().unwrap().take();
        self.driver.0.abort();
    }
}

pub(crate) async fn handshake(stream: BoxStream, codec: Codec) -> Result<Handshake, Error> {
    let connection = Connection::new(stream, yamux::Mode::Client);
    Transport::Yamux(ClientConnection {
        #[cfg(feature = "rpc-streams")]
        streams: crate::stream_ids::Streams::client(connection.opener(false), connection.opener(true)),
        connection,
    })
    .shared()
    .handshake(codec)
    .await
}

pub(crate) struct ClientConnection {
    connection: Connection,
    #[cfg(feature = "rpc-streams")]
    pub(super) streams: Arc<crate::stream_ids::Streams>,
}

// RPC openers retain driver handles even on a closed Session. Only the pool
// and live WAMP streams own the physical connection.
impl Drop for ClientConnection {
    fn drop(&mut self) {
        self.connection.close();
    }
}

impl ClientConnection {
    pub(crate) fn closed(&self) -> bool {
        self.connection.socket.lock().unwrap().is_none()
    }

    pub(super) async fn open(&self) -> Result<BoxStream, yamux::ConnectionError> {
        self.connection.open().await
    }
}

/// Serve a single yamux connection. The listener owns this future and all
/// logical-stream tasks, including their cancellation on listener shutdown.
/// It closes a connection that has had no streams for 30 seconds.
pub async fn serve(router: Router, stream: BoxStream) -> Result<(), Error> {
    serve_with_serializers(router, stream, &[]).await
}

/// Serve a yamux connection with an optional serializer allowlist.
pub async fn serve_with_serializers(router: Router, stream: BoxStream, serializers: &[Codec]) -> Result<(), Error> {
    serve_from(router, stream, serializers, None).await
}

/// Serve a yamux connection from `client`, so the authentication rate limit applies to its sessions.
pub async fn serve_from(
    router: Router,
    stream: BoxStream,
    serializers: &[Codec],
    client: Option<std::net::IpAddr>,
) -> Result<(), Error> {
    let serializers: Arc<[Codec]> = serializers.into();
    let connection = Connection::new(stream, yamux::Mode::Server);
    let transport = crate::router::SessionTransport {
        client,
        authenticated: None,
        #[cfg(feature = "rpc-streams")]
        streams: Some(crate::stream_ids::Streams::new(connection.opener(false))),
    };
    let mut streams = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            incoming = connection.accept() => {
                let Some(stream) = incoming else { break };
                let router = router.clone();
                let serializers = serializers.clone();
                let transport = transport.clone();
                streams.spawn(async move {
                    let _ = super::multiplex::serve_stream(router, stream, transport, &serializers).await;
                });
            }
            Some(_) = streams.join_next(), if !streams.is_empty() => {}
            // Nothing else notices a client that vanished without a session.
            _ = tokio::time::sleep(IDLE_TIMEOUT), if streams.is_empty() => break,
        }
    }
    connection.close();
    streams.abort_all();
    while streams.join_next().await.is_some() {}
    Ok(())
}

pub(crate) async fn connect_uri(
    uri: &str,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
    tls: Option<rustls::ClientConfig>,
    slot: Option<super::reuse::Dial>,
) -> Result<Session, Error> {
    let uri = crate::common::uri::Uri::parse(uri)?;
    let stream: BoxStream = match uri.scheme {
        #[cfg(unix)]
        "unix+yamux" => Box::new(super::unix_connect(uri.path).await?),
        "yamux" | "yamuxs" => {
            let host = uri.host()?;
            let port = uri.port.ok_or_else(|| Error::new("missing port"))?;
            let stream = super::tcp_connect_keepalive(host, port).await?;
            if uri.scheme == "yamuxs" {
                let tls = match tls {
                    Some(tls) => tls,
                    None => crate::common::tls::client_config(host)?,
                };
                let name =
                    rustls::pki_types::ServerName::try_from(host.to_owned()).map_err(|e| Error::new(e.to_string()))?;
                Box::new(
                    tokio_rustls::TlsConnector::from(Arc::new(tls))
                        .connect(name, stream)
                        .await
                        .map_err(|e| Error::new(e.to_string()))?,
                )
            } else {
                Box::new(stream)
            }
        }
        _ => return Err(Error::new("unsupported yamux URI")),
    };
    let handshake = handshake(stream, serializer.codec()).await?;
    handshake.connection.publish(slot);
    handshake.join(realm, serializer, auth).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_blocked_stream_does_not_stop_another_stream_and_half_close_preserves_reply() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (a, b) = tokio::io::duplex(4096);
            let client = Connection::new(Box::new(a), yamux::Mode::Client);
            let server = Connection::new(Box::new(b), yamux::Mode::Server);
            let mut outgoing = client.open().await.unwrap();
            outgoing.write_all(b"x").await.unwrap();
            let mut incoming = server.accept().await.unwrap();
            let sending = tokio::spawn(async move {
                outgoing.write_all(&vec![42; 2 * 1024 * 1024]).await.unwrap();
                outgoing.shutdown().await.unwrap();
                let mut reply = Vec::new();
                outgoing.read_to_end(&mut reply).await.unwrap();
                reply
            });
            // Leave the first stream unread, exhausting its receive window.
            let mut control = client.open().await.unwrap();
            control.write_all(b"ping").await.unwrap();
            let mut remote_control = server.accept().await.unwrap();
            let mut ping = [0; 4];
            remote_control.read_exact(&mut ping).await.unwrap();
            assert_eq!(&ping, b"ping");
            remote_control.write_all(b"pong").await.unwrap();
            control.read_exact(&mut ping).await.unwrap();
            assert_eq!(&ping, b"pong");
            let mut payload = Vec::new();
            incoming.read_to_end(&mut payload).await.unwrap();
            assert_eq!(payload.len(), 1 + 2 * 1024 * 1024);
            assert_eq!(payload[0], b'x');
            assert!(payload[1..].iter().all(|byte| *byte == 42));
            incoming.write_all(b"complete").await.unwrap();
            incoming.shutdown().await.unwrap();
            assert_eq!(sending.await.unwrap(), b"complete");
            client.close();
            server.close();
        })
        .await
        .unwrap();
    }
}
