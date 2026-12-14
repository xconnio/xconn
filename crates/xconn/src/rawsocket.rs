use super::ping::PingState;
use crate::peer::Peer;
use crate::{Error, Serializer, TRANSPORT_RAW_SOCKET, TransportType};
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::sync::{Mutex, watch};
use wampproto::serializers::codec::Codec;
use wampproto::transports::rawsocket as rs;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {
    /// Returns the concrete stream, so a relay can use a transport-specific fast path.
    /// On a `BoxStream`, call [`concrete`] instead: the box is a `Stream` too and
    /// would return itself.
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any;
}

pub fn concrete(stream: &mut BoxStream) -> &mut dyn std::any::Any {
    (**stream).as_any_mut()
}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Stream for T {
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}
pub type BoxStream = Box<dyn Stream>;

/// Messages up to this size are copied behind their header and sent with their neighbours in
/// one write; larger ones are written as they are.
const COALESCE_MAX: usize = 16 * 1024;
/// Coalesced bytes written at once.
const COALESCE_BUFFER: usize = 64 * 1024;
/// Bytes read ahead, so a busy connection reads several messages per system call. Every
/// connection keeps this buffer, so it stays small.
const READ_BUFFER: usize = 8 * 1024;

pub struct RawSocketPeer {
    reader: Mutex<BufReader<ReadHalf<BoxStream>>>,
    writer: Mutex<WriteHalf<BoxStream>>,
    receive_limit: usize,
    send_limit: usize,
    closed: watch::Sender<bool>,
    pings: Arc<PingState>,
    /// Frames written while writes are held, with their headers.
    held: std::sync::Mutex<Option<Vec<u8>>>,
}

impl RawSocketPeer {
    pub fn from_stream(stream: BoxStream, receive_limit: usize, send_limit: usize) -> Box<dyn Peer> {
        let (reader, writer) = tokio::io::split(stream);
        Box::new(Self {
            reader: Mutex::new(BufReader::with_capacity(READ_BUFFER, reader)),
            writer: Mutex::new(writer),
            receive_limit,
            send_limit,
            closed: watch::channel(false).0,
            pings: Arc::new(PingState::default()),
            held: std::sync::Mutex::new(None),
        })
    }
}

#[async_trait]
impl Peer for RawSocketPeer {
    fn send_limit(&self) -> usize {
        self.send_limit.min(rs::MAX_MESSAGE_LENGTH)
    }

    fn kind(&self) -> TransportType {
        TRANSPORT_RAW_SOCKET
    }

    fn can_ping(&self) -> bool {
        true
    }

    async fn ping(&self, timeout: Option<Duration>) -> Result<Duration, Error> {
        let ping = self.pings.start();
        if *self.closed.borrow() {
            return Err(Error::new("connection closed"));
        }

        let payload = ping.payload;
        ping.wait(timeout, async {
            let mut writer = self.writer.lock().await;
            writer
                .write_all(&rs::send_message_header(&rs::MessageHeader::new(
                    rs::Message::Ping,
                    payload.len(),
                )))
                .await
                .map_err(|e| Error::new(e.to_string()))?;
            writer.write_all(&payload).await.map_err(|e| Error::new(e.to_string()))
        })
        .await
    }

    async fn read(&self) -> Result<Vec<u8>, Error> {
        let mut reader = self.reader.lock().await;
        let mut closed = self.closed.subscribe();

        loop {
            let read = async {
                let mut raw = [0; 4];
                reader
                    .read_exact(&mut raw)
                    .await
                    .map_err(|e| Error::new(e.to_string()))?;
                let header = rs::receive_message_header(&raw).map_err(Error::from)?;

                if header.length() > self.receive_limit {
                    return Err(Error::new("rawsocket receive limit exceeded"));
                }

                let mut payload = vec![0; header.length()];
                reader
                    .read_exact(&mut payload)
                    .await
                    .map_err(|e| Error::new(e.to_string()))?;
                Ok::<_, Error>((header, payload))
            };
            let (header, payload) = tokio::select! {
                result = read => result?,
                _ = closed.wait_for(|v| *v) => {
                    return Err(Error::new("connection closed"));
                }
            };

            match header.kind() {
                rs::Message::Wamp => return Ok(payload),
                rs::Message::Ping => {
                    let mut writer = self.writer.lock().await;
                    let header = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Pong, payload.len()));
                    writer.write_all(&header).await.map_err(|e| Error::new(e.to_string()))?;
                    writer
                        .write_all(&payload)
                        .await
                        .map_err(|e| Error::new(e.to_string()))?;
                }
                rs::Message::Pong => self.pings.pong(&payload),
            }
        }
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
        if let Some(held) = self.held.lock().unwrap().as_mut() {
            if data.len() > self.send_limit() {
                return Err(Error::new("rawsocket send limit exceeded"));
            }
            held.extend_from_slice(&rs::send_message_header(&rs::MessageHeader::new(
                rs::Message::Wamp,
                data.len(),
            )));
            held.extend_from_slice(&data);
            return Ok(());
        }
        self.write_batch(vec![data]).await
    }

    fn try_read(&self) -> Option<Result<Vec<u8>, Error>> {
        use tokio::io::AsyncBufRead;
        let mut reader = self.reader.try_lock().ok()?;
        let buffered = reader.buffer();
        let header = rs::receive_message_header(buffered.get(..4)?).ok()?;
        // Anything else, a ping or a message over the limit, is left to `read`.
        if !matches!(header.kind(), rs::Message::Wamp) || header.length() > self.receive_limit {
            return None;
        }
        let payload = buffered.get(4..4 + header.length())?.to_vec();
        std::pin::Pin::new(&mut *reader).consume(4 + header.length());
        Some(Ok(payload))
    }

    fn hold_writes(&self) {
        self.held.lock().unwrap().get_or_insert_with(Vec::new);
    }

    async fn flush(&self) -> Result<(), Error> {
        // Writes keep joining the held bytes until the writer is ours, so none can overtake them.
        let mut writer = self.writer.lock().await;
        let Some(held) = self.held.lock().unwrap().take() else {
            return Ok(());
        };
        if held.is_empty() {
            return Ok(());
        }
        writer.write_all(&held).await.map_err(|e| Error::new(e.to_string()))
    }

    async fn write_batch(&self, messages: Vec<Vec<u8>>) -> Result<(), Error> {
        if *self.closed.borrow() {
            return Err(Error::new("connection closed"));
        }

        let limit = self.send_limit();
        let error = |e: std::io::Error| Error::new(e.to_string());
        let mut writer = self.writer.lock().await;
        let mut buffer = Vec::new();

        for data in &messages {
            if data.len() > limit {
                // Messages before this one still reach the peer.
                writer.write_all(&buffer).await.map_err(error)?;
                return Err(Error::new("rawsocket send limit exceeded"));
            }

            let header = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Wamp, data.len()));
            buffer.extend_from_slice(&header);

            if data.len() > COALESCE_MAX {
                writer.write_all(&buffer).await.map_err(error)?;
                writer.write_all(data).await.map_err(error)?;
                buffer.clear();
                continue;
            }

            buffer.extend_from_slice(data);

            if buffer.len() >= COALESCE_BUFFER {
                writer.write_all(&buffer).await.map_err(error)?;
                buffer.clear();
            }
        }

        if !buffer.is_empty() {
            writer.write_all(&buffer).await.map_err(error)?;
        }

        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        self.closed.send_replace(true);
        self.pings.close();
        self.writer
            .lock()
            .await
            .shutdown()
            .await
            .map_err(|e| Error::new(e.to_string()))
    }
}

pub async fn client_handshake(mut stream: BoxStream, serializer: Codec) -> Result<Box<dyn Peer>, Error> {
    let raw = rs::send_handshake(&rs::Handshake::new(serializer, rs::DEFAULT_MAX_MSG_SIZE))?;
    stream.write_all(&raw).await.map_err(|e| Error::new(e.to_string()))?;
    let mut raw = [0; 4];
    stream
        .read_exact(&mut raw)
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    let hs = rs::receive_handshake(&raw)?;

    if hs.codec() != serializer {
        return Err(Error::new("server selected a different serializer"));
    }

    Ok(RawSocketPeer::from_stream(
        stream,
        rs::DEFAULT_MAX_MSG_SIZE,
        hs.max_message_size(),
    ))
}

pub async fn server_handshake(stream: BoxStream) -> Result<(Box<dyn Peer>, Codec), Error> {
    server_handshake_with_serializers(stream, &[]).await
}

pub(crate) async fn server_handshake_with_serializers(
    mut stream: BoxStream,
    serializers: &[Codec],
) -> Result<(Box<dyn Peer>, Codec), Error> {
    let mut raw = [0; 4];
    stream
        .read_exact(&mut raw)
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    server_handshake_header(stream, raw, serializers).await
}

pub(crate) async fn server_handshake_header(
    mut stream: BoxStream,
    raw: [u8; 4],
    serializers: &[Codec],
) -> Result<(Box<dyn Peer>, Codec), Error> {
    let hs = rs::receive_handshake(&raw)?;
    if !serializers.is_empty() && !serializers.contains(&hs.codec()) {
        stream
            .write_all(&[rs::MAGIC, 0x10, 0, 0])
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        stream.shutdown().await.map_err(|e| Error::new(e.to_string()))?;
        return Err(Error::new("serializer disabled"));
    }
    let response = rs::send_handshake(&rs::Handshake::new(hs.codec(), rs::DEFAULT_MAX_MSG_SIZE))?;
    stream
        .write_all(&response)
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    Ok((
        RawSocketPeer::from_stream(stream, rs::DEFAULT_MAX_MSG_SIZE, hs.max_message_size()),
        hs.codec(),
    ))
}

pub async fn connect_rawsocket(uri: &str, serializer: Box<dyn Serializer>) -> Result<Box<dyn Peer>, Error> {
    let url = url::Url::parse(uri).map_err(|e| Error::new(e.to_string()))?;
    let stream: BoxStream = match url.scheme() {
        "rs" | "tcp" => {
            let stream = tokio::net::TcpStream::connect((
                url.host_str()
                    .ok_or_else(|| Error::new("missing host"))?
                    .trim_matches(['[', ']']),
                url.port().ok_or_else(|| Error::new("missing port"))?,
            ))
            .await
            .map_err(|e| Error::new(e.to_string()))?;
            stream.set_nodelay(true).map_err(|e| Error::new(e.to_string()))?;
            Box::new(stream)
        }
        #[cfg(unix)]
        "unix" | "unix+rs" => Box::new(
            tokio::net::UnixStream::connect(url.path())
                .await
                .map_err(|e| Error::new(e.to_string()))?,
        ),
        _ => return Err(Error::new("unsupported RawSocket scheme")),
    };
    client_handshake(stream, serializer.codec()).await
}

impl std::fmt::Debug for RawSocketPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RawSocketPeer")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn messages_before_an_oversized_one_are_written() {
        let (near, far) = tokio::io::duplex(1024);
        let sender = RawSocketPeer::from_stream(Box::new(near), 1024, 8);
        let receiver = RawSocketPeer::from_stream(Box::new(far), 1024, 1024);

        let sent = sender.write_batch(vec![b"first".to_vec(), b"too large".to_vec()]).await;
        assert!(sent.is_err());
        assert_eq!(receiver.read().await.unwrap(), b"first");
    }

    #[tokio::test]
    async fn held_writes_are_sent_in_order_on_flush() {
        let (near, far) = tokio::io::duplex(1024);
        let sender = RawSocketPeer::from_stream(Box::new(near), 1024, 1024);
        let receiver = RawSocketPeer::from_stream(Box::new(far), 1024, 1024);

        sender.hold_writes();
        sender.write(b"first".to_vec()).await.unwrap();
        sender.write(b"second".to_vec()).await.unwrap();
        let early = tokio::time::timeout(std::time::Duration::from_millis(50), receiver.read()).await;
        assert!(early.is_err(), "held writes were sent before the flush");

        sender.flush().await.unwrap();
        assert_eq!(receiver.read().await.unwrap(), b"first");
        // The second message arrived with the first, so it is read without waiting.
        assert_eq!(receiver.try_read().unwrap().unwrap(), b"second");
        assert!(receiver.try_read().is_none());

        // Writes after a flush are no longer held.
        sender.write(b"third".to_vec()).await.unwrap();
        assert_eq!(receiver.read().await.unwrap(), b"third");
    }
}
