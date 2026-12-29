use super::ping::PingState;
use crate::peer::TransportPeer;
use crate::{Error, Serializer};
use async_trait::async_trait;
use std::io;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf};
use tokio::sync::Mutex;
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
/// Bytes read ahead, so a busy connection reads several messages per system call. The buffer is
/// on the stack, so it stays small.
const READ_BUFFER: usize = 8 * 1024;
/// The most memory a connection keeps for read-ahead bytes while it waits for a message.
const IDLE_BUFFER: usize = 512;

/// Reads ahead like a `BufReader`, but an idle connection holds no read buffer.
struct Reader {
    stream: ReadHalf<BoxStream>,
    /// Bytes read ahead; those before `start` have been consumed.
    ahead: Vec<u8>,
    start: usize,
}

impl Reader {
    fn buffered(&self) -> &[u8] {
        &self.ahead[self.start..]
    }

    /// Waits for more bytes and adds them to the buffered ones.
    async fn fill(&mut self) -> io::Result<()> {
        self.ahead.drain(..self.start);
        self.start = 0;
        if self.ahead.capacity() > IDLE_BUFFER {
            self.ahead.shrink_to_fit();
        }

        std::future::poll_fn(|cx| {
            let mut bytes = [const { MaybeUninit::uninit() }; READ_BUFFER];
            let mut bytes = ReadBuf::uninit(&mut bytes);
            ready!(Pin::new(&mut self.stream).poll_read(cx, &mut bytes))?;
            if bytes.filled().is_empty() {
                return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()));
            }
            self.ahead.extend_from_slice(bytes.filled());
            Poll::Ready(Ok(()))
        })
        .await
    }

    async fn header(&mut self) -> io::Result<[u8; 4]> {
        loop {
            if let Some(header) = self.buffered().first_chunk() {
                let header = *header;
                self.start += header.len();
                return Ok(header);
            }
            self.fill().await?;
        }
    }

    async fn payload(&mut self, length: usize) -> io::Result<Vec<u8>> {
        let mut payload = Vec::with_capacity(length);
        loop {
            let missing = length - payload.len();
            let buffered = self.buffered();
            let taken = &buffered[..buffered.len().min(missing)];
            payload.extend_from_slice(taken);
            self.start += taken.len();

            let missing = length - payload.len();
            if missing == 0 {
                return Ok(payload);
            }
            // Read the bulk of a large message straight into place.
            if missing >= READ_BUFFER {
                let filled = payload.len();
                payload.resize(length, 0);
                self.stream.read_exact(&mut payload[filled..]).await?;
                return Ok(payload);
            }
            self.fill().await?;
        }
    }
}

pub struct RawSocketPeer {
    reader: Mutex<Reader>,
    writer: Mutex<WriteHalf<BoxStream>>,
    receive_limit: usize,
    send_limit: usize,
    pings: Arc<PingState>,
    /// Frames written while writes are held, with their headers.
    held: std::sync::Mutex<Option<Vec<u8>>>,
}

impl RawSocketPeer {
    pub fn from_stream(stream: BoxStream, receive_limit: usize, send_limit: usize) -> Box<dyn TransportPeer> {
        let (reader, writer) = tokio::io::split(stream);
        Box::new(Self {
            reader: Mutex::new(Reader {
                stream: reader,
                ahead: Vec::new(),
                start: 0,
            }),
            writer: Mutex::new(writer),
            receive_limit,
            send_limit,
            pings: Arc::new(PingState::default()),
            held: std::sync::Mutex::new(None),
        })
    }
}

#[async_trait]
impl TransportPeer for RawSocketPeer {
    fn send_limit(&self) -> usize {
        self.send_limit.min(rs::MAX_MESSAGE_LENGTH)
    }

    fn can_ping(&self) -> bool {
        true
    }

    async fn ping(&self, timeout: Option<Duration>) -> Result<Duration, Error> {
        let ping = self.pings.start();
        if self.pings.is_closed() {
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

        loop {
            let read = async {
                let raw = reader.header().await.map_err(|e| Error::new(e.to_string()))?;
                let header = rs::receive_message_header(&raw).map_err(Error::from)?;

                if header.length() > self.receive_limit {
                    return Err(Error::new("rawsocket receive limit exceeded"));
                }

                let payload = reader
                    .payload(header.length())
                    .await
                    .map_err(|e| Error::new(e.to_string()))?;
                Ok::<_, Error>((header, payload))
            };
            let (header, payload) = tokio::select! {
                result = read => result?,
                _ = self.pings.closed() => {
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
        let mut reader = self.reader.try_lock().ok()?;
        let buffered = reader.buffered();
        let header = rs::receive_message_header(buffered.get(..4)?).ok()?;
        // Anything else, a ping or a message over the limit, is left to `read`.
        if !matches!(header.kind(), rs::Message::Wamp) || header.length() > self.receive_limit {
            return None;
        }
        let payload = buffered.get(4..4 + header.length())?.to_vec();
        reader.start += 4 + header.length();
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
        if self.pings.is_closed() {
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
        self.pings.close();
        self.writer
            .lock()
            .await
            .shutdown()
            .await
            .map_err(|e| Error::new(e.to_string()))
    }

    async fn drain(&self, limit: Duration) {
        let _ = tokio::time::timeout(limit, async {
            let mut reader = self.reader.lock().await;
            loop {
                reader.start = reader.ahead.len();
                if reader.fill().await.is_err() {
                    return;
                }
            }
        })
        .await;
        // The stream is dropped with both of its halves. Leave a disconnected one in its place.
        let disconnected: BoxStream = Box::new(tokio::io::duplex(1).0);
        let (reader, writer) = tokio::io::split(disconnected);
        *self.reader.lock().await = Reader {
            stream: reader,
            ahead: Vec::new(),
            start: 0,
        };
        *self.writer.lock().await = writer;
    }
}

pub async fn client_handshake(mut stream: BoxStream, serializer: Codec) -> Result<Box<dyn TransportPeer>, Error> {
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

pub async fn server_handshake(stream: BoxStream) -> Result<(Box<dyn TransportPeer>, Codec), Error> {
    server_handshake_with_serializers(stream, &[]).await
}

pub(crate) async fn server_handshake_with_serializers(
    mut stream: BoxStream,
    serializers: &[Codec],
) -> Result<(Box<dyn TransportPeer>, Codec), Error> {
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
) -> Result<(Box<dyn TransportPeer>, Codec), Error> {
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

pub async fn connect_rawsocket(uri: &str, serializer: Box<dyn Serializer>) -> Result<Box<dyn TransportPeer>, Error> {
    connect_rawsocket_with_tls(uri, serializer, None).await
}

/// Connect to a RawSocket URL. `tls` decides which server certificates an `rss://` URL trusts;
/// without it, the system's certificate authorities apply.
pub(crate) async fn connect_rawsocket_with_tls(
    uri: &str,
    serializer: Box<dyn Serializer>,
    tls: Option<rustls::ClientConfig>,
) -> Result<Box<dyn TransportPeer>, Error> {
    let uri = crate::common::uri::Uri::parse(uri)?;
    let stream: BoxStream = match uri.scheme {
        "rs" | "tcp" | "rss" => {
            let host = uri.host()?;
            let stream = super::tcp_connect(host, uri.port.ok_or_else(|| Error::new("missing port"))?).await?;
            if uri.scheme == "rss" {
                let tls = match tls {
                    Some(tls) => tls,
                    None => crate::common::tls::system_config()?,
                };
                let name =
                    rustls::pki_types::ServerName::try_from(host.to_owned()).map_err(|e| Error::new(e.to_string()))?;
                Box::new(
                    tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls))
                        .connect(name, stream)
                        .await
                        .map_err(|e| Error::new(e.to_string()))?,
                )
            } else {
                Box::new(stream)
            }
        }
        #[cfg(unix)]
        "unix" | "unix+rs" => Box::new(super::unix_connect(uri.path).await?),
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

    #[tokio::test]
    async fn messages_of_any_size_survive_read_ahead() {
        let (near, far) = tokio::io::duplex(64 * 1024);
        let sender = RawSocketPeer::from_stream(Box::new(near), 1024, 1 << 20);
        let receiver = RawSocketPeer::from_stream(Box::new(far), 1 << 20, 1024);

        let lengths = [0, 1, READ_BUFFER - 4, READ_BUFFER, 3, 5 * READ_BUFFER + 7, 100_000, 2];
        let messages: Vec<_> = lengths.iter().map(|&length| vec![length as u8; length]).collect();
        let expected = messages.clone();
        let sending = tokio::spawn(async move { sender.write_batch(messages).await });
        for message in expected {
            assert_eq!(receiver.read().await.unwrap(), message);
        }
        sending.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn an_idle_reader_keeps_no_large_buffer() {
        let (mut near, far) = tokio::io::duplex(READ_BUFFER);
        let mut reader = Reader {
            stream: tokio::io::split(Box::new(far) as BoxStream).0,
            ahead: Vec::new(),
            start: 0,
        };
        near.write_all(&[7; 4097]).await.unwrap();
        assert_eq!(reader.payload(4096).await.unwrap(), [7; 4096]);

        let waiting = tokio::time::timeout(std::time::Duration::from_millis(20), reader.header()).await;
        assert!(waiting.is_err());
        assert!(reader.ahead.capacity() <= IDLE_BUFFER);
        near.write_all(&[1, 2, 3]).await.unwrap();
        assert_eq!(reader.header().await.unwrap(), [7, 1, 2, 3]);
    }
}
