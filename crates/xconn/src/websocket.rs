use super::ping::PingState;
use crate::peer::Peer;
use crate::{Error, TRANSPORT_WEB_SOCKET, TransportType};
use async_trait::async_trait;
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use std::sync::Arc;
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{Mutex, watch},
};
use tokio_tungstenite::WebSocketStream;
use tungstenite::Message;

// Tungstenite zero-fills the read buffer on each read, including for small RPCs.
pub(crate) fn config() -> tungstenite::protocol::WebSocketConfig {
    tungstenite::protocol::WebSocketConfig::default().read_buffer_size(8 * 1024)
}

pub struct WebSocketPeer<S> {
    reader: Mutex<SplitStream<WebSocketStream<S>>>,
    writer: Mutex<SplitSink<WebSocketStream<S>, Message>>,
    binary: bool,
    closed: watch::Sender<bool>,
    pings: Arc<PingState>,
}

impl<S> std::fmt::Debug for WebSocketPeer<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WebSocketPeer")
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> WebSocketPeer<S> {
    #[allow(clippy::new_ret_no_self)]
    pub fn new(
        reader: SplitStream<WebSocketStream<S>>,
        writer: SplitSink<WebSocketStream<S>, Message>,
        binary: bool,
    ) -> Box<dyn Peer> {
        Box::new(Self {
            reader: Mutex::new(reader),
            writer: Mutex::new(writer),
            binary,
            closed: watch::channel(false).0,
            pings: Arc::new(PingState::default()),
        })
    }
}

#[async_trait]
impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> Peer for WebSocketPeer<S> {
    fn kind(&self) -> TransportType {
        TRANSPORT_WEB_SOCKET
    }

    fn can_ping(&self) -> bool {
        true
    }

    async fn ping(&self, timeout: Option<Duration>) -> Result<Duration, Error> {
        if *self.closed.borrow() {
            return Err(Error::new("connection closed"));
        }

        let ping = self.pings.start();
        let payload = ping.payload;
        ping.wait(timeout, async {
            self.writer
                .lock()
                .await
                .send(Message::Ping(payload.to_vec().into()))
                .await
                .map_err(|e| Error::new(e.to_string()))
        })
        .await
    }

    async fn read(&self) -> Result<Vec<u8>, Error> {
        let mut reader = self.reader.lock().await;
        let mut closed = self.closed.subscribe();

        loop {
            let msg = tokio::select! {
                _ = closed.wait_for(|v| *v) => {
                    return Err(Error::new("connection closed"));
                }
                msg = reader.next() => msg
                    .ok_or_else(|| Error::new("websocket closed"))?
                    .map_err(|e| Error::new(e.to_string()))?,
            };

            match msg {
                Message::Text(v) if !self.binary => return Ok(v.as_bytes().to_vec()),
                Message::Binary(v) if self.binary => return Ok(v.to_vec()),
                Message::Ping(_) => {
                    self.writer
                        .lock()
                        .await
                        .flush()
                        .await
                        .map_err(|e| Error::new(e.to_string()))?;
                }
                Message::Pong(payload) => self.pings.pong(&payload),
                Message::Close(_) => return Err(Error::new("websocket closed")),
                _ => return Err(Error::new("unexpected websocket message type")),
            }
        }
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
        self.write_batch(vec![data]).await
    }

    /// Queue each frame, then flush once.
    async fn write_batch(&self, messages: Vec<Vec<u8>>) -> Result<(), Error> {
        if *self.closed.borrow() {
            return Err(Error::new("connection closed"));
        }

        let error = |e: tungstenite::Error| Error::new(e.to_string());
        let mut writer = self.writer.lock().await;

        for data in messages {
            let msg = if self.binary {
                Message::Binary(data.into())
            } else {
                match String::from_utf8(data) {
                    Ok(text) => Message::Text(text.into()),
                    Err(e) => {
                        // Frames before this one still reach the peer.
                        writer.flush().await.map_err(error)?;
                        return Err(Error::new(e.to_string()));
                    }
                }
            };
            writer.feed(msg).await.map_err(error)?;
        }

        writer.flush().await.map_err(error)
    }

    async fn close(&self) -> Result<(), Error> {
        self.closed.send_replace(true);
        self.pings.close();
        self.writer
            .lock()
            .await
            .close()
            .await
            .map_err(|e| Error::new(e.to_string()))
    }
}
