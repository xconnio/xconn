use super::ping::PingState;
use crate::Error;
use crate::peer::Peer;
use async_trait::async_trait;
use futures_util::{
    FutureExt, SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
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
    writes_remaining: AtomicUsize,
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
            writes_remaining: AtomicUsize::new(0),
            binary,
            closed: watch::channel(false).0,
            pings: Arc::new(PingState::default()),
        })
    }
}

#[async_trait]
impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> Peer for WebSocketPeer<S> {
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

    fn try_read(&self) -> Option<Result<Vec<u8>, Error>> {
        if self.writes_remaining.load(Ordering::Relaxed) == 0 {
            return None;
        }
        self.read().now_or_never()
    }

    fn hold_writes(&self) {
        // Larger bursts can stall short RPC pipelines. Stop draining ready frames
        // after eight writes so the session flushes and wakes the remote reader.
        self.writes_remaining.store(8, Ordering::Relaxed);
    }

    async fn flush(&self) -> Result<(), Error> {
        self.writes_remaining.store(0, Ordering::Relaxed);
        self.writer
            .lock()
            .await
            .flush()
            .await
            .map_err(|e| Error::new(e.to_string()))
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

        if self
            .writes_remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
        {
            return Ok(());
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
