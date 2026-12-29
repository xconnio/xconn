#[cfg(feature = "rpc-streams")]
pub use super::stream_ids::Streams;
use crate::Error;
use async_trait::async_trait;
use std::fmt::Debug;
#[cfg(feature = "rpc-streams")]
use std::{pin::Pin, sync::Arc};
use tokio::sync::{Mutex, mpsc, watch};

/// Opens a byte stream on a session's authenticated transport.
#[cfg(feature = "rpc-streams")]
pub type StreamOpener =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<super::rawsocket::BoxStream, Error>> + Send>> + Send + Sync>;

#[async_trait]
pub trait TransportPeer: Debug + Send + Sync {
    /// Maximum encoded message size the remote peer accepts, if known.
    fn send_limit(&self) -> usize {
        usize::MAX
    }

    /// Optional RPC stream carrier bound to this peer's authenticated session.
    #[cfg(feature = "rpc-streams")]
    fn streams(&self) -> Option<Arc<Streams>> {
        None
    }

    /// Returns true if `ping` is supported.
    fn can_ping(&self) -> bool {
        false
    }

    /// Returns true for a peer in the same process, which has no network connection.
    fn in_process(&self) -> bool {
        false
    }

    async fn ping(&self, _timeout: Option<std::time::Duration>) -> Result<std::time::Duration, Error> {
        Err(Error::new("ping is not supported by this transport"))
    }

    async fn read(&self) -> Result<Vec<u8>, Error>;

    async fn write(&self, data: Vec<u8>) -> Result<(), Error>;

    /// Write messages in order. Transports override this to send them with fewer writes.
    async fn write_batch(&self, messages: Vec<Vec<u8>>) -> Result<(), Error> {
        for data in messages {
            self.write(data).await?;
        }

        Ok(())
    }

    fn try_write(&self, _data: Vec<u8>) -> Result<bool, Error> {
        Ok(false)
    }

    /// Returns the next message if it has already been received, without waiting for one.
    fn try_read(&self) -> Option<Result<Vec<u8>, Error>> {
        None
    }

    /// Holds back writes until `flush`, so they go out together.
    fn hold_writes(&self) {}

    /// Sends the writes held back since `hold_writes`.
    async fn flush(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }

    /// After `close`, discards incoming data until the remote peer closes its side too or
    /// `limit` passes, then releases the stream even if this peer is kept.
    async fn drain(&self, _limit: std::time::Duration) {}
}

#[derive(Debug)]
pub struct MemoryPeer {
    incoming: Mutex<mpsc::Receiver<Vec<u8>>>,
    outgoing: mpsc::Sender<Vec<u8>>,
    closed: watch::Sender<bool>,
    remote_closed: watch::Receiver<bool>,
    #[cfg(feature = "rpc-streams")]
    streams: Option<Arc<Streams>>,
}

impl MemoryPeer {
    pub fn pair(capacity: usize) -> (Box<dyn TransportPeer>, Box<dyn TransportPeer>) {
        let (a, b) = Self::channels(capacity);
        (Box::new(a), Box::new(b))
    }

    pub(crate) fn routed_pair(capacity: usize) -> (Box<dyn TransportPeer>, Box<dyn TransportPeer>) {
        let (a, b) = Self::channels(capacity);
        #[cfg(feature = "rpc-streams")]
        let (a, b) = {
            let (client, server) = Streams::memory_pair();
            (
                Self {
                    streams: Some(client),
                    ..a
                },
                Self {
                    streams: Some(server),
                    ..b
                },
            )
        };
        (Box::new(a), Box::new(b))
    }

    fn channels(capacity: usize) -> (Self, Self) {
        let (at, ar) = mpsc::channel(capacity.max(1));
        let (bt, br) = mpsc::channel(capacity.max(1));
        let (ac, aw) = watch::channel(false);
        let (bc, bw) = watch::channel(false);
        (
            Self {
                #[cfg(feature = "rpc-streams")]
                streams: None,
                incoming: Mutex::new(ar),
                outgoing: bt,
                closed: ac,
                remote_closed: bw,
            },
            Self {
                #[cfg(feature = "rpc-streams")]
                streams: None,
                incoming: Mutex::new(br),
                outgoing: at,
                closed: bc,
                remote_closed: aw,
            },
        )
    }

    /// Returns the unsent frame only when the channel is full.
    fn send_if_ready(&self, data: Vec<u8>) -> Result<Option<Vec<u8>>, Error> {
        if *self.closed.borrow() || *self.remote_closed.borrow() {
            return Err(Error::new("connection closed"));
        }

        match self.outgoing.try_send(data) {
            Ok(()) => Ok(None),
            Err(mpsc::error::TrySendError::Full(data)) => Ok(Some(data)),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Error::new("connection closed")),
        }
    }
}

#[async_trait]
impl TransportPeer for MemoryPeer {
    #[cfg(feature = "rpc-streams")]
    fn streams(&self) -> Option<Arc<Streams>> {
        self.streams.clone()
    }

    fn in_process(&self) -> bool {
        true
    }

    async fn read(&self) -> Result<Vec<u8>, Error> {
        let mut local = self.closed.subscribe();
        let mut remote = self.remote_closed.clone();
        let mut incoming = self.incoming.lock().await;
        tokio::select! {
            biased;
            _ = local.wait_for(|v| *v) => Err(Error::new("connection closed")),
            data = incoming.recv() => data.ok_or_else(|| Error::new("connection closed")),
            _ = remote.wait_for(|v| *v) => Err(Error::new("connection closed")),
        }
    }

    fn try_write(&self, data: Vec<u8>) -> Result<bool, Error> {
        Ok(self.send_if_ready(data)?.is_none())
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
        // Keep Tokio's cooperative scheduling when try_send skips the async send.
        tokio::task::consume_budget().await;
        let Some(data) = self.send_if_ready(data)? else {
            return Ok(());
        };

        let mut local = self.closed.subscribe();
        let mut remote = self.remote_closed.clone();
        tokio::select! {
            result = self.outgoing.send(data) => result.map_err(|_| Error::new("connection closed")),
            _ = local.wait_for(|v| *v) => Err(Error::new("connection closed")),
            _ = remote.wait_for(|v| *v) => Err(Error::new("connection closed")),
        }
    }

    async fn close(&self) -> Result<(), Error> {
        self.closed.send_replace(true);
        Ok(())
    }
}
