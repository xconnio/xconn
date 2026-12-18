//! Connection-local RPC streams. Each end assigns its own sequence of IDs.
use super::{peer::StreamOpener, rawsocket::BoxStream};
use crate::{Error, Value};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
    time::timeout,
};

const MAX_ID: u64 = (1 << 53) - 1;
const LIMIT: usize = 8192;
const WAIT: Duration = Duration::from_secs(30);
pub(crate) const KEY: &str = "$s";

pub(crate) fn reference(id: u64) -> Value {
    Value::Dict(HashMap::from([(KEY.into(), Value::Int(id as i64))]))
}

pub(crate) fn id(value: &Value) -> Result<Option<u64>, Error> {
    let Value::Dict(fields) = value else { return Ok(None) };
    if fields.len() != 1 {
        return Ok(None);
    }
    match fields.get(KEY) {
        None => Ok(None),
        Some(Value::Int(n)) if (*n as u64) <= MAX_ID => Ok(Some(*n as u64)),
        Some(Value::UInt(n)) if *n <= MAX_ID => Ok(Some(*n)),
        _ => Err(Error::new("invalid RPC stream ID")),
    }
}

fn header(mut id: u64, bytes: &mut [u8; 9]) -> &[u8] {
    bytes[0] = 1;
    let mut n = 1;
    while id >= 128 {
        bytes[n] = id as u8 | 128;
        id >>= 7;
        n += 1;
    }
    bytes[n] = id as u8;
    &bytes[..=n]
}

pub(crate) async fn read_id(stream: &mut BoxStream) -> Result<u64, Error> {
    let mut id = 0;
    for shift in (0..53).step_by(7) {
        let byte = stream.read_u8().await.map_err(|e| Error::new(e.to_string()))?;
        id |= u64::from(byte & 127) << shift;
        if byte < 128 {
            if id > MAX_ID || (shift > 0 && byte == 0) {
                break;
            }
            return Ok(id);
        }
    }
    Err(Error::new("invalid RPC stream ID"))
}

enum Pending {
    Stream(BoxStream, tokio::task::AbortHandle),
    Request(Option<oneshot::Sender<BoxStream>>),
}

/// RPC stream IDs and pending associations shared by one connection.
pub struct Streams {
    open: StreamOpener,
    next: AtomicU64,
    pending: Mutex<HashMap<u64, Pending>>,
    reader: Mutex<Option<tokio::task::AbortHandle>>,
}

impl std::fmt::Debug for Streams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Streams").finish_non_exhaustive()
    }
}

impl Drop for Streams {
    fn drop(&mut self) {
        if let Some(reader) = self.reader.get_mut().unwrap() {
            reader.abort();
        }
    }
}

impl Streams {
    pub fn new(open: StreamOpener) -> Arc<Self> {
        Arc::new(Self {
            open,
            next: AtomicU64::new(0),
            pending: Mutex::default(),
            reader: Mutex::default(),
        })
    }

    async fn read_prefix(stream: &mut BoxStream) -> Result<u64, Error> {
        timeout(Duration::from_secs(10), async {
            if stream.read_u8().await.map_err(|e| Error::new(e.to_string()))? != 1 {
                return Err(Error::new("expected an RPC stream"));
            }
            read_id(stream).await
        })
        .await
        .map_err(|_| Error::new("stream header timeout"))?
    }

    /// Match a transport stream with its positional argument or result.
    pub async fn receive(self: &Arc<Self>, mut stream: BoxStream) -> Result<(), Error> {
        let id = Self::read_prefix(&mut stream).await?;
        self.arrive(id, stream);
        Ok(())
    }

    pub(crate) async fn offer(&self) -> Result<(Value, BoxStream), Error> {
        let id = self.allocate_ids(1)?;
        Ok((reference(id), self.open(id).await?))
    }

    pub(crate) async fn accept(&self, value: &Value) -> Result<BoxStream, Error> {
        self.take(id(value)?.ok_or_else(|| Error::new("argument is not a stream"))?)
            .await
    }

    #[cfg(feature = "router")]
    pub(crate) fn memory_pair() -> (Arc<Self>, Arc<Self>) {
        use tokio::sync::mpsc;
        fn endpoint(tx: mpsc::Sender<BoxStream>, rx: mpsc::Receiver<BoxStream>) -> Arc<Streams> {
            let rx = Arc::new(tokio::sync::Mutex::new(rx));
            Streams::client(
                Arc::new(move || {
                    let tx = tx.clone();
                    Box::pin(async move {
                        let (local, remote) = tokio::io::duplex(64 * 1024);
                        tx.try_send(Box::new(remote)).map_err(|e| Error::new(e.to_string()))?;
                        Ok(Box::new(local) as BoxStream)
                    })
                }),
                Arc::new(move || {
                    let rx = rx.clone();
                    Box::pin(async move {
                        rx.lock()
                            .await
                            .recv()
                            .await
                            .ok_or_else(|| Error::new("stream connection closed"))
                    })
                }),
            )
        }
        let (a, ar) = mpsc::channel(LIMIT);
        let (b, br) = mpsc::channel(LIMIT);
        (endpoint(a, br), endpoint(b, ar))
    }

    #[cfg(any(feature = "router", feature = "quic", feature = "webtransport", feature = "yamux"))]
    pub(crate) fn client(open: StreamOpener, accept: StreamOpener) -> Arc<Self> {
        let streams = Self::new(open);
        let weak = Arc::downgrade(&streams);
        let reader = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    incoming = accept(), if tasks.len() < LIMIT => {
                        let Ok(mut stream) = incoming else { break };
                        let weak = weak.clone();
                        tasks.spawn(async move {
                            if let Ok(id) = Self::read_prefix(&mut stream).await
                                && let Some(streams) = weak.upgrade()
                            {
                                streams.arrive(id, stream);
                            }
                        });
                    }
                    Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                }
            }
            if let Some(streams) = weak.upgrade() {
                streams.pending.lock().unwrap().clear();
            }
        });
        *streams.reader.lock().unwrap() = Some(reader.abort_handle());
        streams
    }

    pub(crate) fn allocate_ids(&self, count: usize) -> Result<u64, Error> {
        self.next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(count as u64).filter(|&next| next <= MAX_ID + 1)
            })
            .map_err(|_| Error::new("RPC stream IDs exhausted"))
    }

    pub(crate) async fn open(&self, id: u64) -> Result<BoxStream, Error> {
        let mut stream = (self.open)().await?;
        stream
            .write_all(header(id, &mut [0; 9]))
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        Ok(stream)
    }

    pub(crate) fn arrive(self: &Arc<Self>, id: u64, stream: BoxStream) {
        let mut pending = self.pending.lock().unwrap();
        let full = pending.len() >= LIMIT;
        match pending.get_mut(&id) {
            Some(Pending::Request(sender)) => {
                if let Some(tx) = sender.take() {
                    let _ = tx.send(stream);
                }
            }
            Some(_) => {}
            None if !full => {
                let weak = Arc::downgrade(self);
                let expiry = tokio::spawn(async move {
                    tokio::time::sleep(WAIT).await;
                    if let Some(streams) = weak.upgrade() {
                        let mut pending = streams.pending.lock().unwrap();
                        if matches!(pending.get(&id), Some(Pending::Stream(_, task)) if task.id() == tokio::task::id())
                        {
                            pending.remove(&id);
                        }
                    }
                });
                pending.insert(id, Pending::Stream(stream, expiry.abort_handle()));
            }
            None => {}
        }
    }

    pub(crate) async fn take(&self, id: u64) -> Result<BoxStream, Error> {
        let rx = {
            let mut pending = self.pending.lock().unwrap();
            if matches!(pending.get(&id), Some(Pending::Request(_))) {
                return Err(Error::new("duplicate RPC stream reference"));
            }
            if let Some(Pending::Stream(stream, expiry)) = pending.remove(&id) {
                expiry.abort();
                return Ok(stream);
            }
            if pending.len() >= LIMIT {
                return Err(Error::new("too many pending RPC streams"));
            }
            let (tx, rx) = oneshot::channel();
            pending.insert(id, Pending::Request(Some(tx)));
            rx
        };
        struct Waiting<'a>(&'a Streams, u64);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.pending.lock().unwrap().remove(&self.1);
            }
        }
        let _waiting = Waiting(self, id);
        timeout(WAIT, rx)
            .await
            .map_err(|_| Error::new("RPC stream association timeout"))?
            .map_err(|_| Error::new("RPC stream closed"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn streams() -> Arc<Streams> {
        Streams::new(Arc::new(|| unreachable!()))
    }

    #[tokio::test]
    async fn stream_ids_are_canonical_and_bounded() {
        for id in [0, 1, 127, 128, 300, 16383, 16384, 1 << 32, MAX_ID] {
            let mut bytes = [0; 9];
            let prefix = header(id, &mut bytes);
            assert_eq!(prefix[0], 1);
            let mut input: BoxStream = Box::new(std::io::Cursor::new(prefix[1..].to_vec()));
            assert_eq!(read_id(&mut input).await.unwrap(), id);
        }
        assert_eq!(header(300, &mut [0; 9]), [1, 0xac, 2]);
        for bytes in [
            vec![128],
            vec![128, 0],
            vec![255; 8],
            vec![128, 128, 128, 128, 128, 128, 128, 16],
        ] {
            let mut input: BoxStream = Box::new(std::io::Cursor::new(bytes));
            assert!(read_id(&mut input).await.is_err());
        }
        let streams = streams();
        streams.next.store(MAX_ID, Ordering::Relaxed);
        assert_eq!(streams.allocate_ids(1).unwrap(), MAX_ID);
        assert!(streams.allocate_ids(1).is_err());
        assert!(id(&reference(MAX_ID + 1)).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn pending_streams_are_local_to_one_connection_and_expire() {
        let a = streams();
        let b = streams();
        let (mut client, server) = tokio::io::duplex(32);
        a.arrive(5, Box::new(server));
        assert!(b.take(5).await.is_err());
        tokio::task::yield_now().await;
        assert!(a.pending.lock().unwrap().is_empty());
        assert!(b.pending.lock().unwrap().is_empty());
        assert!(client.read_u8().await.is_err());
    }

    #[tokio::test]
    async fn matching_handles_both_orders_and_cancellation() {
        let streams = streams();
        let (mut a, b) = tokio::io::duplex(32);
        for first in [true, false] {
            let id = streams.allocate_ids(1).unwrap();
            let (mut client, server) = tokio::io::duplex(32);
            let mut take = Box::pin(streams.take(id));
            if first {
                assert!(futures_util::poll!(&mut take).is_pending());
                assert!(streams.take(id).await.is_err());
            }
            streams.arrive(id, Box::new(server));
            if first {
                assert!(streams.take(id).await.is_err());
            }
            client.write_u8(42).await.unwrap();
            assert_eq!(take.await.unwrap().read_u8().await.unwrap(), 42);
        }
        let mut cancelled = Box::pin(streams.take(9));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        drop(cancelled);
        assert!(streams.pending.lock().unwrap().is_empty());
        streams.arrive(10, Box::new(b));
        streams.arrive(10, Box::new(tokio::io::empty()));
        a.write_u8(23).await.unwrap();
        assert_eq!(streams.take(10).await.unwrap().read_u8().await.unwrap(), 23);
    }
}
