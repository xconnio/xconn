//! One open link: a reader that decodes frames in place from one reused buffer, and a writer
//! that sends everything queued since its last write with one `writev`.
use super::{Bytes, Frame, Handler, Peer, READ_BUFFER, Shared};
use bytes::BytesMut;
use std::{
    fmt,
    io::{self, IoSlice},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{Notify, watch},
    task::JoinSet,
};
use xconn_cluster::{
    batch::Batch,
    liveness::{Action, Liveness},
    wire::{self, GoodbyeReason},
};

/// Slices passed to one `writev`. Copied frames share a slice, so only large payloads use more.
const MAX_SLICES: usize = 128;
/// How long the reader waits for the peer to close after this side said goodbye. Closing a socket
/// with unread bytes resets the connection, which can drop the goodbye before the peer reads it.
const LINGER: Duration = Duration::from_secs(1);
/// [`Link::send`] closes a link whose queue grows past this many times `max_queued_bytes`: the
/// peer has stopped reading.
const HARD_LIMIT: usize = 4;
/// After a frame larger than this, an empty read buffer is replaced by a new small one.
const KEEP_READ: usize = 4 * READ_BUFFER;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    /// The link closed.
    Closed,
    /// The peer did not read fast enough and the link closed.
    Full,
    /// [`Link::offer`] refused the frame because the queue is at its limit. Nothing was queued and
    /// the link stays open.
    Busy,
    /// The frame holds an invalid value; nothing was queued.
    Frame(wire::Error),
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SendError::Closed => f.write_str("cluster link is closed"),
            SendError::Full => f.write_str("cluster link queue is full"),
            SendError::Busy => f.write_str("cluster link is busy"),
            SendError::Frame(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for SendError {}

/// A handle to send on one link. Clones share the link.
#[derive(Clone)]
pub struct Link(Arc<State>);

struct State {
    peer: Peer,
    /// The node that dialed the link.
    dialer: u16,
    /// Frames waiting for the writer, which swaps this batch with its own drained one.
    queue: Mutex<Batch>,
    /// Wakes the writer when the queue gets its first frame or the link closes.
    wake: Notify,
    closed: AtomicBool,
    max_queued: usize,
    /// Bytes the writer took from the queue and has not written yet.
    writing: AtomicUsize,
    start: Instant,
    /// When the reader last got bytes, in nanoseconds since `start`.
    received: AtomicU64,
}

impl Link {
    pub(super) fn new(peer: Peer, max_queued: usize, dialer: u16) -> Self {
        Link(Arc::new(State {
            peer,
            dialer,
            queue: Mutex::new(Batch::new()),
            wake: Notify::new(),
            closed: AtomicBool::new(false),
            max_queued,
            writing: AtomicUsize::new(0),
            start: Instant::now(),
            received: AtomicU64::new(0),
        }))
    }

    /// The node on the other end.
    pub fn peer(&self) -> Peer {
        self.0.peer
    }

    pub(super) fn dialer(&self) -> u16 {
        self.0.dialer
    }

    /// Queue `frame` for the writer. Payload data that lies in `source` and is large is sent from
    /// there without a copy; pass `&Bytes::new()` when there is no such buffer. Keep frames within
    /// `peer().max_frame`: the peer closes the link on a larger one.
    ///
    /// Use this for frames that must arrive, such as replies and state changes. The queue may grow
    /// past `max_queued_bytes`; only past several times that is the link closed, because the peer
    /// has stopped reading. Use [`Link::offer`] for new work that can be refused instead.
    pub fn send(&self, frame: &Frame<'_>, source: &Bytes) -> Result<(), SendError> {
        self.queue(frame, source, false)
    }

    /// Like [`Link::send`], but refuse the frame with [`SendError::Busy`] while the queue is at
    /// `max_queued_bytes`, leaving the link open. Use this for new calls and events, so a burst
    /// fails only the work that does not fit instead of every call on the link.
    pub fn offer(&self, frame: &Frame<'_>, source: &Bytes) -> Result<(), SendError> {
        self.queue(frame, source, true)
    }

    fn queue(&self, frame: &Frame<'_>, source: &Bytes, refuse: bool) -> Result<(), SendError> {
        let state = &*self.0;
        let mut queue = state.queue.lock().unwrap();
        if self.is_closed() {
            return Err(SendError::Closed);
        }
        let queued = queue.len() + state.writing.load(Ordering::Relaxed);
        if refuse && queued >= state.max_queued {
            return Err(SendError::Busy);
        }
        let first = queue.is_empty();
        queue.push(frame, source).map_err(SendError::Frame)?;
        if queue.len() + state.writing.load(Ordering::Relaxed) > state.max_queued.saturating_mul(HARD_LIMIT) {
            self.close();
            *queue = Batch::new();
            drop(queue);
            tracing::warn!("cluster link to node {} closed: queue full", state.peer.node);
            return Err(SendError::Full);
        }
        drop(queue);
        // The writer takes the whole queue at once, so only the first frame needs to wake it.
        if first {
            state.wake.notify_one();
        }
        Ok(())
    }

    /// Close the link without a goodbye. The node may link again.
    pub fn close(&self) {
        self.0.closed.store(true, Ordering::Release);
        self.0.wake.notify_one();
    }

    pub fn is_closed(&self) -> bool {
        self.0.closed.load(Ordering::Acquire)
    }

    fn received(&self, now: Instant) {
        let nanos = now.saturating_duration_since(self.0.start).as_nanos() as u64;
        self.0.received.store(nanos, Ordering::Relaxed);
    }

    fn last_received(&self) -> Instant {
        self.0.start + Duration::from_nanos(self.0.received.load(Ordering::Relaxed))
    }
}

enum Ended {
    /// The link was closed locally or by the reader.
    Closed,
    /// This side said goodbye.
    Goodbye,
    Failed(io::Error),
}

/// Run the link until it closes. `buf` holds the bytes that arrived after the handshake.
pub(super) async fn run(shared: &Shared, link: &Link, stream: TcpStream, buf: BytesMut) {
    let node = link.peer().node;
    let (read, write) = stream.into_split();
    let liveness = Liveness::with_timing(Instant::now(), shared.ping_interval, shared.dead_after)
        .expect("Cluster::start checked the timing");
    // A JoinSet, so the writer is aborted if this task is.
    let mut writer = JoinSet::new();
    writer.spawn(write_loop(
        link.clone(),
        write,
        liveness,
        shared.stop.clone(),
        shared.dead_after,
    ));
    let reader = read_loop(link, read, buf, shared.max_frame, &*shared.handler);
    tokio::pin!(reader);
    tokio::select! {
        result = &mut reader => {
            match result {
                Ok(Some(reason)) => tracing::debug!("cluster node {node} left: {reason:?}"),
                Ok(None) => tracing::debug!("cluster link to node {node} closed by the peer"),
                Err(err) => tracing::debug!("cluster link to node {node} failed: {err}"),
            }
            link.close();
            let _ = writer.join_next().await;
        }
        ended = writer.join_next() => match ended {
            Some(Ok(Ended::Goodbye)) => {
                let _ = tokio::time::timeout(LINGER, &mut reader).await;
            }
            Some(Ok(Ended::Failed(err))) => tracing::debug!("cluster link to node {node} failed: {err}"),
            _ => {}
        },
    }
    link.close();
}

/// Read and dispatch frames until the peer closes or says goodbye.
async fn read_loop(
    link: &Link,
    mut read: OwnedReadHalf,
    mut buf: BytesMut,
    max_frame: usize,
    handler: &dyn Handler,
) -> io::Result<Option<GoodbyeReason>> {
    let invalid = |err: wire::Error| io::Error::new(io::ErrorKind::InvalidData, err);
    let mut large = false;
    loop {
        // Find the complete frames by their length prefixes, then decode them from one shared
        // chunk that handlers can keep slices of.
        let mut end = 0;
        let mut partial = None;
        while let Some(len) = wire::frame_len(&buf[end..], max_frame).map_err(invalid)? {
            if buf.len() - end < len {
                partial = Some(len);
                break;
            }
            end += len;
        }
        if end > 0 {
            let chunk = buf.split_to(end).freeze();
            let mut at = 0;
            while at < chunk.len() {
                let Some((frame, len)) = wire::decode(&chunk[at..], max_frame).map_err(invalid)? else {
                    unreachable!("the frame is complete");
                };
                at += len;
                match frame {
                    Frame::Ping { token } => {
                        // Fails only when the link is closing, which needs no pong.
                        let _ = link.send(&Frame::Pong { token }, &Bytes::new());
                    }
                    Frame::Pong { .. } => {}
                    Frame::Goodbye { reason } => return Ok(Some(reason)),
                    Frame::Hello { .. } | Frame::Welcome { .. } | Frame::Auth { .. } => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "handshake frame on an open link",
                        ));
                    }
                    frame => {
                        if !link.is_closed() {
                            handler.frame(link, frame, &chunk);
                        }
                    }
                }
            }
        }
        // Make room for the rest of a large frame at once.
        let want = partial.map_or(0, |len| len - buf.len());
        if buf.is_empty() && large {
            buf = BytesMut::with_capacity(READ_BUFFER);
            large = false;
        }
        large |= want > KEEP_READ;
        buf.reserve(want.max(READ_BUFFER / 4));
        if read.read_buf(&mut buf).await? == 0 {
            return Ok(None);
        }
        link.received(Instant::now());
    }
}

/// Write queued frames and pings until the link closes or the cluster stops.
async fn write_loop(
    link: Link,
    mut write: OwnedWriteHalf,
    mut liveness: Liveness,
    mut stop: watch::Receiver<bool>,
    write_timeout: Duration,
) -> Ended {
    let state = &*link.0;
    let mut batch = Batch::new();
    // Set once the cluster stops: send what is queued, then `Goodbye`.
    let mut closing = false;
    let mut goodbye = false;
    loop {
        if !closing && link.is_closed() {
            return Ended::Closed;
        }
        if !closing && *stop.borrow() {
            closing = true;
            link.close();
        }
        if batch.is_empty() {
            let mut queue = state.queue.lock().unwrap();
            std::mem::swap(&mut *queue, &mut batch);
            // Under the lock, so `send` never counts these bytes twice or not at all.
            state.writing.store(batch.len(), Ordering::Relaxed);
        }
        if closing {
            if batch.is_empty() {
                if goodbye {
                    let _ = write.shutdown().await;
                    return Ended::Goodbye;
                }
                let frame = Frame::Goodbye {
                    reason: GoodbyeReason::Shutdown,
                };
                batch.push_frame(&frame).expect("goodbye frames are valid");
                goodbye = true;
            }
        } else {
            liveness.received(link.last_received());
            match liveness.poll(Instant::now()) {
                Action::Wait => {}
                Action::Ping(token) => batch.push_frame(&Frame::Ping { token }).expect("ping frames are valid"),
                Action::Dead => {
                    return Ended::Failed(io::Error::new(io::ErrorKind::TimedOut, "peer stopped responding"));
                }
            }
        }
        if batch.is_empty() {
            batch.trim();
            tokio::select! {
                _ = super::stopped(&mut stop) => {}
                _ = state.wake.notified() => {}
                _ = tokio::time::sleep_until(liveness.deadline().into()) => {}
            }
            continue;
        }
        let written = {
            let mut slices = [IoSlice::new(&[]); MAX_SLICES];
            let count = batch.slices(&mut slices);
            let write = tokio::time::timeout(write_timeout, write.write_vectored(&slices[..count]));
            tokio::pin!(write);
            loop {
                tokio::select! {
                    biased;
                    result = &mut write => break result,
                    // A peer that stops reading must not keep a closed link open until the timeout.
                    _ = state.wake.notified() => {
                        if !closing && link.is_closed() {
                            return Ended::Closed;
                        }
                    }
                }
            }
        };
        match written {
            Ok(Ok(0)) => return Ended::Failed(io::ErrorKind::WriteZero.into()),
            Ok(Ok(n)) => {
                batch.advance(n);
                state.writing.store(batch.len(), Ordering::Relaxed);
                liveness.sent(Instant::now());
            }
            Ok(Err(err)) => return Ended::Failed(err),
            Err(_) => return Ended::Failed(io::Error::new(io::ErrorKind::TimedOut, "write timed out")),
        }
    }
}
