//! Shared stream limits and connection lifecycle for native and browser Yamux.
use futures_util::{
    io::{AsyncRead, AsyncWrite},
    task::AtomicWaker,
};
use std::{
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
};
pub use yamux::{ConnectionError, Mode};

pub const MAX_STREAMS: usize = 64;

#[derive(Default)]
struct Driver {
    blocked: AtomicBool,
    closed: Mutex<bool>,
    live: AtomicUsize,
    waker: AtomicWaker,
}

struct Socket<T> {
    inner: T,
    driver: Arc<Driver>,
}

impl<T: AsyncRead + Unpin> AsyncRead for Socket<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Socket<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        if result.is_pending() {
            self.driver.blocked.store(true, Ordering::Relaxed);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}

pub struct Connection<T> {
    inner: yamux::Connection<Socket<T>>,
    driver: Arc<Driver>,
    slots: usize,
}

impl<T: AsyncRead + AsyncWrite + Unpin> Connection<T> {
    pub fn new(socket: T, mode: Mode) -> Self {
        let mut config = yamux::Config::default();
        config.set_max_num_streams(MAX_STREAMS);
        config.set_max_connection_receive_window(Some(16 * 1024 * 1024));
        let driver = Arc::new(Driver::default());
        let socket = Socket {
            inner: socket,
            driver: driver.clone(),
        };
        Self {
            inner: yamux::Connection::new(socket, config, mode),
            driver,
            slots: 0,
        }
    }

    fn wrap(&mut self, inner: yamux::Stream) -> Stream {
        self.slots += 1;
        self.driver.live.fetch_add(1, Ordering::Relaxed);
        Stream {
            inner,
            finished: false,
            slot: Slot {
                driver: self.driver.clone(),
            },
        }
    }

    pub fn poll_next_inbound(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Stream, ConnectionError>>> {
        // Register before counting so a drop during this poll schedules
        // another pass. Only reclaim slots the driver has had a chance to process.
        self.driver.waker.register(cx.waker());
        let live = self.driver.live.load(Ordering::Acquire);
        // A later write in this poll can succeed even though yamux skipped
        // the pending stream drops. Require a full poll without a blocked write.
        self.driver.blocked.store(false, Ordering::Relaxed);
        // Yamux wakes readers before returning a connection error. Serialize
        // EOF checks with this poll so a reader cannot mistake that wake for FIN.
        let mut closed = self.driver.closed.lock().unwrap();
        match self.inner.poll_next_inbound(cx) {
            Poll::Pending => {
                if !self.driver.blocked.load(Ordering::Relaxed) {
                    self.slots = live;
                }
                Poll::Pending
            }
            Poll::Ready(Some(Ok(stream))) => {
                drop(closed);
                Poll::Ready(Some(Ok(self.wrap(stream))))
            }
            Poll::Ready(Some(Err(error))) => {
                *closed = true;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                *closed = true;
                Poll::Ready(None)
            }
        }
    }

    pub fn poll_new_outbound(&mut self, cx: &mut Context<'_>) -> Poll<Result<Stream, ConnectionError>> {
        // Calling yamux at capacity would close the entire connection.
        if self.slots >= MAX_STREAMS {
            return Poll::Ready(Err(ConnectionError::TooManyStreams));
        }
        let stream = ready!(self.inner.poll_new_outbound(cx))?;
        Poll::Ready(Ok(self.wrap(stream)))
    }
}

impl<T> Drop for Connection<T> {
    fn drop(&mut self) {
        *self.driver.closed.lock().unwrap() = true;
    }
}

pub struct Stream {
    inner: yamux::Stream,
    /// Whether this side closed the stream for writing.
    finished: bool,
    // Fields drop in declaration order. Release the slot after the yamux handle.
    slot: Slot,
}

impl Stream {
    /// Whether the peer reset the stream. Its FIN alone leaves the stream open for writing.
    fn reset(&self) -> bool {
        self.inner.is_closed() && !self.finished
    }
}

struct Slot {
    driver: Arc<Driver>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.driver.live.fetch_sub(1, Ordering::Release);
        self.driver.waker.wake();
    }
}

impl AsyncRead for Stream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        let n = ready!(Pin::new(&mut self.inner).poll_read(cx, buf))?;
        if n == 0 && !buf.is_empty() {
            if *self.slot.driver.closed.lock().unwrap() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Yamux connection closed",
                )));
            }
            // Yamux reports a reset as EOF.
            if self.reset() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "Yamux stream reset",
                )));
            }
        }
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Closing a stream that was reset does nothing.
        let reset = self.reset();
        ready!(Pin::new(&mut self.inner).poll_close(cx))?;
        self.finished = !reset;
        Poll::Ready(Ok(()))
    }
}
