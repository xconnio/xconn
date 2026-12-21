//! Browser adapter for the same yamux implementation as the native router.
//! JavaScript owns the WebSocket. Bounded channels carry binary messages in
//! both directions while the accept loop drives all logical streams.
use crate::error;
use futures::{
    SinkExt, StreamExt, TryStreamExt,
    channel::mpsc::{self, Receiver, Sender},
    future::poll_fn,
    io::{AsyncRead, AsyncWrite, BufWriter},
    lock::Mutex,
    stream::IntoAsyncRead,
    task::AtomicWaker,
};
use std::{
    cell::{Cell, RefCell},
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, ready},
};
use wasm_bindgen::prelude::*;

const MAX_STREAMS: usize = 64;

struct Socket {
    input: IntoAsyncRead<Receiver<io::Result<Vec<u8>>>>,
    output: Sender<Vec<u8>>,
}

impl AsyncRead for Socket {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.input).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        ready!(self.output.poll_ready_unpin(cx)).map_err(io::Error::other)?;
        self.output.start_send_unpin(buf.to_vec()).map_err(io::Error::other)?;
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.output.poll_flush_unpin(cx).map_err(io::Error::other)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.output.poll_close_unpin(cx).map_err(io::Error::other)
    }
}

#[wasm_bindgen]
pub struct Yamux {
    connection: RefCell<Option<yamux::Connection<BufWriter<Socket>>>>,
    input: Mutex<Sender<io::Result<Vec<u8>>>>,
    output: Mutex<Receiver<Vec<u8>>>,
    driver: AtomicWaker,
    closed: Rc<Cell<bool>>,
}

#[wasm_bindgen]
impl Yamux {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        let (input, reader) = mpsc::channel(1);
        let (writer, output) = mpsc::channel(8);
        let socket = Socket {
            input: reader.into_async_read(),
            output: writer,
        };
        let mut config = yamux::Config::default();
        config.set_max_num_streams(MAX_STREAMS);
        config.set_max_connection_receive_window(Some(16 * 1024 * 1024));
        Self {
            connection: RefCell::new(Some(yamux::Connection::new(
                BufWriter::new(socket),
                config,
                yamux::Mode::Client,
            ))),
            input: Mutex::new(input),
            output: Mutex::new(output),
            driver: AtomicWaker::new(),
            closed: Rc::new(Cell::new(false)),
        }
    }

    pub async fn feed(&self, bytes: Vec<u8>) -> Result<(), JsValue> {
        self.input.lock().await.send(Ok(bytes)).await.map_err(error)
    }

    pub async fn output(&self) -> Option<Vec<u8>> {
        self.output.lock().await.next().await
    }

    pub async fn accept(&self) -> Result<Option<YamuxStream>, JsValue> {
        let result = poll_fn(|cx| {
            self.driver.register(cx.waker());
            match self.connection.borrow_mut().as_mut() {
                Some(conn) => conn.poll_next_inbound(cx),
                None => Poll::Ready(None),
            }
        })
        .await
        .transpose();
        if !matches!(result, Ok(Some(_))) {
            self.closed.set(true);
        }
        result.map(|stream| stream.map(|s| self.wrap(s))).map_err(error)
    }

    pub async fn open(&self) -> Result<YamuxStream, JsValue> {
        let stream = poll_fn(|cx| match self.connection.borrow_mut().as_mut() {
            // Each live stream holds one reference in addition to the connection's.
            // Asking yamux to exceed the limit would tear down the entire session.
            Some(_) if Rc::strong_count(&self.closed) > MAX_STREAMS => {
                Poll::Ready(Err(yamux::ConnectionError::TooManyStreams))
            }
            Some(conn) => conn.poll_new_outbound(cx),
            None => Poll::Ready(Err(yamux::ConnectionError::Closed)),
        })
        .await
        .map_err(error)?;
        self.driver.wake();
        Ok(self.wrap(stream))
    }

    pub fn close(&self) {
        self.closed.set(true);
        self.connection.borrow_mut().take();
        self.driver.wake();
    }
}

// A browser stream has one reader and one writer. Borrow only while polling,
// so waiting for flow-control credit never blocks the other direction.
#[wasm_bindgen]
pub struct YamuxStream {
    stream: RefCell<Option<(yamux::Stream, Rc<Cell<bool>>)>>,
    reader: AtomicWaker,
    writer: AtomicWaker,
}

impl Yamux {
    fn wrap(&self, stream: yamux::Stream) -> YamuxStream {
        YamuxStream {
            stream: RefCell::new(Some((stream, self.closed.clone()))),
            reader: AtomicWaker::new(),
            writer: AtomicWaker::new(),
        }
    }
}

#[wasm_bindgen]
impl YamuxStream {
    pub async fn read(&self) -> Result<Option<Vec<u8>>, JsValue> {
        let mut bytes = vec![0; 16384];
        let n = poll_fn(|cx| {
            self.reader.register(cx.waker());
            match self.stream.borrow_mut().as_mut() {
                Some((stream, closed)) => {
                    let n = ready!(Pin::new(stream).poll_read(cx, &mut bytes))?;
                    if n == 0 && closed.get() {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "Yamux connection closed",
                        )));
                    }
                    Poll::Ready(Ok(n))
                }
                None => Poll::Ready(Ok(0)),
            }
        })
        .await
        .map_err(error)?;
        bytes.truncate(n);
        Ok((n > 0).then_some(bytes))
    }

    pub async fn write(&self, bytes: Vec<u8>) -> Result<(), JsValue> {
        let mut rest = bytes.as_slice();
        while !rest.is_empty() {
            let n = poll_fn(|cx| {
                self.writer.register(cx.waker());
                let mut stream = self.stream.borrow_mut();
                let (stream, _) = stream.as_mut().ok_or(io::ErrorKind::BrokenPipe)?;
                Pin::new(stream).poll_write(cx, rest)
            })
            .await
            .map_err(error)?;
            if n == 0 {
                return Err(error("yamux stream closed"));
            }
            rest = &rest[n..];
        }
        Ok(())
    }

    pub async fn finish(&self) -> Result<(), JsValue> {
        poll_fn(|cx| {
            self.writer.register(cx.waker());
            match self.stream.borrow_mut().as_mut() {
                Some((stream, _)) => Pin::new(stream).poll_close(cx),
                None => Poll::Ready(Ok(())),
            }
        })
        .await
        .map_err(error)
    }

    pub fn close(&self) {
        self.stream.borrow_mut().take();
        self.reader.wake();
        self.writer.wake();
    }
}
