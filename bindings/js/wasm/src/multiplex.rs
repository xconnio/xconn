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
    cell::RefCell,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};
use wasm_bindgen::prelude::*;
use xconn_framing::yamux;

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
        Self {
            connection: RefCell::new(Some(yamux::Connection::new(
                BufWriter::new(socket),
                yamux::Mode::Client,
            ))),
            input: Mutex::new(input),
            output: Mutex::new(output),
            driver: AtomicWaker::new(),
        }
    }

    pub async fn feed(&self, bytes: Vec<u8>) -> Result<(), JsValue> {
        self.input.lock().await.send(Ok(bytes)).await.map_err(error)
    }

    pub async fn output(&self) -> Option<Vec<u8>> {
        self.output.lock().await.next().await
    }

    pub async fn accept(&self) -> Result<Option<YamuxStream>, JsValue> {
        poll_fn(|cx| {
            self.driver.register(cx.waker());
            match self.connection.borrow_mut().as_mut() {
                Some(conn) => conn.poll_next_inbound(cx),
                None => Poll::Ready(None),
            }
        })
        .await
        .transpose()
        .map(|stream| stream.map(YamuxStream::from))
        .map_err(error)
    }

    pub async fn open(&self) -> Result<YamuxStream, JsValue> {
        let stream = poll_fn(|cx| match self.connection.borrow_mut().as_mut() {
            Some(conn) => conn.poll_new_outbound(cx),
            None => Poll::Ready(Err(yamux::ConnectionError::Closed)),
        })
        .await
        .map_err(error)?;
        self.driver.wake();
        Ok(stream.into())
    }

    pub fn close(&self) {
        self.connection.borrow_mut().take();
        self.driver.wake();
    }
}

// A browser stream has one reader and one writer. Borrow only while polling,
// so waiting for flow-control credit never blocks the other direction.
#[wasm_bindgen]
pub struct YamuxStream {
    stream: RefCell<Option<yamux::Stream>>,
    reader: AtomicWaker,
    writer: AtomicWaker,
}

impl From<yamux::Stream> for YamuxStream {
    fn from(stream: yamux::Stream) -> Self {
        Self {
            stream: RefCell::new(Some(stream)),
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
                Some(stream) => Pin::new(stream).poll_read(cx, &mut bytes),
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
                let stream = stream.as_mut().ok_or(io::ErrorKind::BrokenPipe)?;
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
                Some(stream) => Pin::new(stream).poll_close(cx),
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
