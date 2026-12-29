//! Serves the fingerprint of a generated WebTransport certificate at `/wt-cert-hash`, so a
//! browser can trust it with `serverCertificateHashes`. A TCP listener at the address of
//! such a WebTransport listener answers there too, next to WebSocket.
use super::config::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf},
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use xconn::{rawsocket::BoxStream, webtransport::ServedCertificate};

const PATH: &str = "/wt-cert-hash";

/// Generated WebTransport certificates by the address of their UDP listener.
static GENERATED: Mutex<Vec<(SocketAddr, Weak<ServedCertificate>)>> = Mutex::new(Vec::new());

/// Serve the fingerprint of `certificate` on the TCP port at `address`, while it is in use.
pub fn register(address: SocketAddr, certificate: &Arc<ServedCertificate>) {
    let mut generated = GENERATED.lock().unwrap();
    generated.retain(|(registered, served)| *registered != address && served.strong_count() > 0);
    generated.push((address, Arc::downgrade(certificate)));
}

/// The base64-encoded SHA-256 fingerprint of the certificate `certificate` serves now.
pub fn hash(certificate: &ServedCertificate) -> String {
    STANDARD.encode(Sha256::digest(certificate.leaf()))
}

/// The generated WebTransport certificate at `address`, if there is one.
pub fn generated(address: SocketAddr) -> Option<Arc<ServedCertificate>> {
    let generated = GENERATED.lock().unwrap();
    generated
        .iter()
        .find(|(registered, _)| *registered == address)
        .and_then(|(_, served)| served.upgrade())
}

pub struct CertHashServer {
    pub address: SocketAddr,
    task: JoinHandle<()>,
}

impl CertHashServer {
    pub async fn bind(address: SocketAddr, certificate: Arc<ServedCertificate>) -> Result<Self> {
        let socket = TcpListener::bind(address).await?;
        let address = socket.local_addr()?;
        let task = tokio::spawn(async move {
            let mut handlers = JoinSet::new();
            loop {
                tokio::select! {
                    Some(_) = handlers.join_next(), if !handlers.is_empty() => {}
                    incoming = xconn::server::accept_next(|| socket.accept()), if handlers.len() < 64 => {
                        let (stream, _) = match incoming {
                            Ok(incoming) => incoming,
                            Err(error) => {
                                tracing::error!(%error, "certificate hash listener accept failed");
                                break;
                            }
                        };
                        handlers.spawn(serve(Box::new(stream), certificate.clone()));
                    }
                }
            }
        });
        Ok(Self { address, task })
    }
}

impl Drop for CertHashServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Answer `stream` if it requests the fingerprint of `certificate`. Otherwise return it,
/// with the bytes read so far still to be read, for the WebSocket handshake.
pub async fn answer(mut stream: BoxStream, certificate: Arc<ServedCertificate>) -> Result<Option<BoxStream>> {
    let mut head = Vec::new();
    let mut chunk = [0; 256];
    // The request line tells; stop at its end or once it is too long to be ours.
    while !head.contains(&b'\n') && head.len() < 64 {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        head.extend_from_slice(&chunk[..read]);
    }
    let line = head.split(|byte| *byte == b'\n').next().unwrap_or_default();
    let mut parts = line.split(|byte| *byte == b' ');
    let ours = matches!(parts.next(), Some(b"GET" | b"HEAD")) && parts.next() == Some(PATH.as_bytes());
    let stream: BoxStream = Box::new(Rewind {
        head,
        offset: 0,
        inner: stream,
    });
    if !ours {
        return Ok(Some(stream));
    }
    serve(stream, certificate).await;
    Ok(None)
}

async fn serve(stream: BoxStream, certificate: Arc<ServedCertificate>) {
    let service = service_fn(move |request| std::future::ready(Ok::<_, Infallible>(response(request, &certificate))));
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        http1::Builder::new()
            .keep_alive(false)
            .header_read_timeout(None)
            .serve_connection(TokioIo::new(stream), service),
    )
    .await;
}

fn response(request: Request<Incoming>, certificate: &ServedCertificate) -> Response<Full<Bytes>> {
    let mut response = Response::builder();
    let body = if request.uri().path() != PATH {
        response = response.status(StatusCode::NOT_FOUND);
        Bytes::new()
    } else if !matches!(*request.method(), Method::GET | Method::HEAD) {
        response = response
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header("allow", "GET, HEAD");
        Bytes::new()
    } else {
        response = response
            .header("content-type", "application/json")
            .header("access-control-allow-origin", "*")
            .header("cache-control", "no-store, no-cache, must-revalidate, max-age=0")
            .header("pragma", "no-cache")
            .header("expires", "0");
        let hash = hash(certificate);
        Bytes::from(format!(r#"{{"hash":"{hash}"}}"#))
    };
    response.body(Full::new(body)).expect("valid static response headers")
}

/// A stream that first returns the bytes already read from it.
struct Rewind {
    head: Vec<u8>,
    offset: usize,
    inner: BoxStream,
}

impl AsyncRead for Rewind {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if self.offset < self.head.len() {
            let start = self.offset;
            let count = buf.remaining().min(self.head.len() - start);
            buf.put_slice(&self.head[start..start + count]);
            self.offset += count;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Rewind {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
