//! Bind RPC streams to the caller and callee selected by the dealer.
use super::{
    rawsocket::BoxStream,
    stream_ids::{self, Streams},
};
use crate::{Error, router::StreamTraffic};
use std::{
    collections::HashMap,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    task::AbortHandle,
};

const CAPACITY: usize = 8192;

struct Transfer {
    target: i64,
    invocation: Option<i64>,
    task: AbortHandle,
}

#[derive(Default)]
pub(crate) struct Registry {
    connections: Mutex<HashMap<i64, Arc<Streams>>>,
    active: Mutex<HashMap<(i64, u64), Transfer>>,
}

impl Registry {
    pub(crate) fn bind(&self, session: i64, streams: Arc<Streams>) {
        self.connections.lock().unwrap().insert(session, streams);
    }

    pub(crate) fn route(
        self: &Arc<Self>,
        source: i64,
        target: i64,
        message: &mut dyn wampproto::messages::message::Message,
        // Counts the bytes of the source (0) and target (1), given which of them is the caller.
        traffic: impl FnOnce(usize) -> Option<Arc<StreamTraffic>>,
    ) -> Result<(), Error> {
        use wampproto::messages::{invocation::Invocation, payload::Payload, result::Result_};
        let invocation = if let Some(inv) = message.as_any().downcast_ref::<Invocation>() {
            Some(inv.request_id)
        } else if message.as_any().is::<Result_>() {
            None
        } else {
            return Ok(());
        };
        let payload = message.payload_mut().unwrap();
        // Include escaped JSON keys and chunked CBOR strings.
        if !payload.may_contain("$") && !payload.may_contain(r"\u") {
            return Ok(());
        }
        let mut routes = Vec::new();
        for (index, arg) in payload.args()?.unwrap_or_default().iter().enumerate() {
            if let Some(id) = stream_ids::id(arg)? {
                routes.push((index, id));
            }
        }
        if routes.is_empty() {
            return Ok(());
        }
        let (incoming, outgoing) = {
            let connections = self.connections.lock().unwrap();
            let (Some(a), Some(b)) = (connections.get(&source), connections.get(&target)) else {
                return Err(Error::new("transport does not support RPC streams"));
            };
            (a.clone(), b.clone())
        };
        // The source of an INVOCATION is the caller, and so is the target of a RESULT.
        let traffic = traffic(if invocation.is_some() { 0 } else { 1 });
        let mut active = self.active.lock().unwrap();
        if active.len() + routes.len() > CAPACITY {
            return Err(Error::new("too many RPC streams"));
        }
        let mut unique = std::collections::HashSet::new();
        if routes
            .iter()
            .any(|&(_, id)| !unique.insert(id) || active.contains_key(&(source, id)))
        {
            return Err(Error::new("duplicate RPC stream reference"));
        }
        let (mut args, kwargs) = std::mem::take(payload).into_parts()?;
        let first = outgoing.allocate_ids(routes.len())?;
        for (offset, (index, id)) in routes.into_iter().enumerate() {
            let output = first + offset as u64;
            args.as_mut().unwrap()[index] = stream_ids::reference(output);
            let (registry, incoming, outgoing) = (self.clone(), incoming.clone(), outgoing.clone());
            let traffic = traffic.clone();
            let key = (source, id);
            let task = tokio::spawn(async move {
                let pair = async { tokio::try_join!(incoming.take(id), outgoing.open(output)) };
                let pair = tokio::time::timeout(Duration::from_secs(30), pair).await;
                // Drop the error type here, as the task keeps this value while it relays.
                if let Some((a, b)) = pair.ok().and_then(Result::ok) {
                    {
                        let mut active = registry.active.lock().unwrap();
                        let Some(transfer) = active.get_mut(&key) else { return };
                        if transfer.task.id() != tokio::task::id() {
                            return;
                        }
                        // Paired streams drain independently of the RPC reply.
                        transfer.invocation = None;
                    }
                    let _ = forward(a, b, traffic).await;
                }
                let mut active = registry.active.lock().unwrap();
                if active
                    .get(&key)
                    .is_some_and(|transfer| transfer.task.id() == tokio::task::id())
                {
                    active.remove(&key);
                }
            });
            active.insert(
                key,
                Transfer {
                    target,
                    invocation,
                    task: task.abort_handle(),
                },
            );
        }
        *payload = Payload::new(args, kwargs);
        Ok(())
    }

    pub(crate) fn finish_invocation(&self, session: i64, request: i64) {
        self.cancel(|_, transfer| transfer.target == session && transfer.invocation == Some(request));
    }

    pub(crate) fn detach(&self, session: i64) {
        self.connections.lock().unwrap().remove(&session);
        self.cancel(|source, transfer| source == session || transfer.target == session);
    }

    fn cancel(&self, select: impl Fn(i64, &Transfer) -> bool) {
        self.active.lock().unwrap().retain(|&(source, _), transfer| {
            if select(source, transfer) {
                transfer.task.abort();
                false
            } else {
                true
            }
        });
    }
}

// EOF half-closes the opposite writer while the remaining reply drains.
// `traffic` counts the bytes of the source (0) and destination (1).
pub(crate) async fn forward(
    mut source: BoxStream,
    mut destination: BoxStream,
    traffic: Option<Arc<StreamTraffic>>,
) -> Result<(u64, u64), Error> {
    #[cfg(any(feature = "quic", feature = "webtransport"))]
    if let (Some(source), Some(destination)) = (quinn_halves(&mut source), quinn_halves(&mut destination)) {
        let QuinnHalves {
            send: source_send,
            recv: source_recv,
            buffered: source_buffered,
        } = source;
        let QuinnHalves {
            send: destination_send,
            recv: destination_recv,
            buffered: destination_buffered,
        } = destination;
        return tokio::try_join!(
            relay_chunks(source_buffered, source_recv, destination_send, traffic.as_deref(), 0),
            relay_chunks(
                destination_buffered,
                destination_recv,
                source_send,
                traffic.as_deref(),
                1
            )
        )
        .map_err(|error| Error::new(error.to_string()));
    }
    let relayed = |stream, traffic, index| Relayed {
        stream,
        traffic,
        index,
        exceeded: false,
        finished: false,
    };
    source = Box::new(relayed(source, traffic.clone(), 0));
    destination = Box::new(relayed(destination, traffic, 1));
    tokio::io::copy_bidirectional(&mut source, &mut destination)
        .await
        .map_err(|error| Error::new(error.to_string()))
}

/// One side of a relay. Counts what is read from and written to it.
struct Relayed {
    stream: BoxStream,
    traffic: Option<Arc<StreamTraffic>>,
    /// Whether this is the source (0) or destination (1).
    index: usize,
    /// Whether the last read got less than it asked a quota for.
    exceeded: bool,
    /// Whether everything was written.
    finished: bool,
}

/// Resets a QUIC stream that is cut off, like [`Direction`]. Yamux does this itself.
impl Drop for Relayed {
    fn drop(&mut self) {
        if !self.finished {
            #[cfg(any(feature = "quic", feature = "webtransport"))]
            if let Some(stream) = quinn_halves(&mut self.stream) {
                let _ = stream.send.reset(quinn::VarInt::from_u32(0));
            }
        }
    }
}

fn quota_exceeded() -> io::Error {
    io::Error::other("transfer quota exceeded")
}

impl AsyncRead for Relayed {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if self.exceeded {
            return Poll::Ready(Err(quota_exceeded()));
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        let Some(traffic) = &self.traffic else { return result };
        let size = buf.filled().len() - before;
        traffic.received(self.index, size);
        let allowed = traffic.claim(size);
        if allowed < size {
            // Pass on what the quota still allows, and fail the next read.
            self.exceeded = true;
            if allowed == 0 {
                return Poll::Ready(Err(quota_exceeded()));
            }
            buf.set_filled(before + allowed);
        }
        result
    }
}

impl AsyncWrite for Relayed {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        if let (Poll::Ready(Ok(size)), Some(traffic)) = (&result, &self.traffic) {
            traffic.sent(self.index, *size);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_shutdown(cx);
        self.finished |= matches!(result, Poll::Ready(Ok(())));
        result
    }
}

#[cfg(any(feature = "quic", feature = "webtransport"))]
struct QuinnHalves<'a> {
    send: &'a mut quinn::SendStream,
    recv: &'a mut quinn::RecvStream,
    /// Bytes the router's BufReader already read from `recv`. They are relayed first.
    buffered: Vec<u8>,
}

#[cfg(any(feature = "quic", feature = "webtransport"))]
fn quinn_halves(stream: &mut BoxStream) -> Option<QuinnHalves<'_>> {
    use tokio::io::BufReader;
    let stream = crate::rawsocket::concrete(stream);
    if stream.is::<BufReader<BoxStream>>() {
        let reader = stream.downcast_mut::<BufReader<BoxStream>>()?;
        // Copy instead of consuming: if the other stream is not QUIC, the copy path
        // still reads these bytes through the reader.
        let buffered = reader.buffer().to_vec();
        let mut halves = quinn_halves(reader.get_mut())?;
        halves.buffered.splice(0..0, buffered);
        return Some(halves);
    }
    #[cfg(feature = "quic")]
    if stream.is::<crate::quic::Stream>() {
        let stream = stream.downcast_mut::<crate::quic::Stream>()?;
        return Some(QuinnHalves {
            send: &mut stream.send,
            recv: &mut stream.recv,
            buffered: Vec::new(),
        });
    }
    #[cfg(feature = "webtransport")]
    if let Some(stream) = stream.downcast_mut::<crate::webtransport::Stream>() {
        let (send, recv) = stream.quinn_halves();
        return Some(QuinnHalves {
            send,
            recv,
            buffered: Vec::new(),
        });
    }
    None
}

/// One direction of a relay. If it is dropped before finishing, on error or on
/// cancellation, it resets its send stream and stops its receive stream. Otherwise
/// quinn would finish the dropped stream cleanly, and the receiver would treat a
/// truncated stream as complete.
#[cfg(any(feature = "quic", feature = "webtransport"))]
struct Direction<'a> {
    recv: &'a mut quinn::RecvStream,
    send: &'a mut quinn::SendStream,
    code: quinn::VarInt,
    finished: bool,
    /// Whether a quota allowed only part of the last chunk.
    exceeded: bool,
}

#[cfg(any(feature = "quic", feature = "webtransport"))]
impl Drop for Direction<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.send.reset(self.code);
            let _ = self.recv.stop(self.code);
        }
    }
}

#[cfg(any(feature = "quic", feature = "webtransport"))]
async fn relay_chunks(
    buffered: Vec<u8>,
    recv: &mut quinn::RecvStream,
    send: &mut quinn::SendStream,
    traffic: Option<&StreamTraffic>,
    from: usize,
) -> std::io::Result<u64> {
    let mut direction = Direction {
        recv,
        send,
        code: quinn::VarInt::from_u32(0),
        finished: false,
        exceeded: false,
    };
    let mut total = buffered.len() as u64;
    let mut pending = (!buffered.is_empty()).then(|| buffered.into());
    loop {
        let mut bytes = match pending.take() {
            Some(bytes) => bytes,
            None => match direction.recv.read_chunk(usize::MAX, true).await {
                Ok(Some(chunk)) => {
                    total += chunk.bytes.len() as u64;
                    chunk.bytes
                }
                Ok(None) => break,
                Err(error) => {
                    if let quinn::ReadError::Reset(code) = error {
                        direction.code = code;
                    }
                    return Err(error.into());
                }
            },
        };
        let mut size = bytes.len();
        if let Some(traffic) = traffic {
            traffic.received(from, size);
            let allowed = traffic.claim(size);
            direction.exceeded = allowed < size;
            size = allowed;
            bytes.truncate(size);
        }
        if let Err(error) = direction.send.write_chunk(bytes).await {
            if let quinn::WriteError::Stopped(code) = error {
                direction.code = code;
            }
            return Err(error.into());
        }
        if let Some(traffic) = traffic {
            traffic.sent(1 - from, size);
        }
        if direction.exceeded {
            return Err(quota_exceeded());
        }
    }
    direction.send.finish()?;
    direction.finished = true;
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;
    use tokio::io::AsyncReadExt;
    #[cfg(feature = "quic")]
    use tokio::io::duplex;

    #[tokio::test]
    async fn a_float_cannot_claim_another_callers_outgoing_stream() {
        use wampproto::{
            messages::{invocation::Invocation, payload::Payload},
            serializers::{codec::Codec, serializer::Serializer},
        };
        for codec in Codec::ALL {
            let registry = Arc::new(Registry::default());
            for session in 1..=3 {
                registry.bind(session, Streams::new(Arc::new(|| Box::pin(std::future::pending()))));
            }
            let mut inv = Invocation {
                request_id: 10,
                registration_id: 1,
                details: HashMap::new(),
                payload: Payload::new(
                    Some(vec![Value::Dict(HashMap::from([("$s".into(), Value::Float(0.0))]))]),
                    None,
                ),
            };
            let mut decoded = codec.deserialize(codec.serialize(&inv).unwrap()).unwrap();
            assert!(registry.route(1, 3, decoded.as_mut(), |_| None).is_err());
            inv.payload = Payload::new(Some(vec![stream_ids::reference(42)]), None);
            registry.route(2, 3, &mut inv, |_| None).unwrap();
            assert_eq!(inv.payload.args().unwrap().unwrap()[0], stream_ids::reference(0));
            registry.detach(3);
        }
    }

    #[cfg(feature = "quic")]
    async fn quic_pair() -> (quinn::Connection, quinn::Connection) {
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der());
        let tls = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![generated.cert.der().clone()], key.into())
            .unwrap();
        let server = quinn::Endpoint::server(
            quinn::ServerConfig::with_crypto(std::sync::Arc::new(
                quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap(),
            )),
            "127.0.0.1:0".parse().unwrap(),
        )
        .unwrap();

        let mut roots = rustls::RootCertStore::empty();
        roots.add(generated.cert.der().clone()).unwrap();
        let tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(quinn::ClientConfig::new(std::sync::Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
        )));
        let connecting = client.connect(server.local_addr().unwrap(), "localhost").unwrap();
        let (client, server) = tokio::join!(connecting, async { server.accept().await.unwrap().await });
        (client.unwrap(), server.unwrap())
    }

    /// Accepts a stream the way the router does: through a BufReader that already
    /// holds the stream's first bytes.
    #[cfg(feature = "quic")]
    async fn accept(connection: &quinn::Connection) -> BoxStream {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let (send, recv) = connection.accept_bi().await.unwrap();
        let mut reader = BufReader::new(Box::new(crate::quic::Stream { send, recv }) as BoxStream);
        reader.fill_buf().await.unwrap();
        Box::new(reader)
    }

    #[cfg(feature = "quic")]
    #[tokio::test]
    async fn a_reset_reaches_the_other_end_as_a_reset() {
        let (caller, caller_hub) = quic_pair().await;
        let (callee, callee_hub) = quic_pair().await;
        let (mut caller_send, _caller_recv) = caller.open_bi().await.unwrap();
        caller_send.write_all(b"partial request").await.unwrap();
        let (mut callee_send, mut callee_recv) = callee.open_bi().await.unwrap();
        callee_send.write_all(b"r").await.unwrap();
        let (source, destination) = (accept(&caller_hub).await, accept(&callee_hub).await);
        let relay = tokio::spawn(forward(source, destination, None));

        let mut start = [0; 15];
        callee_recv.read_exact(&mut start).await.unwrap();
        assert_eq!(&start, b"partial request");
        caller_send.reset(quinn::VarInt::from_u32(7)).unwrap();
        assert!(relay.await.unwrap().is_err());
        let error = callee_recv.read_to_end(usize::MAX).await.unwrap_err();
        assert!(
            matches!(
                error,
                quinn::ReadToEndError::Read(quinn::ReadError::Reset(code)) if code == quinn::VarInt::from_u32(7)
            ),
            "{error:?}"
        );
    }

    #[cfg(feature = "quic")]
    #[tokio::test]
    async fn a_cancelled_relay_resets_instead_of_finishing() {
        let (caller, caller_hub) = quic_pair().await;
        let (callee, callee_hub) = quic_pair().await;
        let (mut caller_send, _caller_recv) = caller.open_bi().await.unwrap();
        caller_send.write_all(b"partial request").await.unwrap();
        let (mut callee_send, mut callee_recv) = callee.open_bi().await.unwrap();
        callee_send.write_all(b"r").await.unwrap();
        let (source, destination) = (accept(&caller_hub).await, accept(&callee_hub).await);
        let relay = tokio::spawn(forward(source, destination, None));

        let mut start = [0; 15];
        callee_recv.read_exact(&mut start).await.unwrap();
        relay.abort();
        assert!(relay.await.unwrap_err().is_cancelled());
        assert!(callee_recv.read_to_end(usize::MAX).await.is_err());
    }

    #[cfg(feature = "quic")]
    #[tokio::test]
    async fn quic_streams_are_relayed_chunk_by_chunk() {
        let (caller, caller_hub) = quic_pair().await;
        let (callee, callee_hub) = quic_pair().await;
        // The callee replies only after the request's EOF, so the relay must forward
        // EOF as soon as it arrives.
        let request: Vec<u8> = (0..1 << 20).map(|index| index as u8).collect();
        let reply: Vec<u8> = (0..1 << 20).map(|index| (index * 7) as u8).collect();
        let caller = tokio::spawn({
            let request = request.clone();
            async move {
                let (mut send, mut recv) = caller.open_bi().await.unwrap();
                send.write_all(&request).await.unwrap();
                send.finish().unwrap();
                let reply = recv.read_to_end(usize::MAX).await.unwrap();
                // Closing the connection now would discard undelivered bytes.
                send.stopped().await.unwrap();
                reply
            }
        });
        let callee = tokio::spawn({
            let reply = reply.clone();
            async move {
                let (mut send, mut recv) = callee.open_bi().await.unwrap();
                // The hub sees a stream only once data arrives on it.
                send.write_all(&reply[..1]).await.unwrap();
                let request = recv.read_to_end(usize::MAX).await.unwrap();
                send.write_all(&reply[1..]).await.unwrap();
                send.finish().unwrap();
                send.stopped().await.unwrap();
                request
            }
        });

        let (mut source, mut destination) = (accept(&caller_hub).await, accept(&callee_hub).await);
        let halves = quinn_halves(&mut source).unwrap();
        assert!(!halves.buffered.is_empty());
        assert!(quinn_halves(&mut destination).is_some());
        let mut other: BoxStream = Box::new(duplex(64).0);
        assert!(quinn_halves(&mut other).is_none());

        let forwarded = tokio::time::timeout(Duration::from_secs(10), forward(source, destination, None));
        assert_eq!(forwarded.await.unwrap().unwrap(), (1 << 20, 1 << 20));
        assert_eq!(caller.await.unwrap(), reply);
        assert_eq!(callee.await.unwrap(), request);
    }

    #[tokio::test]
    async fn duplicate_references_fail_before_routing_any_stream() {
        use tokio::io::AsyncWriteExt;
        use wampproto::messages::{invocation::Invocation, payload::Payload};

        let registry = Arc::new(Registry::default());
        let (caller, source) = Streams::memory_pair();
        let (callee, target) = Streams::memory_pair();
        registry.bind(1, source);
        registry.bind(2, target);
        let (arg, mut stream) = caller.offer().await.unwrap();
        let mut inv = Invocation {
            request_id: 1,
            registration_id: 1,
            details: HashMap::new(),
            payload: Payload::new(Some(vec![arg.clone(), arg.clone()]), None),
        };
        assert!(registry.route(1, 2, &mut inv, |_| None).is_err());
        inv.payload = Payload::new(Some(vec![arg]), None);
        registry.route(1, 2, &mut inv, |_| None).unwrap();
        assert_eq!(inv.payload.args().unwrap().unwrap()[0], stream_ids::reference(0));
        tokio::time::timeout(Duration::from_secs(2), async {
            stream.write_all(b"x").await.unwrap();
            let mut received = callee.take(0).await.unwrap();
            assert_eq!(received.read_u8().await.unwrap(), b'x');
            registry.detach(1);
            assert_eq!(received.read(&mut [0]).await.unwrap(), 0);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn memory_pipes_close_on_detach_and_do_not_survive_reused_session_ids() {
        let registry = Registry::default();
        let (client, server) = Streams::memory_pair();
        registry.bind(1, server);
        let (_, mut offered) = client.offer().await.unwrap();
        registry.detach(1);
        let (new, server) = Streams::memory_pair();
        registry.bind(1, server);
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(offered.read(&mut [0]).await.unwrap(), 0);
            assert!(client.offer().await.is_err());
            assert!(new.offer().await.is_ok());
        })
        .await
        .unwrap();
    }
}
