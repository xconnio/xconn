//! RPC-associated transport streams. References are bound by the dealer's
//! authorized routing decision, never by a client-provided destination.
use super::{peer::StreamOpener, rawsocket::BoxStream};
use crate::{Error, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{Notify, oneshot, watch},
};

pub(crate) const HEADER: [u8; 4] = [0x7f, 0, 0, 0];
/// Precedes `HEADER`, followed by the big-endian ID of the session that owns the stream.
/// Without it, a stream belongs to the first session that joined on its connection.
#[cfg(any(feature = "quic", feature = "webtransport", feature = "yamux"))]
pub(crate) const SESSION_HEADER: [u8; 4] = [0x7f, 0, 0, 1];
const KEY: &str = "io.xconn.stream.v1";
const WAIT: Duration = Duration::from_secs(30);
const CAPACITY: usize = 8192;
type Token = [u8; 32];

fn reference(token: Token) -> Value {
    let encoded: String = token.iter().map(|byte| format!("{byte:02x}")).collect();
    Value::Dict(HashMap::from([(KEY.into(), Value::Str(encoded))]))
}

pub(crate) fn token(value: &Value) -> Result<Option<Token>, Error> {
    let Value::Dict(fields) = value else { return Ok(None) };
    let Some(encoded) = fields.get(KEY) else {
        return Ok(None);
    };
    let Value::Str(encoded) = encoded else {
        return Err(Error::new("invalid stream reference"));
    };
    if fields.len() != 1 || encoded.len() != 64 || !encoded.is_ascii() {
        return Err(Error::new("invalid stream reference"));
    }
    let mut token = [0; 32];
    for (index, byte) in token.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&encoded[index * 2..index * 2 + 2], 16)
            .map_err(|_| Error::new("invalid stream reference"))?;
    }
    Ok(Some(token))
}

pub(crate) async fn offer(open: &StreamOpener) -> Result<(Value, BoxStream), Error> {
    let mut token = [0; 32];
    rustls::crypto::ring::default_provider()
        .secure_random
        .fill(&mut token)
        .map_err(|_| Error::new("cannot generate stream reference"))?;
    Ok((reference(token), connect(open, token).await?))
}

pub(crate) async fn accept(open: &StreamOpener, value: &Value) -> Result<BoxStream, Error> {
    let token = token(value)?.ok_or_else(|| Error::new("argument is not a stream"))?;
    connect(open, token).await
}

/// Name the session that owns a new stream, for sessions after the first on a connection.
#[cfg(any(feature = "quic", feature = "webtransport"))]
pub(crate) async fn identify(stream: &mut BoxStream, session: i64) -> Result<(), Error> {
    let mut header = [0; 12];
    header[..4].copy_from_slice(&SESSION_HEADER);
    header[4..].copy_from_slice(&session.to_be_bytes());
    stream.write_all(&header).await.map_err(|e| Error::new(e.to_string()))
}

async fn connect(open: &StreamOpener, token: Token) -> Result<BoxStream, Error> {
    let mut stream = open().await?;
    let mut header = Vec::with_capacity(36);
    header.extend_from_slice(&HEADER);
    header.extend_from_slice(&token);
    stream.write_all(&header).await.map_err(|e| Error::new(e.to_string()))?;
    Ok(stream)
}

struct Grant {
    generation: Arc<()>,
    parties: [i64; 2],
    invocation: Option<(i64, i64)>,
    created: Instant,
    waiting: Option<(i64, oneshot::Sender<BoxStream>)>,
    joined: bool,
    cancelled: watch::Sender<bool>,
}

pub(crate) struct Registry {
    grants: Mutex<HashMap<Token, Grant>>,
    sessions: Mutex<HashMap<i64, watch::Sender<()>>>,
    changed: Notify,
    pending: tokio::sync::Semaphore,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            grants: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            changed: Notify::new(),
            pending: tokio::sync::Semaphore::new(CAPACITY),
        }
    }
}

impl Registry {
    pub(crate) fn attach(&self, session: i64) {
        self.sessions
            .lock()
            .unwrap()
            .entry(session)
            .or_insert_with(|| watch::channel(()).0);
    }

    pub(crate) fn memory_opener(self: &Arc<Self>, session: i64) -> Result<StreamOpener, Error> {
        let closed = self
            .sessions
            .lock()
            .unwrap()
            .get(&session)
            .map(watch::Sender::subscribe)
            .ok_or_else(|| Error::new("stream session is no longer attached"))?;
        let registry = self.clone();
        Ok(Arc::new(move || {
            let registry = registry.clone();
            let mut closed = closed.clone();
            Box::pin(async move {
                if closed.has_changed().is_err() {
                    return Err(Error::new("stream session is no longer attached"));
                }
                let (client, mut server) = tokio::io::duplex(64 * 1024);
                tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        _ = closed.changed() => {},
                        _ = async {
                            let mut header = [0; 4];
                            let read = tokio::time::timeout(WAIT, server.read_exact(&mut header)).await;
                            if read.is_ok_and(|result| result.is_ok()) && header == HEADER {
                                let _ = registry.relay(session, Box::new(server)).await;
                            }
                        } => {},
                    }
                });
                Ok(Box::new(client) as BoxStream)
            })
        }))
    }

    /// Called only after authorization and dealer selection, before delivery.
    pub(crate) fn grant(
        &self,
        source: i64,
        target: i64,
        args: &[Value],
        invocation: Option<(i64, i64)>,
    ) -> Result<(), Error> {
        let tokens: Vec<_> = args
            .iter()
            .filter_map(|arg| token(arg).transpose())
            .collect::<Result<_, _>>()?;
        if tokens.is_empty() {
            return Ok(());
        }
        let mut grants = self.grants.lock().unwrap();
        grants.retain(|_, grant| grant.joined || grant.created.elapsed() < WAIT);
        let mut unique = std::collections::HashSet::new();
        if grants.len() + tokens.len() > CAPACITY
            || tokens
                .iter()
                .any(|key| !unique.insert(*key) || grants.contains_key(key))
        {
            return Err(Error::new("stream reference is reused or capacity exhausted"));
        }
        for key in tokens {
            grants.insert(
                key,
                Grant {
                    generation: Arc::new(()),
                    parties: [source, target],
                    invocation,
                    created: Instant::now(),
                    waiting: None,
                    joined: false,
                    cancelled: watch::channel(false).0,
                },
            );
        }
        self.changed.notify_waiters();
        Ok(())
    }

    pub(crate) fn route(
        &self,
        source: i64,
        target: i64,
        message: &dyn wampproto::messages::message::Message,
    ) -> Result<(), Error> {
        use wampproto::messages::{invocation::Invocation, result::Result_};
        // A reference hidden behind escapes is not granted, which only stops its own stream.
        if message.payload().is_some_and(|payload| !payload.may_contain(KEY)) {
            return Ok(());
        }
        if let Some(invocation) = message.as_any().downcast_ref::<Invocation>() {
            self.grant(
                source,
                target,
                invocation.payload.args()?.unwrap_or_default(),
                Some((target, invocation.request_id)),
            )?;
        } else if let Some(result) = message.as_any().downcast_ref::<Result_>() {
            self.grant(source, target, result.payload.args()?.unwrap_or_default(), None)?;
        }
        Ok(())
    }

    pub(crate) fn finish_invocation(&self, session: i64, request: i64) {
        // Paired streams must drain independently of the RPC reply.
        self.grants
            .lock()
            .unwrap()
            .retain(|_, grant| grant.joined || grant.invocation != Some((session, request)));
        self.changed.notify_waiters();
    }

    pub(crate) fn detach(&self, session: i64) {
        self.sessions.lock().unwrap().remove(&session);
        self.grants
            .lock()
            .unwrap()
            .retain(|_, grant| !grant.parties.contains(&session));
        self.changed.notify_waiters();
    }

    pub(crate) async fn relay(self: &Arc<Self>, session: i64, mut stream: BoxStream) -> Result<(), Error> {
        let _capacity = self
            .pending
            .try_acquire()
            .map_err(|_| Error::new("too many pending streams"))?;
        let mut key = [0; 32];
        tokio::time::timeout(WAIT, stream.read_exact(&mut key))
            .await
            .map_err(|_| Error::new("stream header timeout"))?
            .map_err(|e| Error::new(e.to_string()))?;
        struct Cleanup(Arc<Registry>, Token, Arc<()>);

        impl Drop for Cleanup {
            fn drop(&mut self) {
                let mut grants = self.0.grants.lock().unwrap();
                if grants
                    .get(&self.1)
                    .is_some_and(|grant| Arc::ptr_eq(&grant.generation, &self.2))
                {
                    grants.remove(&self.1);
                }
            }
        }

        let mut cleanup = None;
        let mut incoming = Some(stream);
        let paired = tokio::time::timeout(WAIT, async {
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if !self.sessions.lock().unwrap().contains_key(&session) {
                    return Err(Error::new("stream session is no longer attached"));
                }
                let pending = {
                    let mut grants = self.grants.lock().unwrap();
                    if let Some(grant) = grants.get_mut(&key) {
                        if !grant.parties.contains(&session) || grant.joined {
                            return Err(Error::new("stream is not authorized for this session"));
                        }
                        if let Some((first, sender)) = grant.waiting.take() {
                            if first == session && grant.parties[0] != grant.parties[1] {
                                grant.waiting = Some((first, sender));
                                return Err(Error::new("stream endpoint already claimed"));
                            }
                            grant.joined = true;
                            sender
                                .send(incoming.take().unwrap())
                                .map_err(|_| Error::new("stream endpoint closed"))?;
                            return Ok(None);
                        }
                        let (sender, receiver) = oneshot::channel();
                        grant.waiting = Some((session, sender));
                        cleanup = Some(Cleanup(self.clone(), key, grant.generation.clone()));
                        Some((receiver, grant.cancelled.subscribe()))
                    } else {
                        None
                    }
                };
                if let Some((receiver, cancelled)) = pending {
                    let peer = receiver.await.map_err(|_| Error::new("stream association closed"))?;
                    return Ok(Some((peer, cancelled)));
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| Error::new("stream association timeout"))??;
        if let Some((peer, mut cancelled)) = paired {
            tokio::select! {
                result = forward(incoming.take().unwrap(), peer) => { result?; }
                _ = cancelled.changed() => {}
            }
        }
        drop(cleanup);
        Ok(())
    }
}

// EOF half-closes the opposite writer while the remaining reply drains.
pub(crate) async fn forward(mut source: BoxStream, mut destination: BoxStream) -> Result<(u64, u64), Error> {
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
            relay_chunks(source_buffered, source_recv, destination_send),
            relay_chunks(destination_buffered, destination_recv, source_send)
        )
        .map_err(|error| Error::new(error.to_string()));
    }
    tokio::io::copy_bidirectional(&mut source, &mut destination)
        .await
        .map_err(|error| Error::new(error.to_string()))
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
) -> std::io::Result<u64> {
    let mut direction = Direction {
        recv,
        send,
        code: quinn::VarInt::from_u32(0),
        finished: false,
    };
    let mut total = buffered.len() as u64;
    let mut pending = (!buffered.is_empty()).then(|| buffered.into());
    loop {
        let bytes = match pending.take() {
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
        if let Err(error) = direction.send.write_chunk(bytes).await {
            if let quinn::WriteError::Stopped(code) = error {
                direction.code = code;
            }
            return Err(error.into());
        }
    }
    direction.send.finish()?;
    direction.finished = true;
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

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
        let relay = tokio::spawn(forward(source, destination));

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
        let relay = tokio::spawn(forward(source, destination));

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

        let forwarded = tokio::time::timeout(Duration::from_secs(10), forward(source, destination));
        assert_eq!(forwarded.await.unwrap().unwrap(), (1 << 20, 1 << 20));
        assert_eq!(caller.await.unwrap(), reply);
        assert_eq!(callee.await.unwrap(), request);
    }

    #[test]
    fn references_are_strict_and_cannot_replace_an_existing_grant() {
        let registry = Registry::default();
        registry.attach(1);
        registry.attach(2);
        let value = reference([3; 32]);
        registry
            .grant(1, 2, &[Value::Str("name".into()), value.clone()], Some((2, 9)))
            .unwrap();
        assert!(registry.grant(1, 3, std::slice::from_ref(&value), None).is_err());
        assert_eq!(registry.grants.lock().unwrap()[&[3; 32]].parties, [1, 2]);
        assert!(token(&Value::Dict(HashMap::from([(KEY.into(), Value::Bool(true))]))).is_err());
        assert!(token(&Value::Str("ordinary".into())).unwrap().is_none());
        registry.finish_invocation(2, 9);
        assert!(registry.grants.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn only_the_authorized_rpc_endpoints_can_pair_and_half_close() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let registry = Arc::new(Registry::default());
            registry.attach(1);
            registry.attach(2);
            registry.attach(3);
            registry.grant(1, 2, &[reference([7; 32])], Some((2, 9))).unwrap();
            let (mut attacker, incoming) = duplex(64);
            attacker.write_all(&[7; 32]).await.unwrap();
            assert!(registry.relay(3, Box::new(incoming)).await.is_err());
            assert_eq!(registry.grants.lock().unwrap()[&[7; 32]].parties, [1, 2]);

            let (mut caller, incoming) = duplex(64);
            let (mut backend, outgoing) = duplex(64);
            caller.write_all(&[7; 32]).await.unwrap();
            backend.write_all(&[7; 32]).await.unwrap();
            let first = tokio::spawn({
                let registry = registry.clone();
                async move { registry.relay(1, Box::new(incoming)).await }
            });
            let second = tokio::spawn({
                let registry = registry.clone();
                async move { registry.relay(2, Box::new(outgoing)).await }
            });
            let send = async {
                caller.write_all(b"request").await.unwrap();
                caller.shutdown().await.unwrap();
                let mut response = Vec::new();
                caller.read_to_end(&mut response).await.unwrap();
                assert_eq!(response, vec![42; 128 * 1024]);
            };
            let receive = async {
                let mut request = Vec::new();
                backend.read_to_end(&mut request).await.unwrap();
                assert_eq!(request, b"request");
                registry.finish_invocation(2, 9);
                tokio::task::yield_now().await;
                backend.write_all(&vec![42; 128 * 1024]).await.unwrap();
                backend.shutdown().await.unwrap();
            };
            tokio::join!(send, receive);
            first.await.unwrap().unwrap();
            second.await.unwrap().unwrap();
            assert!(registry.grants.lock().unwrap().is_empty());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn detaching_a_session_closes_a_waiting_stream() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let registry = Arc::new(Registry::default());
            registry.attach(1);
            registry.attach(2);
            registry.grant(1, 2, &[reference([5; 32])], None).unwrap();
            let (mut caller, incoming) = duplex(64);
            caller.write_all(&[5; 32]).await.unwrap();
            let waiting = tokio::spawn({
                let registry = registry.clone();
                async move { registry.relay(1, Box::new(incoming)).await }
            });
            while registry.grants.lock().unwrap()[&[5; 32]].waiting.is_none() {
                tokio::task::yield_now().await;
            }
            registry.detach(2);
            assert!(waiting.await.unwrap().is_err());
            assert_eq!(caller.read(&mut [0]).await.unwrap(), 0);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn memory_pipes_close_on_session_leave_before_an_rpc_grant() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let registry = Arc::new(Registry::default());
            registry.attach(1);
            let open = registry.memory_opener(1).unwrap();
            let (_, mut stream) = offer(&open).await.unwrap();
            while registry.pending.available_permits() == CAPACITY {
                tokio::task::yield_now().await;
            }
            registry.detach(1);
            assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            assert!(registry.grants.lock().unwrap().is_empty());
            assert!(offer(&open).await.is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_old_memory_opener_cannot_claim_a_reused_session_id() {
        let registry = Arc::new(Registry::default());
        registry.attach(1);
        let old = registry.memory_opener(1).unwrap();
        registry.detach(1);
        registry.attach(1);
        assert!(offer(&old).await.is_err());
        let replacement = registry.memory_opener(1).unwrap();
        let (_, stream) = offer(&replacement).await.unwrap();
        drop(stream);
        registry.detach(1);
    }

    #[cfg(feature = "rpc-streams")]
    #[tokio::test]
    async fn external_carriers_require_the_live_authenticated_identity() {
        use crate::router::{RealmConfig, Router};
        use crate::{joiner::join, peer::MemoryPeer, session::Session};
        use wampproto::authenticators::anonymous::AnonymousAuthenticator;

        let router = Router::new();
        router.add_realm("test", RealmConfig::default()).unwrap();
        let (client, server) = MemoryPeer::pair(16);
        let (ready, mut waiting) = watch::channel(None);
        let host = router.clone();
        let accepted = tokio::spawn(async move {
            host.accept_notified(server, Box::new(wampproto::serializers::codec::Codec::Json), ready)
                .await
        });
        let (peer, details) = join(
            client,
            "test",
            Box::new(wampproto::serializers::codec::Codec::Json),
            Box::new(AnonymousAuthenticator::default()),
        )
        .await
        .unwrap();
        let session = Session::new(details, peer, Box::new(wampproto::serializers::codec::Codec::Json));
        let mut identity = waiting
            .wait_for(|details| details.is_some())
            .await
            .unwrap()
            .clone()
            .unwrap();
        let original = identity.clone();
        assert!(router.rpc_stream_opener(&identity).is_ok());
        identity.authid.push_str("-forged");
        assert!(router.rpc_stream_opener(&identity).is_err());
        identity.authid = original.authid.clone();
        identity.auth_role.push_str("-forged");
        assert!(router.rpc_stream_opener(&identity).is_err());
        identity.auth_role = original.auth_role.clone();
        identity.created_at.push_str("-stale");
        assert!(router.rpc_stream_opener(&identity).is_err());
        identity.created_at = original.created_at.clone();
        session.leave().await.unwrap();
        accepted.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while router.rpc_stream_opener(&identity).is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
