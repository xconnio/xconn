use crate::{
    Error, Serializer,
    joiner::{JoinFailure, join_answered},
    peer::TransportPeer,
    session::Session,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use wampproto::{authenticators::authenticator::ClientAuthenticator, serializers::codec::Codec};

/// How long a connect waits for a stream when the peer's QUIC stream limit is reached.
/// Streams that just ended may not have been returned yet.
#[cfg(feature = "quic")]
const STREAM_WAIT: Duration = Duration::from_secs(1);

/// How long closing a session waits for the router to read what was sent.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

pub(super) enum Transport {
    #[cfg(feature = "quic")]
    Quic(super::quic::Connection),
    #[cfg(feature = "yamux")]
    Yamux(super::yamux::ClientConnection),
}

impl Transport {
    pub(super) fn shared(self) -> Arc<Connection> {
        Arc::new(Connection {
            transport: self,
            stale: AtomicBool::new(false),
            answered: AtomicBool::new(false),
        })
    }
}

pub(crate) struct Connection {
    transport: Transport,
    stale: AtomicBool,
    /// Whether a router has answered a join, which shows that the peer speaks WAMP.
    answered: AtomicBool,
}

// Closed sessions can still retain QUIC stream handles. Explicitly stop
// keepalive when the last live session and the pool release their owner.
#[cfg(feature = "quic")]
impl Drop for Connection {
    fn drop(&mut self) {
        match &self.transport {
            Transport::Quic(c) => c.close(),
            #[cfg(feature = "yamux")]
            Transport::Yamux(_) => {}
        }
    }
}

/// Invalidates the connection unless disarmed. A timed-out or cancelled join only drops its
/// future, and the peer may be unreachable, so the next connect must dial.
struct PendingJoin(Option<Arc<Connection>>);

impl PendingJoin {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for PendingJoin {
    fn drop(&mut self) {
        if let Some(connection) = &self.0 {
            connection.invalidate();
        }
    }
}

impl Connection {
    fn name(&self) -> &'static str {
        match &self.transport {
            #[cfg(feature = "quic")]
            Transport::Quic(_) => "quic",
            #[cfg(feature = "yamux")]
            Transport::Yamux(_) => "yamux",
        }
    }

    #[cfg(feature = "rpc-streams")]
    fn streams(&self) -> Arc<crate::stream_ids::Streams> {
        match &self.transport {
            #[cfg(feature = "quic")]
            Transport::Quic(c) => c.streams.clone(),
            #[cfg(feature = "yamux")]
            Transport::Yamux(c) => c.streams.clone(),
        }
    }

    pub(crate) fn closed(&self) -> bool {
        self.stale.load(Ordering::Relaxed)
            || match &self.transport {
                #[cfg(feature = "quic")]
                Transport::Quic(c) => c.closed(),
                #[cfg(feature = "yamux")]
                Transport::Yamux(c) => c.closed(),
            }
    }

    /// The connection failed before showing that its peer is a WAMP router.
    pub(crate) fn failed_unanswered(&self) -> bool {
        self.closed() && !self.answered.load(Ordering::Relaxed)
    }

    // Invalidate only this generation. Existing streams keep their owner.
    fn invalidate(&self) {
        self.stale.store(true, Ordering::Relaxed);
    }

    pub(super) fn publish(self: &Arc<Self>, slot: Option<Dial>) {
        if let Some(mut slot) = slot {
            *slot = Some(self.clone());
        }
    }

    pub(crate) async fn handshake(self: Arc<Self>, codec: Codec) -> Result<Handshake, Error> {
        let stream: super::rawsocket::BoxStream = match &self.transport {
            #[cfg(feature = "quic")]
            Transport::Quic(c) => Box::new(
                tokio::time::timeout(STREAM_WAIT, c.open_raw())
                    .await
                    .map_err(|_| Error::new("QUIC connection stream limit reached"))?
                    .inspect_err(|_| self.invalidate())?,
            ),
            #[cfg(feature = "yamux")]
            Transport::Yamux(c) => c.open().await.map_err(|error| {
                if !matches!(error, xconn_framing::yamux::ConnectionError::TooManyStreams) {
                    self.invalidate();
                }
                Error::new(error.to_string())
            })?,
        };
        let pending = PendingJoin(Some(self.clone()));
        let peer = super::multiplex::client_handshake(stream, codec).await?;
        pending.disarm();
        Ok(Handshake { connection: self, peer })
    }
}

pub(crate) struct Handshake {
    pub(super) connection: Arc<Connection>,
    peer: Box<dyn TransportPeer>,
}

impl Handshake {
    pub(crate) async fn join(
        self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        self.join_answered(realm, serializer, auth)
            .await
            .map_err(|failure| failure.error)
    }

    /// Join `realm`. A failure says whether the router answered, which shows it speaks WAMP.
    pub(crate) async fn join_answered(
        self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Box<JoinFailure>> {
        let Self { connection, peer } = self;
        let pending = PendingJoin(Some(connection.clone()));
        let result = join_answered(peer, realm, serializer.clone(), auth).await;
        if !matches!(&result, Err(failure) if failure.transport_error) {
            pending.disarm();
        }
        if result.as_ref().map_or_else(|failure| failure.answered, |_| true) {
            connection.answered.store(true, Ordering::Relaxed);
        }
        let (peer, details) = result?;
        let peer = Box::new(SessionPeer {
            peer,
            connection: Mutex::new(Some(connection.clone())),
        });
        let session = Session::new(details, peer, serializer).with_transport(connection.name());
        #[cfg(feature = "rpc-streams")]
        let session = session.with_streams(connection.streams());
        Ok(session)
    }
}

struct SessionPeer {
    peer: Box<dyn TransportPeer>,
    connection: Mutex<Option<Arc<Connection>>>,
}

impl std::fmt::Debug for SessionPeer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionPeer")
    }
}

#[async_trait::async_trait]
impl TransportPeer for SessionPeer {
    fn send_limit(&self) -> usize {
        self.peer.send_limit()
    }

    async fn read(&self) -> Result<Vec<u8>, Error> {
        self.peer.read().await
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
        self.peer.write(data).await
    }

    async fn write_batch(&self, messages: Vec<Vec<u8>>) -> Result<(), Error> {
        self.peer.write_batch(messages).await
    }

    fn try_read(&self) -> Option<Result<Vec<u8>, Error>> {
        self.peer.try_read()
    }

    fn hold_writes(&self) {
        self.peer.hold_writes()
    }

    async fn flush(&self) -> Result<(), Error> {
        self.peer.flush().await
    }

    fn can_ping(&self) -> bool {
        self.peer.can_ping()
    }

    fn in_process(&self) -> bool {
        self.peer.in_process()
    }

    async fn ping(&self, timeout: Option<Duration>) -> Result<Duration, Error> {
        self.peer.ping(timeout).await.inspect_err(|_| {
            // A closed session has no connection here, so its ping says nothing about siblings.
            if let Some(connection) = self.connection.lock().unwrap().as_ref() {
                connection.invalidate();
            }
        })
    }

    async fn close(&self) -> Result<(), Error> {
        let connection = self.connection.lock().unwrap().take();
        let result = self.peer.close().await;
        // Closing the connection discards data the router has not read, so wait for the router to
        // finish the stream. This also frees the stream for others if the session handle is kept.
        self.peer.drain(DRAIN_TIMEOUT).await;
        drop(connection);
        result
    }
}

type Entry = Arc<AsyncMutex<Option<Arc<Connection>>>>;
pub(crate) type Dial = OwnedMutexGuard<Option<Arc<Connection>>>;

// One lock per URL. Cancellation drops the guard, allowing the next
// waiter to dial. Never hold the map lock across network I/O.
#[derive(Default)]
pub(crate) struct Connections(Mutex<HashMap<String, Entry>>);

impl Connections {
    /// Waits for another connect dialing `url`. After `wait`, one waiter takes over from the
    /// stalled dial and the others wait for it instead.
    pub(crate) async fn lock(&self, url: &str, wait: Duration) -> Dial {
        let entry = {
            let mut map = self.0.lock().unwrap();
            map.retain(|_, entry| {
                Arc::strong_count(entry) > 1
                    || entry
                        .try_lock()
                        .is_ok_and(|slot| slot.as_ref().is_some_and(|c| !c.closed()))
            });
            map.entry(url.to_owned()).or_default().clone()
        };
        if let Ok(slot) = tokio::time::timeout(wait, entry.clone().lock_owned()).await {
            return slot;
        }
        let current = {
            let mut map = self.0.lock().unwrap();
            let current = map.entry(url.to_owned()).or_default();
            if Arc::ptr_eq(current, &entry) {
                let slot = unshared();
                *current = Dial::mutex(&slot).clone();
                return slot;
            }
            current.clone()
        };
        current.lock_owned().await
    }
}

/// A slot that no other connect can see.
pub(super) fn unshared() -> Dial {
    Entry::default().try_lock_owned().expect("a new slot is unlocked")
}
