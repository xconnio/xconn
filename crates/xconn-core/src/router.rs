//! Async realm runtime. WAMP routing and authentication are delegated to wampproto.
use super::{
    guard::{self, Access, Guard, Guards, PendingRequest},
    joiner::join,
    peer::{MemoryPeer, Peer},
    probe::{ProbeKind, ProbeWatch, Probes, Target, Updates},
    session::Session,
};
use crate::{Error, Serializer};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, mpsc};
use wampproto::messages::payload::Payload;
use wampproto::serializers::codec::Codec;
use wampproto::{
    acceptor::{Acceptor, AcceptorAction},
    authenticators::server::AnonymousAuthenticator,
    broker::{Broker, EventDelivery},
    dealer::ConcurrentDealer,
    messages::{
        call::Call,
        cancel::Cancel,
        error::Error as ProtocolError,
        goodbye::Goodbye,
        hello::Hello,
        message::Message,
        publish::Publish,
        register::Register,
        registered::Registered,
        result::Result_,
        subscribe::Subscribe,
        subscribed::Subscribed,
        types::{Error as AuthenticationError, Value},
        unregister::Unregister,
        unregistered::Unregistered,
        unsubscribe::Unsubscribe,
    },
    routing::RoutedMessage,
    types::SessionDetails,
};

#[cfg(feature = "cluster")]
mod cluster_rpc;
mod config;
mod dispatch;

pub use config::*;
use dispatch::{call_error, dispatch_message, history_query};

/// Maximum messages processed before yielding. Buffered reads can otherwise monopolize a worker.
const READ_TURN: u32 = 32;

/// Maximum messages per write batch.
const WRITE_BATCH: usize = 32;
/// Maximum bytes per write batch. A single larger message forms its own batch.
const WRITE_BATCH_BYTES: usize = 64 * 1024;

type EventFrame = OnceLock<Result<Vec<u8>, AuthenticationError>>;

struct SharedEvent {
    message: Box<dyn Message>,
    size: usize,
    json: EventFrame,
    msgpack: EventFrame,
    cbor: EventFrame,
}

impl SharedEvent {
    fn encode(&self, serializer: &dyn Serializer) -> Result<Vec<u8>, AuthenticationError> {
        let encode = || serializer.serialize(self.message.as_ref());
        let frame = match serializer.shared_event_codec() {
            Some(Codec::Json) => &self.json,
            Some(Codec::MsgPack) => &self.msgpack,
            Some(Codec::Cbor) => &self.cbor,
            None => return encode(),
        };
        frame.get_or_init(encode).clone()
    }
}

/// The writer sends queued items in order and encodes messages outside the realm lock.
enum Outgoing {
    Event(Arc<SharedEvent>),
    Frame(Vec<u8>),
    History(Box<Result_>),
    /// The availability that a watch reports when this is written, not when it is queued.
    Probe(Arc<ProbeWatch>),
    Message(Arc<dyn Message>),
    /// Replaces everything still queued. The writer stops after sending it.
    Goodbye(Arc<dyn Message>),
}

/// The dealer's caller for requests to guards. Clients cannot have this ID.
const ROUTER_SESSION: i64 = 0;
const GUARD_OVERLAP: &str = "io.xconn.error.guard_overlap";
const SLOW_CONSUMER: &str = "xconn.close.slow_consumer";
const CALLEE_UNAVAILABLE: &str = "wamp.error.unavailable";
const GET_EVENTS: &str = "wamp.subscription.get_events";
/// Reads the event history of a topic, as `wamp.subscription.get_events` does for a subscription.
const HISTORY: &str = "io.xconn.history";
/// Counts the callees of a procedure or the subscribers of a topic.
const PROBE: &str = "io.xconn.probe";
/// The procedures of the session meta API.
const SESSION_PROCEDURES: &[&str] = &[
    "wamp.session.count",
    "wamp.session.list",
    "wamp.session.get",
    "wamp.session.kill",
    "wamp.session.kill_by_authid",
    "wamp.session.kill_by_authrole",
    "wamp.session.kill_all",
];

/// Whether a URI or pattern is below `wamp.`, where only the router answers and publishes.
fn is_reserved(uri: &str) -> bool {
    uri.split('.').next() == Some("wamp")
}

/// Limit the queue by message count as well as bytes. Router-generated messages may have no encoded size.
const MAX_QUEUED_MESSAGES: usize = 65_536;

impl Outgoing {
    /// Return true for replies to the client. EVENT, INVOCATION and INTERRUPT originate elsewhere.
    fn is_reply(&self) -> bool {
        match self {
            Outgoing::Event(_) => false,
            Outgoing::Message(message) => !matches!(message.message_type(), Value::Int(36 | 68 | 69)),
            Outgoing::History(_) | Outgoing::Probe(_) | Outgoing::Frame(_) | Outgoing::Goodbye(_) => true,
        }
    }

    /// Estimate the encoded size from the received payload and a fixed overhead.
    fn size(&self) -> usize {
        match self {
            Outgoing::Event(event) => event.size,
            Outgoing::Frame(data) => data.len(),
            Outgoing::History(result) => 64 + result.payload.size_hint(),
            Outgoing::Probe(_) => 64,
            Outgoing::Message(message) | Outgoing::Goodbye(message) => {
                64 + message.payload().map_or(0, Payload::size_hint)
            }
        }
    }
}

/// Default queue capacity per client, in bytes.
pub const DEFAULT_MAX_QUEUED_BYTES: usize = 16 * 1024 * 1024;
/// Default write deadline.
pub const DEFAULT_WRITE_DEADLINE: Duration = Duration::from_secs(10);

/// Per-client queue and write limits. See `Queue::push` and `deliver_rpc` for overflow handling.
#[derive(Clone, Copy)]
struct SlowConsumerLimits {
    max_queued_bytes: usize,
    write_deadline: Duration,
}

impl Default for SlowConsumerLimits {
    fn default() -> Self {
        Self {
            max_queued_bytes: DEFAULT_MAX_QUEUED_BYTES,
            write_deadline: DEFAULT_WRITE_DEADLINE,
        }
    }
}

/// Slow consumer status codes for `QueueState::slow`.
const QUEUE_FULL: u8 = 1;
const WRITE_DEADLINE: u8 = 2;

struct QueueState {
    /// `QUEUE_FULL` or `WRITE_DEADLINE` once the client is a slow consumer, or 0.
    slow: AtomicU8,
    bytes: AtomicUsize,
    /// Bytes of queued replies to the client's own requests.
    reply_bytes: AtomicUsize,
    messages: AtomicUsize,
    /// Number of queued replies to the client's own requests.
    reply_messages: AtomicUsize,
    max_bytes: usize,
    /// In-process sessions have no limits because the application cannot reconnect them automatically.
    limited: bool,
    /// Count read pauses that may leave a PONG unread.
    pauses: AtomicU64,
    /// Count write batches that may delay a PING.
    batches: AtomicU64,
    /// Count incoming messages so keepalive probes only idle clients.
    reads: AtomicU64,
    closing: AtomicBool,
    closed: Notify,
    /// Notified whenever the writer has written a batch.
    drained: Notify,
}

impl QueueState {
    /// Returns true if messages other than replies to the client's own requests fill the queue.
    fn full(&self) -> bool {
        // The writer lowers each total before its reply part, so loading the reply part first
        // never counts replies as other messages.
        let replies = self.reply_bytes.load(Ordering::Acquire);
        let bytes = self.bytes.load(Ordering::Relaxed);
        let reply_messages = self.reply_messages.load(Ordering::Acquire);
        let messages = self.messages.load(Ordering::Relaxed);
        self.limited
            && (bytes.saturating_sub(replies) >= self.max_bytes
                || messages.saturating_sub(reply_messages) >= MAX_QUEUED_MESSAGES)
    }

    /// Pause reads while replies to the client's own requests fill the queue.
    fn paused(&self) -> bool {
        self.limited
            && (self.reply_bytes.load(Ordering::Relaxed) >= self.max_bytes
                || self.reply_messages.load(Ordering::Relaxed) >= MAX_QUEUED_MESSAGES)
    }
}

/// Outgoing messages of one client. Queuing never waits for the client.
struct Queue {
    sender: mpsc::UnboundedSender<Outgoing>,
    state: Arc<QueueState>,
}

impl Queue {
    /// A full subscriber must disconnect rather than silently miss an event.
    /// The router's own messages, including meta events, are always queued.
    /// RPC dispatch handles full callees separately in `deliver_rpc`.
    fn push(&self, item: Outgoing, own: bool) -> Result<(), Error> {
        if self.state.closing.load(Ordering::Acquire) {
            return Ok(());
        }
        if !own
            && self.state.full()
            && (matches!(item, Outgoing::Event(_))
                || matches!(&item, Outgoing::Message(message) if message.message_type() == Value::Int(36)))
        {
            self.state.slow.store(QUEUE_FULL, Ordering::Relaxed);
            self.close(Arc::new(Goodbye {
                details: HashMap::from([(
                    "message".into(),
                    Value::Str("too many messages were waiting to be sent".into()),
                )]),
                reason: SLOW_CONSUMER.into(),
            }));
            return Ok(());
        }

        self.enqueue(item)
    }

    fn enqueue(&self, item: Outgoing) -> Result<(), Error> {
        let size = item.size();
        self.state.bytes.fetch_add(size, Ordering::Relaxed);
        if item.is_reply() {
            self.state.reply_bytes.fetch_add(size, Ordering::Relaxed);
            self.state.reply_messages.fetch_add(1, Ordering::Relaxed);
        }
        self.state.messages.fetch_add(1, Ordering::Relaxed);
        self.sender.send(item).map_err(|_| Error::new("recipient unavailable"))
    }

    /// Sends `goodbye` in place of everything still queued and ends the session.
    fn close(&self, goodbye: Arc<dyn Message>) {
        if self.state.closing.swap(true, Ordering::AcqRel) {
            return;
        }
        let goodbye = Outgoing::Goodbye(goodbye);
        self.state.bytes.fetch_add(goodbye.size(), Ordering::Relaxed);
        self.state.messages.fetch_add(1, Ordering::Relaxed);
        let _ = self.sender.send(goodbye);
        self.state.closed.notify_one();
    }
}

/// The timeout of a pending call. Dropping it disarms the timeout.
struct CallTimer {
    token: u64,
    task: Option<tokio::task::AbortHandle>,
}

impl Drop for CallTimer {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

struct Client {
    attachment: Arc<()>,
    details: Arc<SessionDetails>,
    codec: Codec,
    outgoing: Arc<Mutex<Queue>>,
    /// The state of `outgoing`, readable without its lock.
    queue: Arc<QueueState>,
    /// Timeouts of pending calls, by request ID.
    timeouts: Mutex<HashMap<i64, CallTimer>>,
}

pub(crate) struct Realm {
    #[cfg(feature = "cluster")]
    pub(crate) cluster: Option<crate::cluster::state::LocalRealm>,
    #[cfg(feature = "rpc-streams")]
    rpc_streams: Arc<super::rpc_streams::Registry>,
    config: RealmConfig,
    async_authenticator: Option<Arc<dyn AsyncAuthenticator>>,
    leave_hook: Option<LeaveHook>,
    managed_name: Option<String>,
    broker: Broker,
    dealer: ConcurrentDealer,
    probes: Probes,
    guards: Guards,
    clients: HashMap<i64, Client>,
    /// Token of the last call timeout armed, so a late timer never ends a newer call.
    next_timer: u64,
    /// Clients per encoding.
    codecs: HashMap<Codec, usize>,
    /// Bumped when roles, the authorizer or the set of client encodings change, so that
    /// connections refresh their `Snapshot`.
    version: Arc<AtomicU64>,
}

/// What a connection reads for each message without taking the realm lock.
struct Snapshot {
    version: u64,
    roles: HashMap<String, Vec<Permission>>,
    authorizer: Option<Authorizer>,
    payload_codec: Codec,
}

impl Realm {
    fn new(config: RealmConfig, managed_name: Option<String>) -> Self {
        let mut broker = Broker::new();
        broker.auto_disclose_publisher(config.disclose_publisher);
        broker.set_event_history(config.event_history.clone());
        let mut dealer = ConcurrentDealer::new(config.disclose_caller);
        let router = SessionDetails::new(
            ROUTER_SESSION,
            String::new(),
            ROUTER_AUTH_METHOD.into(),
            ROUTER_AUTH_METHOD.into(),
            false,
        );
        dealer.add_session(router).expect("the dealer has no sessions yet");
        let mut realm = Self {
            #[cfg(feature = "cluster")]
            cluster: None,
            #[cfg(feature = "rpc-streams")]
            rpc_streams: Arc::new(super::rpc_streams::Registry::default()),
            config,
            async_authenticator: None,
            leave_hook: None,
            managed_name,
            broker,
            dealer,
            probes: Probes::default(),
            guards: Guards::default(),
            clients: HashMap::new(),
            next_timer: 0,
            codecs: HashMap::new(),
            version: Arc::new(AtomicU64::new(0)),
        };
        realm.update_guard_policies();
        realm
    }

    fn update_guard_policies(&mut self) {
        let permissions = self.config.roles.values().flatten();
        self.guards.set_policies(
            permissions
                .filter(|p| p.actions.contains(&Action::Guard))
                .map(|p| (p.uri.clone(), p.matching))
                .collect(),
        );
    }

    fn deliver_event(&self, delivery: EventDelivery, own: bool) {
        let mut recipients = delivery.recipients.iter().copied();
        let count = recipients.len();
        if count == 1 {
            let recipient = recipients.next().unwrap();
            let _ = self.queue(recipient, Outgoing::Message(delivery.event.into()), own);
            return;
        }
        let event = Arc::new(SharedEvent {
            size: 64 + delivery.event.payload().map_or(0, Payload::size_hint),
            message: delivery.event,
            json: OnceLock::new(),
            msgpack: OnceLock::new(),
            cbor: OnceLock::new(),
        });
        let events = std::iter::repeat_n(event, count);
        for (recipient, event) in recipients.zip(events) {
            let _ = self.queue(recipient, Outgoing::Event(event), own);
        }
    }

    #[cfg(feature = "cluster")]
    pub(crate) fn remote_event(&mut self, message: Publish, publication: i64, publisher: Option<&SessionDetails>) {
        for delivery in self.broker.receive_event(message, publication, publisher) {
            self.deliver_event(delivery, false);
        }
    }

    fn deliver(&self, recipient: i64, message: impl Message + 'static) -> Result<(), Error> {
        self.deliver_shared(recipient, Arc::new(message))
    }

    /// Queue a message for encoding by the writer. Reject unsupported values here to keep the session open.
    fn deliver_shared(&self, recipient: i64, message: Arc<dyn Message>) -> Result<(), Error> {
        self.queue(recipient, Outgoing::Message(message), false)
    }

    /// Queues a message the router sends on its own account, which is never refused.
    fn deliver_own(&self, recipient: i64, message: Arc<dyn Message>) -> Result<(), Error> {
        self.queue(recipient, Outgoing::Message(message), true)
    }

    /// Queues `message` for `recipient`, as `Queue::push` does.
    fn queue(&self, recipient: i64, message: Outgoing, own: bool) -> Result<(), Error> {
        if let Some(client) = self.clients.get(&recipient) {
            return client.outgoing.lock().unwrap().push(message, own);
        }

        Ok(())
    }

    /// Answers invocation `request_id` with `wamp.error.unavailable` on behalf of `callee`,
    /// whose queue is full.
    fn refuse_invocation(&self, callee: i64, request_id: i64) {
        #[cfg(feature = "rpc-streams")]
        self.rpc_streams.finish_invocation(callee, request_id);
        let error = ProtocolError {
            message_type: Value::Int(68),
            request_id,
            options: HashMap::new(),
            uri: CALLEE_UNAVAILABLE.into(),
            payload: Payload::default(),
        };
        if let Ok(Some(reply)) = self.dealer.receive_message(callee, Box::new(error)) {
            self.call_ended(reply.recipient, reply.message.as_ref());
            let _ = self.deliver_own(reply.recipient, reply.message.into());
        }
    }

    /// Cancel the call timer on the final RESULT or ERROR.
    fn call_ended(&self, caller: i64, message: &dyn Message) {
        let any = message.as_any();
        let request_id = if let Some(result) = any.downcast_ref::<Result_>() {
            if result.details.get("progress") == Some(&Value::Bool(true)) {
                return;
            }
            result.request_id
        } else if let Some(error) = any.downcast_ref::<ProtocolError>()
            && error.message_type == Value::Int(48)
        {
            error.request_id
        } else {
            return;
        };
        if let Some(client) = self.clients.get(&caller) {
            client.timeouts.lock().unwrap().remove(&request_id);
        }
    }

    /// Start the timer for a pending call. Progressive inputs leave the original deadline intact.
    fn arm_timeout(&mut self, realm: &Arc<RwLock<Realm>>, caller: i64, request_id: i64, timeout: Duration) {
        self.next_timer += 1;
        let token = self.next_timer;
        if !self.dealer.has_call(caller, request_id) && !self.probes.is_open((caller, request_id)) {
            return;
        }
        let Some(client) = self.clients.get_mut(&caller) else {
            return;
        };
        if client.timeouts.get_mut().unwrap().contains_key(&request_id) {
            return;
        }
        let realm = realm.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            let mut realm = realm.write().unwrap();
            let Some(client) = realm.clients.get_mut(&caller) else {
                return;
            };
            let timeouts = client.timeouts.get_mut().unwrap();
            if timeouts.get(&request_id).map(|timer| timer.token) != Some(token) {
                return;
            }
            if let Some(mut timer) = timeouts.remove(&request_id) {
                timer.task = None;
            }
            if !realm.end_watch(caller, request_id, "wamp.error.timeout")
                && let Ok(messages) = realm.dealer.receive_timeout(caller, request_id)
            {
                realm.routed(messages);
            }
        });
        client.timeouts.get_mut().unwrap().insert(
            request_id,
            CallTimer {
                token,
                task: Some(task.abort_handle()),
            },
        );
    }

    /// The encoding a payload received in `codec` is prepared for: another client's, so it is
    /// decoded once rather than checked and decoded, or else its own, so it is only checked.
    fn payload_codec(&self, codec: Codec) -> Codec {
        self.codecs.keys().copied().find(|c| *c != codec).unwrap_or(codec)
    }

    fn changed(&self) {
        self.version.fetch_add(1, Ordering::Release);
    }

    fn snapshot(&self, codec: Codec) -> Snapshot {
        Snapshot {
            version: self.version.load(Ordering::Acquire),
            roles: self.config.roles.clone(),
            authorizer: self.config.authorizer.clone(),
            payload_codec: self.payload_codec(codec),
        }
    }

    fn routed(&mut self, messages: Vec<RoutedMessage>) {
        for routed in messages {
            #[cfg(feature = "rpc-streams")]
            if let Some(interrupt) = routed
                .message
                .as_any()
                .downcast_ref::<wampproto::messages::interrupt::Interrupt>()
            {
                self.rpc_streams
                    .finish_invocation(routed.recipient, interrupt.request_id);
            }

            if routed.recipient == ROUTER_SESSION {
                self.guard_reply(routed.message);
                continue;
            }
            #[cfg(feature = "cluster")]
            if routed.recipient < 0
                && let Some(cluster) = &self.cluster
            {
                if !cluster.forward(routed.recipient, routed.message.as_ref())
                    && let Some(inv) = routed
                        .message
                        .as_any()
                        .downcast_ref::<wampproto::messages::invocation::Invocation>()
                {
                    self.refuse_invocation(routed.recipient, inv.request_id);
                }
                continue;
            }
            self.call_ended(routed.recipient, routed.message.as_ref());
            let _ = self.deliver_own(routed.recipient, routed.message.into());
        }
    }

    /// Sends `goodbye` to client `id` in place of everything queued for it, then detaches it.
    fn close_client(&mut self, id: i64, goodbye: Arc<dyn Message>) {
        if let Some(client) = self.clients.get(&id) {
            client.outgoing.lock().unwrap().close(goodbye);
        }
        self.detach(id);
    }

    fn close_clients(&mut self, reason: &str) {
        let goodbye: Arc<dyn Message> = Arc::new(Goodbye {
            details: HashMap::new(),
            reason: reason.into(),
        });
        let ids: Vec<_> = self.clients.keys().copied().collect();
        for id in ids {
            self.close_client(id, goodbye.clone());
        }
    }

    fn detach(&mut self, id: i64) {
        #[cfg(feature = "rpc-streams")]
        self.rpc_streams.detach(id);
        if self.config.meta_api && self.clients.contains_key(&id) {
            self.meta_event(id, false);
        }

        let Some(client) = self.clients.remove(&id) else {
            return;
        };
        tracing::debug!("Session {id} left realm {}", client.details.realm);
        let codec = client.codec;
        if let Some(count) = self.codecs.get_mut(&codec) {
            *count -= 1;
            if *count == 0 {
                self.codecs.remove(&codec);
                self.changed();
            }
        }
        if let Some(hook) = &self.leave_hook {
            hook(&client.details);
        }

        for request in self.guards.take_session(id) {
            self.cancel_guard_call(request);
        }
        self.guards.remove(|guard| guard.session == id);
        let subscriptions = self.broker.remove_session(id).unwrap_or_default();
        let (messages, registrations) = self.dealer.remove_session(id).unwrap_or_default();
        #[cfg(feature = "cluster")]
        if let Some(cluster) = &mut self.cluster {
            cluster.leave(id, &registrations, &subscriptions);
        }
        let updates = self
            .probes
            .remove_session(id, registrations, subscriptions, &self.broker);
        self.routed(messages);
        self.notify_watches(updates);
    }

    fn notify_watches(&self, updates: Updates) {
        for (session, watch) in updates {
            let _ = self.queue(session, Outgoing::Probe(watch), true);
        }
    }

    /// Ends a watch that its caller canceled or whose timeout expired. Returns false if the
    /// request is not a watch.
    fn end_watch(&mut self, caller: i64, request_id: i64, uri: &str) -> bool {
        if !self.probes.close((caller, request_id)) {
            return false;
        }
        let error = call_error(request_id, uri);
        self.call_ended(caller, &error);
        let _ = self.deliver_own(caller, Arc::new(error));
        true
    }

    /// Opens a watch and queues its first result.
    fn open_watch(&mut self, session: i64, request_id: i64, kind: ProbeKind, uri: &str) {
        let router = self.answers(uri);
        let (broker, dealer) = (&self.broker, &self.dealer);
        let watch = self
            .probes
            .open((session, request_id), kind, uri, broker, || match kind {
                ProbeKind::Callees => Target::callees(uri, dealer, router),
                ProbeKind::Subscribers => Target::subscribers(uri, broker),
            });
        self.notify_watches(vec![(session, watch)]);
    }

    /// Whether a probe of `uri` by `session` finds a callee or subscriber. A publisher does not
    /// receive its own events by default, so the probing session's subscriptions are left out.
    fn probe(&self, session: i64, kind: ProbeKind, uri: &str) -> bool {
        match kind {
            ProbeKind::Callees => self.answers(uri).unwrap_or_else(|| self.dealer.has_callee(uri)),
            ProbeKind::Subscribers => self.broker.has_subscriber(uri, session),
        }
    }

    /// Whether the router answers `procedure` itself, whatever is registered. None if callees do.
    fn answers(&self, procedure: &str) -> Option<bool> {
        let history = self.broker.has_event_history();
        match procedure {
            PROBE => Some(true),
            HISTORY => Some(history),
            GET_EVENTS if history => Some(true),
            _ if self.config.meta_api && SESSION_PROCEDURES.contains(&procedure) => Some(true),
            _ if is_reserved(procedure) => Some(false),
            _ => None,
        }
    }

    fn check_attachment(&self, id: i64, attachment: &Arc<()>) -> Result<(), Error> {
        if self
            .clients
            .get(&id)
            .is_some_and(|c| Arc::ptr_eq(&c.attachment, attachment))
        {
            Ok(())
        } else {
            Err(Error::new("session detached"))
        }
    }

    fn authorize(&self, id: i64, code: i64, msg: &dyn Message, dynamic_authorized: bool) -> Result<bool, Error> {
        if matches!(code, 16 | 32 | 48 | 64) {
            let (request, request_id) =
                AuthorizationRequest::from_message(msg).ok_or_else(|| Error::new("missing URI"))?;
            let client = self.clients.get(&id).ok_or_else(|| Error::new("unknown session"))?;
            let role = &client.details.auth_role;
            let allowed = match request.guard_pattern() {
                // The router alone calls a guard.
                Some(_) if request.action == Action::Call => false,
                Some(pattern) => self.config.roles.get(role).is_some_and(|rules| {
                    rules
                        .iter()
                        .any(|p| p.allows_pattern(Action::Guard, pattern, request.matching))
                }),
                None => dynamic_authorized || request.allowed_by(&self.config.roles, role),
            };
            let reserved = match request.action {
                Action::Register => is_reserved(request.uri) || matches!(request.uri, HISTORY | PROBE),
                Action::Publish => is_reserved(request.uri),
                _ => false,
            };
            let refusal = if !request.matching.is_valid(request.uri) {
                Some("wamp.error.invalid_uri")
            } else if !allowed || reserved {
                Some("wamp.error.not_authorized")
            } else {
                None
            };
            if let Some(uri) = refusal {
                let ack = code != 16
                    || msg
                        .as_any()
                        .downcast_ref::<Publish>()
                        .is_some_and(|p| p.options.get("acknowledge") == Some(&Value::Bool(true)));
                if ack {
                    self.deliver(
                        id,
                        ProtocolError {
                            message_type: Value::Int(code),
                            request_id,
                            options: HashMap::new(),
                            uri: uri.into(),
                            payload: Payload::default(),
                        },
                    )?;
                }

                return Ok(false);
            }
        }

        Ok(true)
    }

    fn dispatch(&mut self, id: i64, msg: Box<dyn Message>, dynamic_authorized: bool) -> Result<Dispatch, Error> {
        let code = match msg.message_type() {
            Value::Int(v) => v,
            _ => return Err(Error::new("invalid message type")),
        };

        if !self.authorize(id, code, msg.as_ref(), dynamic_authorized)? {
            return Ok(Dispatch::Continue);
        }
        if self.config.meta_api && code == 48 {
            let call = msg.as_any().downcast_ref::<Call>().unwrap();

            if self.meta_call(id, call)? {
                return Ok(Dispatch::Continue);
            }
        }

        match code {
            6 => {
                self.deliver(
                    id,
                    Goodbye {
                        details: HashMap::new(),
                        reason: "wamp.close.goodbye_and_out".into(),
                    },
                )?;
                Ok(Dispatch::Close)
            }
            16 => {
                let publish = msg
                    .into_any()
                    .downcast::<Publish>()
                    .map_err(|_| Error::new("invalid PUBLISH"))?;
                #[cfg(feature = "cluster")]
                let publication = if let Some(cluster) = &self.cluster {
                    self.broker.receive_publish_with(id, *publish, |message, disclose| {
                        Some(cluster.publish(id, message, disclose))
                    })?
                } else {
                    self.broker.receive_publish(id, *publish)?
                };
                #[cfg(not(feature = "cluster"))]
                let publication = self.broker.receive_publish(id, *publish)?;

                for delivery in publication.events {
                    self.deliver_event(delivery, false);
                }

                if let Some(ack) = publication.ack {
                    self.deliver_shared(ack.recipient, ack.message.into())?;
                }

                Ok(Dispatch::Continue)
            }
            34 => {
                // The last subscriber's topic interest, removed from the cluster once the broker
                // has unsubscribed it.
                #[cfg(feature = "cluster")]
                let mut last_interest = None;
                if let Some(unsubscribe) = msg.as_any().downcast_ref::<Unsubscribe>()
                    && let Some(subscription) = self.broker.subscription(unsubscribe.subscription_id)
                    && subscription.subscribers.contains(&id)
                {
                    #[cfg(feature = "cluster")]
                    if subscription.subscribers.len() == 1 {
                        last_interest = Some(subscription.id);
                    }
                    let updates = self.probes.leave(id, subscription.into(), &self.broker);
                    self.notify_watches(updates);
                }
                let routed = self.broker.receive_message(id, msg.as_ref())?;
                #[cfg(feature = "cluster")]
                if let Some(subscription) = last_interest
                    && let Some(cluster) = &mut self.cluster
                    && routed
                        .message
                        .as_any()
                        .is::<wampproto::messages::unsubscribed::Unsubscribed>()
                {
                    cluster.unsubscribe(subscription);
                }
                self.deliver_shared(routed.recipient, routed.message.into())?;
                Ok(Dispatch::Continue)
            }
            49 => {
                let cancel = msg
                    .as_any()
                    .downcast_ref::<Cancel>()
                    .ok_or_else(|| Error::new("invalid CANCEL"))?;
                if !self.end_watch(id, cancel.request_id, "wamp.error.canceled")
                    && !self.cancel_guarded_call(id, cancel.request_id)
                {
                    let out = self.dealer.receive_cancel(id, cancel)?;
                    self.routed(out);
                }
                Ok(Dispatch::Continue)
            }
            64 | 66 => self.registration(id, msg).map(Dispatch::Deliver),
            48 => self.rpc(id, msg),
            _ => Err(Error::new("unexpected router message")),
        }
    }

    /// Handles an authorized REGISTER, or an UNREGISTER.
    fn registration(&mut self, id: i64, msg: Box<dyn Message>) -> Result<RoutedMessage, Error> {
        self.registration_with_id(id, msg, None)
    }

    fn registration_with_id(
        &mut self,
        id: i64,
        msg: Box<dyn Message>,
        grant: Option<(u64, u64)>,
    ) -> Result<RoutedMessage, Error> {
        let pattern = msg.as_any().downcast_ref::<Register>().and_then(|register| {
            let (request, request_id) = AuthorizationRequest::from_message(register)?;
            Some((request.guard_pattern()?.to_owned(), request.matching, request_id))
        });
        if let Some((uri, policy, request_id)) = &pattern
            && let Some(active) = self.guards.overlapping(uri, *policy)
        {
            tracing::trace!(
                session = id,
                pattern = uri,
                r#match = ?policy,
                active = active.uri,
                active_match = ?active.policy,
                "refused a guard that overlaps an active one"
            );
            return Ok(RoutedMessage {
                recipient: id,
                message: Box::new(ProtocolError {
                    message_type: Value::Int(64),
                    request_id: *request_id,
                    options: HashMap::new(),
                    uri: GUARD_OVERLAP.into(),
                    payload: Payload::default(),
                }),
            });
        }
        let unregister = msg
            .as_any()
            .downcast_ref::<Unregister>()
            .map(|unregister| unregister.registration_id);
        if let Some(registration) = unregister.and_then(|id| self.dealer.find_registration(id))
            && registration.callees.contains(&id)
        {
            let updates = self.probes.leave(id, registration.into(), &self.broker);
            self.notify_watches(updates);
        }

        let routed = if let Some((registration, _)) = grant {
            self.dealer.register_assigned(
                id,
                msg.as_any().downcast_ref::<Register>().unwrap(),
                registration as i64,
            )?
        } else {
            self.dealer.registration(id, msg)?
        };
        if let Some(registered) = routed.message.as_any().downcast_ref::<Registered>()
            && let Some(registration) = self.dealer.find_registration(registered.registration_id)
        {
            #[cfg(feature = "cluster")]
            if let Some(cluster) = &mut self.cluster
                && let Err(err) = cluster.register(id, registration, grant.map_or(0, |(_, claim)| claim))
            {
                // Peers could not learn about it, so undo it and tell the client.
                tracing::warn!(session = id, "registration not replicated: {err}");
                let (registration_id, request_id) = (registered.registration_id, registered.request_id);
                let _ = self.dealer.registration(
                    id,
                    Box::new(Unregister {
                        request_id: 0,
                        registration_id,
                    }),
                );
                return Ok(RoutedMessage {
                    recipient: id,
                    message: Box::new(ProtocolError {
                        message_type: Value::Int(64),
                        request_id,
                        options: HashMap::new(),
                        uri: CALLEE_UNAVAILABLE.into(),
                        payload: Payload::default(),
                    }),
                });
            }
            tracing::debug!("Session {id} registered {}", registration.procedure);
            let updates = self.probes.join(registration.into(), &self.broker);
            self.notify_watches(updates);
            if let Some((uri, policy, _)) = pattern {
                self.guards.add(Guard {
                    registration: registered.registration_id,
                    session: id,
                    uri,
                    policy,
                });
            }
        } else if routed.message.as_any().is::<Unregistered>() {
            #[cfg(feature = "cluster")]
            if let Some(cluster) = &mut self.cluster
                && let Some(reg) = unregister
            {
                cluster.unregister(id, reg);
            }
            self.guards
                .remove(|guard| guard.session == id && Some(guard.registration) == unregister);
        }
        Ok(routed)
    }

    /// Handles an authorized SUBSCRIBE: adds the subscription, refuses it, or asks a guard.
    fn subscribe(&mut self, realm: &Arc<RwLock<Realm>>, id: i64, msg: Box<dyn Message>) -> Result<(), Error> {
        let (request, _) = AuthorizationRequest::from_message(msg.as_ref()).ok_or_else(|| Error::new("missing URI"))?;
        match self.guards.check(id, request.uri, request.matching) {
            Access::Open => self.add_subscription(id, msg.as_ref()),
            Access::Ask(registration) => {
                let topic = request.uri.to_owned();
                self.ask_guard(realm, id, topic, registration, msg);
                Ok(())
            }
            Access::Refused => {
                self.refuse(id, msg.as_ref());
                Ok(())
            }
        }
    }

    fn add_subscription(&mut self, id: i64, msg: &dyn Message) -> Result<(), Error> {
        let routed = self.broker.receive_message(id, msg)?;
        if let Some(subscribed) = routed.message.as_any().downcast_ref::<Subscribed>()
            && let Some(subscription) = self.broker.subscription(subscribed.subscription_id)
        {
            tracing::debug!("Session {id} subscribed to {}", subscription.topic);
            #[cfg(feature = "cluster")]
            if let Some(cluster) = &mut self.cluster {
                cluster.subscribe(subscription);
            }
            let updates = self.probes.join(subscription.into(), &self.broker);
            self.notify_watches(updates);
        }
        self.deliver_shared(routed.recipient, routed.message.into())
    }

    /// Calls a guard for `message`, a SUBSCRIBE or history CALL of `session`. `guard_reply` or the
    /// timeout answers it.
    fn ask_guard(
        &mut self,
        realm: &Arc<RwLock<Realm>>,
        session: i64,
        topic: String,
        registration: i64,
        message: Box<dyn Message>,
    ) {
        let reachable = self
            .guards
            .get(registration)
            .and_then(|guard| self.clients.get(&guard.session))
            .is_some_and(|client| !client.outgoing.lock().unwrap().state.full());
        if !reachable || self.guards.is_full(session) {
            tracing::warn!(session, topic, "a guard or its queue of requests is unavailable");
            return self.refuse(session, message.as_ref());
        }
        let Some(details) = self.clients.get(&session).map(|client| &client.details) else {
            return;
        };

        let call = Call {
            request_id: self.guards.next_request(),
            options: HashMap::new(),
            procedure: format!("{}{topic}", guard::PROCEDURE),
            payload: Payload::new(
                None,
                Some(HashMap::from([
                    ("topic".into(), Value::Str(topic.clone())),
                    ("session".into(), Value::Int(session)),
                    ("authid".into(), Value::Str(details.authid.clone())),
                    ("authrole".into(), Value::Str(details.auth_role.clone())),
                ])),
            ),
        };
        let request = call.request_id;
        let invocation = match self.dealer.call_registration(ROUTER_SESSION, registration, call) {
            Ok(Some(routed)) if routed.recipient != ROUTER_SESSION => routed,
            _ => {
                tracing::warn!(session, topic, "a guard could not be called");
                return self.refuse(session, message.as_ref());
            }
        };
        let realm = realm.clone();
        let timer = tokio::spawn(async move {
            tokio::time::sleep(guard::TIMEOUT).await;
            let mut realm = realm.write().unwrap();
            if let Some(pending) = realm.guards.take(request) {
                tracing::warn!(
                    session = pending.session,
                    topic = pending.topic,
                    "a guard did not decide in time"
                );
                realm.cancel_guard_call(request);
                realm.refuse(pending.session, pending.message.as_ref());
            }
        })
        .abort_handle();
        self.guards.insert(
            request,
            PendingRequest {
                session,
                topic,
                registration,
                message,
                timer,
            },
        );
        // If the guard is already leaving, detaching it ends the call.
        let _ = self.deliver_own(invocation.recipient, invocation.message.into());
    }

    /// Interrupts a guard whose decision is no longer needed.
    fn cancel_guard_call(&mut self, request: i64) {
        if let Ok(Some(interrupt)) = self.dealer.abandon_call(ROUTER_SESSION, request) {
            self.routed(vec![interrupt]);
        }
    }

    /// Ends a history CALL that its caller canceled while a guard decided. Returns false if no
    /// such call waits for a guard.
    fn cancel_guarded_call(&mut self, caller: i64, request_id: i64) -> bool {
        let Some(request) = self.guards.take_call(caller, request_id) else {
            return false;
        };
        self.cancel_guard_call(request);
        let _ = self.deliver_own(caller, Arc::new(call_error(request_id, "wamp.error.canceled")));
        true
    }

    /// Applies the reply to a call by `ask_guard`. Only a lone `true` approves.
    fn guard_reply(&mut self, reply: Box<dyn Message>) {
        let reply = reply.as_any();
        let (request, decision) = if let Some(result) = reply.downcast_ref::<Result_>() {
            let decision = match (result.payload.args(), result.payload.kwargs()) {
                (Ok(Some([Value::Bool(approved)])), Ok(kwargs)) if kwargs.is_none_or(HashMap::is_empty) => {
                    Ok(*approved)
                }
                _ => Err("invalid reply"),
            };
            (result.request_id, decision)
        } else if let Some(error) = reply.downcast_ref::<ProtocolError>() {
            (error.request_id, Err(error.uri.as_str()))
        } else {
            return;
        };
        let Some(pending) = self.guards.take(request) else {
            return;
        };

        let (session, topic) = (pending.session, &pending.topic);
        let approved = match decision {
            // The guard may have been removed since it was asked.
            Ok(_) if self.guards.get(pending.registration).is_none() => {
                tracing::warn!(session, topic, "the guard was removed before it decided");
                false
            }
            Ok(approved) => {
                tracing::trace!(session, topic, approved, "a guard decided");
                approved
            }
            Err(error) => {
                tracing::warn!(session, topic, error, "a guard failed to decide");
                false
            }
        };
        if !approved {
            self.refuse(session, pending.message.as_ref());
        } else if let Some(call) = pending.message.as_any().downcast_ref::<Call>() {
            let _ = self.send_history(session, call);
        } else {
            let _ = self.add_subscription(session, pending.message.as_ref());
        }
    }

    /// Rejects a SUBSCRIBE or history CALL as if the role lacked the permission.
    fn refuse(&self, session: i64, message: &dyn Message) {
        let any = message.as_any();
        let error = if let Some(call) = any.downcast_ref::<Call>() {
            call_error(call.request_id, "wamp.error.not_authorized")
        } else if let Some(subscribe) = any.downcast_ref::<Subscribe>() {
            ProtocolError {
                message_type: Value::Int(32),
                request_id: subscribe.request_id,
                options: HashMap::new(),
                uri: "wamp.error.not_authorized".into(),
                payload: Payload::default(),
            }
        } else {
            return;
        };
        let _ = self.deliver(session, error);
    }

    /// Answers an authorized history CALL.
    fn send_history(&self, id: i64, call: &Call) -> Result<(), Error> {
        let (subscription, topic, filters) = history_query(call);
        let empty = HashMap::new();
        let filters = filters.unwrap_or(&empty);
        let result = match topic {
            Some(topic) => self.broker.topic_events(id, topic, filters),
            None => self.broker.events(id, subscription, filters),
        };
        match result {
            Ok(events) => self.queue(
                id,
                Outgoing::History(Box::new(Result_ {
                    request_id: call.request_id,
                    details: HashMap::new(),
                    payload: Payload::new(Some(vec![Value::List(events)]), None),
                })),
                false,
            ),
            Err(uri) => self.deliver(id, call_error(call.request_id, uri)),
        }
    }

    fn rpc(&self, id: i64, msg: Box<dyn Message>) -> Result<Dispatch, Error> {
        // A callee's pattern can match these, but the router has already answered those it serves.
        if let Some(call) = msg.as_any().downcast_ref::<Call>()
            && is_reserved(&call.procedure)
        {
            return Ok(Dispatch::Deliver(RoutedMessage {
                recipient: id,
                message: Box::new(call_error(call.request_id, "wamp.error.no_such_procedure")),
            }));
        }
        #[cfg(feature = "rpc-streams")]
        {
            if let Some(reply) = msg.as_any().downcast_ref::<wampproto::messages::yield_::Yield>() {
                if reply.options.get("progress") != Some(&Value::Bool(true)) {
                    self.rpc_streams.finish_invocation(id, reply.request_id);
                }
            } else if let Some(error) = msg.as_any().downcast_ref::<ProtocolError>()
                && error.message_type == Value::Int(68)
            {
                self.rpc_streams.finish_invocation(id, error.request_id);
            }
        }

        #[cfg(feature = "cluster")]
        if matches!(msg.message_type(), Value::Int(8 | 70))
            && let Some(cluster) = &self.cluster
            && cluster.reply(id, msg.as_ref())?
        {
            return Ok(Dispatch::Continue);
        }
        // Skip callees with a full queue while another callee of the registration has room.
        let ready = |callee| self.clients.get(&callee).is_none_or(|c| !c.queue.full());
        if let Some(out) = self.dealer.receive_message_with(id, msg, &ready)? {
            if out.recipient == ROUTER_SESSION {
                return Ok(Dispatch::Deliver(out));
            }
            #[cfg(feature = "rpc-streams")]
            let out = {
                let mut out = out;
                self.rpc_streams.route(id, out.recipient, out.message.as_mut())?;
                out
            };
            self.call_ended(out.recipient, out.message.as_ref());
            return Ok(Dispatch::Deliver(out));
        }

        Ok(Dispatch::Continue)
    }
}

enum Dispatch {
    Continue,
    Close,
    Deliver(RoutedMessage),
}

/// The authentication method of the router's own sessions (`Router::connect_own`).
pub const ROUTER_AUTH_METHOD: &str = "router";

/// Holds back sessions on a router returned by [`Router::staged`].
pub struct Admission(tokio::sync::watch::Sender<bool>);

impl Admission {
    /// Admit waiting and future sessions.
    pub fn open(self) {
        self.0.send_replace(true);
    }
}

#[derive(Clone, Default)]
pub struct Router {
    admission: Option<tokio::sync::watch::Receiver<bool>>,
    #[cfg(feature = "cluster")]
    cluster: Option<Arc<crate::cluster::state::Replication>>,
    max_pending_handshakes: Option<usize>,
    keepalive: Option<(Duration, Duration)>,
    slow_consumer_limits: SlowConsumerLimits,
    slow_consumers: Arc<AtomicU64>,
    authentication_override: Option<AuthenticationFactory>,
    realms: Arc<Mutex<HashMap<String, Arc<RwLock<Realm>>>>>,
    resolver: Arc<Mutex<Option<Arc<dyn RealmResolver>>>>,
}

#[derive(Clone, Default)]
pub(crate) struct SessionTransport {
    pub(crate) authenticated: Option<tokio::sync::watch::Sender<Option<SessionDetails>>>,
    #[cfg(feature = "rpc-streams")]
    pub(crate) streams: Option<Arc<super::stream_ids::Streams>>,
}

impl Router {
    pub fn with_authentication(mut self, authentication: AuthenticationFactory) -> Self {
        self.authentication_override = Some(authentication);
        self
    }

    /// Limit concurrent handshakes on each TCP listener. Established sessions do not count.
    pub fn with_max_pending_handshakes(mut self, limit: usize) -> Result<Self, Error> {
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit) {
            return Err(Error::new(format!(
                "the pending handshake limit must be between 1 and {}",
                tokio::sync::Semaphore::MAX_PERMITS
            )));
        }
        self.max_pending_handshakes = Some(limit);
        Ok(self)
    }

    /// The handshake limit for each TCP listener created with this router.
    pub fn max_pending_handshakes(&self) -> usize {
        self.max_pending_handshakes
            .unwrap_or(crate::server::MAX_PENDING_HANDSHAKES)
    }

    /// Ping network clients after `interval` of inactivity. Disconnect clients that fail to reply within `timeout`.
    /// Skip in-process sessions and transports without ping support, including WebRTC.
    pub fn with_keepalive(mut self, interval: Duration, timeout: Duration) -> Result<Self, Error> {
        if interval.is_zero() || timeout.is_zero() {
            return Err(Error::new("keepalive interval and timeout must be positive"));
        }
        self.keepalive = Some((interval, timeout));
        Ok(self)
    }

    /// Returns the number of clients disconnected as slow consumers so far.
    pub fn slow_consumer_count(&self) -> u64 {
        self.slow_consumers.load(Ordering::Relaxed)
    }

    /// Set the queue limit and write deadline for network clients. The defaults are 16 MiB and 10 seconds.
    /// In-process sessions are exempt.
    pub fn with_slow_consumer_limits(
        mut self,
        max_queued_bytes: usize,
        write_deadline: Duration,
    ) -> Result<Self, Error> {
        if max_queued_bytes == 0 || write_deadline.is_zero() {
            return Err(Error::new("slow consumer limits must be positive"));
        }
        self.slow_consumer_limits = SlowConsumerLimits {
            max_queued_bytes,
            write_deadline,
        };
        Ok(self)
    }

    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(feature = "cluster")]
    /// Start a router with replicated state. Keep the returned cluster alive to run its links.
    pub async fn clustered(config: crate::cluster::ClusterConfig) -> Result<(Self, crate::cluster::Cluster), Error> {
        let incarnation = crate::cluster::new_incarnation()?;
        let state = Arc::new(crate::cluster::state::Replication::new(config.node, incarnation)?);
        let cluster = crate::cluster::Cluster::start_with_incarnation(config, state.clone(), incarnation).await?;
        Ok((
            Self {
                cluster: Some(state),
                ..Self::default()
            },
            cluster,
        ))
    }

    #[cfg(feature = "cluster")]
    /// Copy the last synchronized state of a connected peer for inspection.
    pub fn peer_state(&self, node: u16) -> Option<crate::cluster::NodeState> {
        self.cluster.as_ref()?.snapshot(node)
    }

    pub fn add_realm(&self, name: impl Into<String>, config: RealmConfig) -> Result<(), Error> {
        self.insert_realm(name.into(), config, false, None)
    }

    pub(crate) fn add_managed_realm(&self, name: String, config: RealmConfig) -> Result<(), Error> {
        self.insert_realm(name, config, true, None)
    }

    /// Install authentication for future network joins to an existing realm.
    /// A router-wide authentication override takes precedence.
    pub fn set_async_authenticator(&self, name: &str, authenticator: Arc<dyn AsyncAuthenticator>) -> Result<(), Error> {
        let realms = self.realms.lock().unwrap();
        let realm = realms.get(name).ok_or_else(|| Error::new("no such realm"))?;
        realm.write().unwrap().async_authenticator = Some(authenticator);
        Ok(())
    }

    /// Delegate network join requests for unknown realms to `resolver`.
    pub fn set_realm_resolver(&self, resolver: Arc<dyn RealmResolver>) {
        *self.resolver.lock().unwrap() = Some(resolver);
    }

    /// Call `hook` whenever a session leaves the realm.
    pub fn set_leave_hook(&self, name: &str, hook: LeaveHook) -> Result<(), Error> {
        let realms = self.realms.lock().unwrap();
        let realm = realms.get(name).ok_or_else(|| Error::new("no such realm"))?;
        realm.write().unwrap().leave_hook = Some(hook);
        Ok(())
    }

    /// Create a realm with an asynchronous authentication policy.
    pub fn add_realm_with_async_authenticator(
        &self,
        name: impl Into<String>,
        config: RealmConfig,
        authenticator: Arc<dyn AsyncAuthenticator>,
    ) -> Result<(), Error> {
        self.insert_realm(name.into(), config, false, Some(authenticator))
    }

    fn insert_realm(
        &self,
        name: String,
        config: RealmConfig,
        managed: bool,
        authenticator: Option<Arc<dyn AsyncAuthenticator>>,
    ) -> Result<(), Error> {
        config.event_history.validate()?;
        let mut realms = self.realms.lock().unwrap();
        if realms.contains_key(&name) {
            return Err(Error::new("realm already exists"));
        }
        let realm = self.build_realm(&name, config, managed, authenticator);
        realms.insert(name, realm);
        Ok(())
    }

    fn build_realm(
        &self,
        name: &str,
        config: RealmConfig,
        managed: bool,
        authenticator: Option<Arc<dyn AsyncAuthenticator>>,
    ) -> Arc<RwLock<Realm>> {
        let managed_name = managed.then(|| name.to_owned());
        let mut realm = Realm::new(config, managed_name);
        #[cfg(feature = "cluster")]
        if let Some(cluster) = &self.cluster {
            realm.cluster = Some(cluster.realm(name));
        }
        realm.async_authenticator = authenticator;
        let realm = Arc::new(RwLock::new(realm));
        #[cfg(feature = "cluster")]
        if let Some(cluster) = &self.cluster {
            cluster.bind(name, &realm);
        }
        realm
    }

    /// Validate the entire change before replacing standalone realms. Include a name in
    /// both sets to replace its roles and authentication and disconnect its old sessions.
    /// Managed realms and aliases have separate ownership and cannot be replaced here.
    pub fn configure_realms(
        &self,
        remove: &std::collections::HashSet<String>,
        add: HashMap<String, RealmConfig>,
    ) -> Result<(), Error> {
        for config in add.values() {
            config.event_history.validate()?;
        }
        let mut realms = self.realms.lock().unwrap();
        for name in remove {
            let old = realms.get(name).ok_or_else(|| Error::new("no such realm"))?;
            if old.read().unwrap().managed_name.is_some()
                || realms.iter().any(|(other, r)| other != name && Arc::ptr_eq(old, r))
            {
                return Err(Error::new("cannot replace a managed or aliased realm"));
            }
        }
        if add
            .keys()
            .any(|name| realms.contains_key(name) && !remove.contains(name))
        {
            return Err(Error::new("realm already exists"));
        }
        let retired: Vec<_> = remove.iter().filter_map(|name| realms.remove(name)).collect();
        for (name, config) in add {
            let realm = self.build_realm(&name, config, false, None);
            realms.insert(name, realm);
        }
        drop(realms);
        for old in retired {
            old.write().unwrap().close_clients("wamp.close.close_realm");
        }

        Ok(())
    }

    fn realm(&self, name: &str) -> Result<Arc<RwLock<Realm>>, Error> {
        self.realms
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| Error::new("no such realm"))
    }

    pub fn has_realm(&self, name: &str) -> bool {
        self.realms.lock().unwrap().contains_key(name)
    }

    pub fn add_alias(&self, name: &str, alias: impl Into<String>) -> Result<(), Error> {
        let mut realms = self.realms.lock().unwrap();
        let realm = realms.get(name).cloned().ok_or_else(|| Error::new("no such realm"))?;
        let alias = alias.into();

        if realms.contains_key(&alias) {
            return Err(Error::new("realm already exists"));
        }

        realms.insert(alias, realm);
        Ok(())
    }

    pub fn sessions(&self, name: &str) -> Result<Vec<SessionDetails>, Error> {
        let realm = self.realm(name)?;
        let result = realm
            .read()
            .unwrap()
            .clients
            .values()
            .map(|c| (*c.details).clone())
            .collect();
        Ok(result)
    }

    pub async fn connect(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        let (client, server) = MemoryPeer::routed_pair(256);
        let router = self.clone();
        let accepting = serializer.clone();
        let (ready, mut waiting) = tokio::sync::watch::channel(None);
        tokio::spawn(async move {
            let _ = router.accept_notified(server, accepting, ready).await;
        });
        let (peer, details) =
            tokio::time::timeout(Duration::from_secs(10), join(client, realm, serializer.clone(), auth))
                .await
                .map_err(|_| Error::new("handshake timeout"))??;
        waiting
            .wait_for(|value| value.is_some())
            .await
            .map_err(|_| Error::new("internal attachment failed"))?;
        Ok(Session::new(details, peer, serializer))
    }

    /// Return a clone for staged listeners. New connections wait until
    /// [`Admission::open`] is called. Dropping the admission first rejects them.
    pub fn staged(&self) -> (Self, Admission) {
        let (activate, gate) = tokio::sync::watch::channel(false);
        let mut pending = self.clone();
        pending.admission = Some(gate);
        (pending, Admission(activate))
    }

    pub async fn accept(&self, peer: Box<dyn Peer>, serializer: Box<dyn Serializer>) -> Result<(), Error> {
        self.accept_with_permit(peer, serializer, None).await
    }

    /// Release the listener's permit when authentication finishes or the handshake fails.
    pub async fn accept_with_permit(
        &self,
        peer: Box<dyn Peer>,
        serializer: Box<dyn Serializer>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(), Error> {
        self.accept_transport(peer, serializer, SessionTransport::default(), permit)
            .await
    }

    pub async fn accept_notified(
        &self,
        peer: Box<dyn Peer>,
        serializer: Box<dyn Serializer>,
        authenticated: tokio::sync::watch::Sender<Option<SessionDetails>>,
    ) -> Result<(), Error> {
        self.accept_transport(
            peer,
            serializer,
            SessionTransport {
                authenticated: Some(authenticated),
                #[cfg(feature = "rpc-streams")]
                streams: None,
            },
            None,
        )
        .await
    }

    pub(crate) async fn accept_transport(
        &self,
        peer: Box<dyn Peer>,
        serializer: Box<dyn Serializer>,
        transport: SessionTransport,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(), Error> {
        if let Some(gate) = &self.admission
            && !*gate.borrow()
        {
            let mut gate = gate.clone();
            if gate.wait_for(|active| *active).await.is_err() {
                let _ = peer.close().await;
                return Err(Error::new("listener activation cancelled"));
            }
        }
        let peer: Arc<dyn Peer> = peer.into();
        // Release the handshake future before parking the long-lived connection task.
        let handshake = Box::pin(self.handshake(peer.as_ref(), serializer.as_ref())).await;
        drop(permit);
        let result = match handshake {
            Ok((realm, details, welcome)) => {
                self.run_established(realm, peer.clone(), serializer, details, transport, Some(welcome))
                    .await
            }
            Err(error) => Err(error),
        };
        let _ = peer.close().await;
        result
    }

    async fn handshake(
        &self,
        peer: &dyn Peer,
        serializer: &dyn Serializer,
    ) -> Result<(Arc<RwLock<Realm>>, Arc<SessionDetails>, Vec<u8>), Error> {
        let hello = tokio::time::timeout(Duration::from_secs(10), peer.read())
            .await
            .map_err(|_| Error::new("HELLO timeout"))??;
        let msg = match serializer.deserialize(hello).map_err(Error::from) {
            Ok(msg) if msg.as_any().is::<Hello>() => msg,
            other => {
                let err = other.err().unwrap_or_else(|| Error::new("expected HELLO"));
                peer.write(serializer.serialize(&protocol_violation(&err))?).await?;
                return Err(err);
            }
        };
        let hello = msg.as_any().downcast_ref::<Hello>().unwrap();
        let realm = self.realms.lock().unwrap().get(&hello.realm).cloned();
        let resolver = match &realm {
            Some(_) => None,
            None if self.authentication_override.is_none() => self
                .resolver
                .lock()
                .unwrap()
                .clone()
                .filter(|resolver| resolver.handles(&hello.realm)),
            None => None,
        };
        let (factory, policy, meta_api, event_history): (
            AuthenticationFactory,
            Option<Arc<dyn AsyncAuthenticator>>,
            bool,
            bool,
        ) = match (&realm, &resolver) {
            (Some(realm), _) => {
                let realm = realm.read().unwrap();
                let factory = self
                    .authentication_override
                    .clone()
                    .unwrap_or_else(|| realm.config.authentication.clone());
                let policy = if self.authentication_override.is_none() {
                    realm.async_authenticator.clone()
                } else {
                    None
                };
                (factory, policy, realm.config.meta_api, realm.broker.has_event_history())
            }
            (None, Some(resolver)) => (
                Arc::new(|| Box::new(AnonymousAuthenticator)),
                Some(resolver.clone() as Arc<dyn AsyncAuthenticator>),
                false,
                false,
            ),
            (None, None) => return reject_unknown_realm(peer, serializer).await,
        };
        let mut acceptor = Acceptor::new(serializer.clone_box(), factory())
            .with_session_meta_api(meta_api)
            .with_event_history(event_history);
        let policy = policy.map(|policy| {
            let methods = policy.methods(&hello.realm, &hello.authid);
            (policy, methods)
        });
        let mut message = msg;
        let (welcome, details) = loop {
            let response = if let Some((policy, methods)) = &policy {
                match acceptor.begin_message_with_methods(message.as_ref(), methods)? {
                    AcceptorAction::Send(response) => response,
                    AcceptorAction::Authenticate(request) => {
                        let response = tokio::time::timeout(Duration::from_secs(10), policy.authenticate(&request))
                            .await
                            .unwrap_or_else(|_| Err(AuthenticationError::new("authentication timed out")))
                            .and_then(|response| match &realm {
                                Some(realm)
                                    if !realm.read().unwrap().config.roles.contains_key(&response.auth_role) =>
                                {
                                    Err(AuthenticationError::new("unknown authentication role"))
                                }
                                // Check the role after the resolver creates the realm.
                                _ => Ok(response),
                            });
                        acceptor.complete_authentication(response)?
                    }
                }
            } else {
                acceptor.receive_message(message.as_ref())?
            };
            let data = serializer.serialize(response.as_ref())?;
            if let Ok(details) = acceptor.session_details() {
                break (data, details.clone());
            }
            peer.write(data).await?;
            if response.as_any().is::<wampproto::messages::abort::Abort>() {
                return Err(Error::new("authentication failed"));
            }
            let data = tokio::time::timeout(Duration::from_secs(10), peer.read())
                .await
                .map_err(|_| Error::new("authentication timeout"))??;
            message = serializer.deserialize(data)?;
        };

        let realm = match realm {
            Some(realm) => realm,
            None => match self.resolved(resolver, &details).await {
                Ok(realm) => realm,
                Err(reason) => {
                    let abort = wampproto::messages::abort::Abort {
                        details: HashMap::new(),
                        reason,
                        args: None,
                        kwargs: None,
                    };
                    peer.write(serializer.serialize(&abort)?).await?;
                    return Err(Error::new("realm not resolved"));
                }
            },
        };
        Ok((realm, Arc::new(details), welcome))
    }

    async fn resolved(
        &self,
        resolver: Option<Arc<dyn RealmResolver>>,
        details: &SessionDetails,
    ) -> Result<Arc<RwLock<Realm>>, String> {
        let failed = "wamp.error.authentication_failed".to_owned();
        let resolver = resolver.ok_or_else(|| failed.clone())?;
        tokio::time::timeout(Duration::from_secs(10), resolver.resolve(details))
            .await
            .map_err(|_| failed.clone())?
            .map_err(|error| error.reason.unwrap_or_else(|| failed.clone()))?;
        let realm = self.realms.lock().unwrap().get(&details.realm).cloned();
        realm
            .filter(|realm| realm.read().unwrap().config.roles.contains_key(&details.auth_role))
            .ok_or_else(|| "wamp.error.no_such_realm".to_owned())
    }

    async fn run_established(
        &self,
        realm: Arc<RwLock<Realm>>,
        peer: Arc<dyn Peer>,
        serializer: Box<dyn Serializer>,
        details: Arc<SessionDetails>,
        transport: SessionTransport,
        welcome: Option<Vec<u8>>,
    ) -> Result<(), Error> {
        let id = details.id;
        tracing::debug!(
            "Session {id} joined realm {} (authid {}, role {})",
            details.realm,
            details.authid,
            details.auth_role
        );
        let session = details.clone();
        let attachment = Arc::new(());
        let (sender, mut incoming) = mpsc::unbounded_channel::<Outgoing>();
        let limits = self.slow_consumer_limits;
        let network_peer = welcome.is_some();
        let in_process = peer.in_process();
        let queue_state = Arc::new(QueueState {
            slow: AtomicU8::new(0),
            bytes: AtomicUsize::new(0),
            reply_bytes: AtomicUsize::new(0),
            messages: AtomicUsize::new(0),
            reply_messages: AtomicUsize::new(0),
            max_bytes: limits.max_queued_bytes,
            limited: !in_process,
            pauses: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            closing: AtomicBool::new(false),
            closed: Notify::new(),
            drained: Notify::new(),
        });
        let outgoing = Queue {
            sender,
            state: queue_state.clone(),
        };
        if let Some(welcome) = welcome {
            // Queue WELCOME first. It will only be sent if the session attaches.
            outgoing.push(Outgoing::Frame(welcome), true)?;
        }
        let attached = {
            // A realm may have been removed while this peer was authenticating.
            let realms = self.realms.lock().unwrap();
            if realms
                .get(&details.realm)
                .is_some_and(|current| Arc::ptr_eq(current, &realm))
            {
                let mut realm = realm.write().unwrap();
                if network_peer
                    && self.authentication_override.is_none()
                    && realm.async_authenticator.is_some()
                    && !realm.config.roles.contains_key(&details.auth_role)
                {
                    return Err(Error::new("authentication role no longer exists"));
                }
                realm.broker.add_shared_session(details.clone())?;

                if let Err(err) = realm.dealer.add_shared_session(details.clone()) {
                    let _ = realm.broker.remove_session(id);
                    return Err(err.into());
                }

                #[cfg(feature = "cluster")]
                if let Some(cluster) = &realm.cluster
                    && let Err(error) = cluster.join(&details)
                {
                    let _ = realm.dealer.remove_session(id);
                    let _ = realm.broker.remove_session(id);
                    return Err(error);
                }
                #[cfg(feature = "rpc-streams")]
                if let Some(streams) = transport.streams.or_else(|| peer.streams()) {
                    realm.rpc_streams.bind(id, streams);
                }
                let count = realm.codecs.entry(serializer.codec()).or_default();
                *count += 1;
                if *count == 1 {
                    realm.changed();
                }
                realm.clients.insert(
                    id,
                    Client {
                        attachment: attachment.clone(),
                        details,
                        codec: serializer.codec(),
                        queue: outgoing.state.clone(),
                        outgoing: Arc::new(Mutex::new(outgoing)),
                        timeouts: Mutex::default(),
                    },
                );

                if realm.config.meta_api {
                    realm.meta_event(id, true);
                }
                true
            } else {
                false
            }
        };
        if !attached {
            if network_peer {
                return Box::pin(reject_unknown_realm(peer.as_ref(), serializer.as_ref())).await;
            }
            return Err(Error::new("no such realm"));
        }

        let attachment_guard = Attachment {
            attachment,
            realm: realm.clone(),
            id,
            peer: peer.clone(),
        };

        if let Some(authenticated) = transport.authenticated {
            authenticated.send_if_modified(|current| {
                if current.is_none() {
                    *current = Some((*session).clone());
                    true
                } else {
                    false
                }
            });
        }

        // An in-process peer cannot answer pings, and cannot vanish without closing.
        let _keepalive = self
            .keepalive
            .filter(|_| !in_process && peer.can_ping())
            .map(|(interval, timeout)| {
                let peer = peer.clone();
                let queue_state = queue_state.clone();
                let session = session.clone();
                AbortTask(tokio::spawn(async move {
                    let mut reads = queue_state.reads.load(Ordering::Relaxed);
                    loop {
                        tokio::time::sleep(interval).await;
                        // A client that sent anything since the last check is alive.
                        let latest = queue_state.reads.load(Ordering::Relaxed);
                        if latest != reads {
                            reads = latest;
                            continue;
                        }
                        // A ping proves nothing if it overlaps a pause, when its PONG is not read,
                        // or waits behind messages being written, when the write deadline decides
                        // whether the client is alive.
                        let pauses = queue_state.pauses.load(Ordering::Relaxed);
                        let batches = queue_state.batches.load(Ordering::Relaxed);
                        let busy = || queue_state.messages.load(Ordering::Relaxed) > 0;
                        if queue_state.paused() || busy() {
                            continue;
                        }
                        if let Err(error) = peer.ping(Some(timeout)).await {
                            if queue_state.pauses.load(Ordering::Relaxed) != pauses
                                || queue_state.batches.load(Ordering::Relaxed) != batches
                                || busy()
                            {
                                continue;
                            }
                            tracing::info!(
                                session = id,
                                realm = %session.realm,
                                authid = %session.authid,
                                authrole = %session.auth_role,
                                "closed a connection that stopped answering pings: {error}"
                            );
                            let _ = peer.close().await;
                            return Err(error);
                        }
                    }
                }))
            });

        let output_peer = peer.clone();
        let output_serializer = serializer.clone();
        let writer_state = queue_state.clone();
        // An in-process peer is part of the application and may block without a deadline.
        let write_deadline = (!in_process).then_some(limits.write_deadline);
        let mut writer = AbortTask(tokio::spawn(async move {
            // Messages queued while the last batch was written go out together.
            let mut queued = Vec::with_capacity(WRITE_BATCH);

            while incoming.recv_many(&mut queued, WRITE_BATCH).await > 0 {
                writer_state.batches.fetch_add(1, Ordering::Relaxed);
                // Messages count against the limits until they have been written.
                let (mut size, mut reply_size, mut reply_count) = (0, 0, 0);
                for outgoing in &queued {
                    let item = outgoing.size();
                    size += item;
                    if outgoing.is_reply() {
                        reply_size += item;
                        reply_count += 1;
                    }
                }
                let count = queued.len();
                let mut batch = Vec::with_capacity(queued.len());
                let mut bytes = 0;

                for outgoing in queued.drain(..) {
                    let data = match outgoing {
                        Outgoing::Goodbye(goodbye) => {
                            let goodbye = output_serializer.serialize(goodbye.as_ref())?;
                            write_within(output_peer.as_ref(), vec![goodbye], write_deadline, &writer_state).await?;
                            return Ok(());
                        }
                        _ if writer_state.closing.load(Ordering::Acquire) => continue,
                        Outgoing::Frame(data) => Ok(data),
                        Outgoing::History(result) => {
                            let data = output_serializer.serialize(result.as_ref())?;
                            Ok(if data.len() > output_peer.send_limit() {
                                output_serializer
                                    .serialize(&call_error(result.request_id, "io.xconn.error.history_too_large"))?
                            } else {
                                data
                            })
                        }
                        Outgoing::Probe(watch) => match watch.take() {
                            Some(result) => output_serializer.serialize(&result),
                            None => continue,
                        },
                        Outgoing::Message(message) => output_serializer.serialize(message.as_ref()),
                        Outgoing::Event(event) => event.encode(output_serializer.as_ref()),
                    };
                    let data = match data {
                        Ok(data) => data,
                        Err(e) => {
                            // Messages queued before this one still reach the client.
                            write_within(output_peer.as_ref(), batch, write_deadline, &writer_state).await?;
                            return Err::<(), Error>(e.into());
                        }
                    };
                    bytes += data.len();
                    batch.push(data);

                    // A transport holds its writer for a whole batch, so keep pings from waiting
                    // behind many large messages.
                    if bytes >= WRITE_BATCH_BYTES {
                        let batch = std::mem::take(&mut batch);
                        write_within(output_peer.as_ref(), batch, write_deadline, &writer_state).await?;
                        bytes = 0;
                    }
                }

                if !batch.is_empty() {
                    write_within(output_peer.as_ref(), batch, write_deadline, &writer_state).await?;
                }
                writer_state.bytes.fetch_sub(size, Ordering::Relaxed);
                writer_state.reply_bytes.fetch_sub(reply_size, Ordering::Release);
                writer_state.messages.fetch_sub(count, Ordering::Relaxed);
                writer_state.reply_messages.fetch_sub(reply_count, Ordering::Release);
                writer_state.drained.notify_one();
            }

            Ok::<(), Error>(())
        }));
        let (version, mut snapshot) = {
            let realm = realm.read().unwrap();
            (realm.version.clone(), realm.snapshot(serializer.codec()))
        };
        // Tells the client why its session ends, after the replies already queued for it.
        let violation = |err: Error| {
            let realm = realm.read().unwrap();
            if realm.check_attachment(id, &attachment_guard.attachment).is_ok() {
                let _ = realm.deliver_own(id, Arc::new(protocol_violation(&err)));
            }
            err
        };
        let mut handled: u32 = 0;
        let result = loop {
            // A client whose replies are piling up is not read from until they drain.
            let paused = queue_state.paused();
            if paused {
                queue_state.pauses.fetch_add(1, Ordering::Relaxed);
            }
            let data = tokio::select! {
                data = peer.read(), if !paused => data,
                _ = queue_state.drained.notified(), if paused => continue,
                _ = &mut writer.0 => {
                    break Err(Error::new("writer stopped"));
                }
                _ = queue_state.closed.notified() => {
                    break Err(Error::new("session closed by the router"));
                }
            };
            queue_state.reads.fetch_add(1, Ordering::Relaxed);
            let msg = match data.map(|data| serializer.deserialize(data)) {
                Ok(Ok(msg)) => msg,
                Ok(Err(err)) => break Err(violation(err.into())),
                Err(err) => break Err(err),
            };
            if version.load(Ordering::Acquire) != snapshot.version {
                snapshot = realm.read().unwrap().snapshot(serializer.codec());
            }
            let code = match msg.message_type() {
                Value::Int(code) => code,
                _ => 0,
            };
            let payload_codec = snapshot.payload_codec;
            // Check a received payload before anything routes it, and outside the realm lock, so a
            // malformed one disconnects its sender. The result is kept for delivery.
            if let Some(Err(err)) = msg.payload().map(|payload| payload.prepare(payload_codec)) {
                break Err(violation(err.into()));
            }
            let dynamic_authorized = snapshot.authorizer.as_ref().is_some_and(|authorize| {
                AuthorizationRequest::from_message(msg.as_ref()).is_some_and(|(request, _)| {
                    request.guard_pattern().is_none()
                        && !request.allowed_by(&snapshot.roles, &session.auth_role)
                        && authorize(&session, &request)
                })
            });
            #[cfg(feature = "cluster")]
            if code == 64 && self.cluster.is_some() {
                match cluster_rpc::register(&realm, id, &attachment_guard.attachment, msg, dynamic_authorized).await {
                    Ok(()) => continue,
                    Err(err) => break Err(violation(err)),
                }
            }
            let result = dispatch_message(&realm, id, &attachment_guard.attachment, code, msg, dynamic_authorized);
            match result {
                Ok(true) => {}
                Ok(false) => break Ok(()),
                Err(err) => break Err(violation(err)),
            }

            handled += 1;
            if handled == READ_TURN {
                handled = 0;
                tokio::task::yield_now().await;
            }
        };
        attachment_guard.detach();
        let slow = match queue_state.slow.load(Ordering::Relaxed) {
            QUEUE_FULL => Some("its queue is full"),
            WRITE_DEADLINE => Some("a write to it exceeded the write deadline"),
            _ => None,
        };
        if let Some(reason) = slow {
            let count = self.slow_consumers.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(
                session = id,
                realm = %session.realm,
                authid = %session.authid,
                authrole = %session.auth_role,
                count,
                "disconnected a slow consumer: {reason}"
            );
        }
        // Drain queued messages (notably GOODBYE) without waiting forever for blocked peers.
        if !writer.0.is_finished()
            && tokio::time::timeout(Duration::from_secs(1), &mut writer.0)
                .await
                .is_err()
        {
            writer.0.abort();
        }

        result
    }

    pub fn close(&self) {
        let mut realms = self.realms.lock().unwrap();

        for realm in realms.values() {
            realm.write().unwrap().close_clients("wamp.close.system_shutdown");
        }

        realms.clear();
    }
}

fn protocol_violation(err: &Error) -> wampproto::messages::abort::Abort {
    wampproto::messages::abort::Abort {
        details: HashMap::from([("message".into(), Value::Str(err.to_string()))]),
        reason: "wamp.error.protocol_violation".into(),
        args: None,
        kwargs: None,
    }
}

async fn reject_unknown_realm<T>(peer: &dyn Peer, serializer: &dyn Serializer) -> Result<T, Error> {
    let abort = wampproto::messages::abort::Abort {
        details: HashMap::new(),
        reason: "wamp.error.no_such_realm".into(),
        args: None,
        kwargs: None,
    };
    peer.write(serializer.serialize(&abort)?).await?;
    Err(Error::new("no such realm"))
}

impl Realm {
    fn meta_details(details: &SessionDetails) -> Value {
        Value::Dict(HashMap::from([
            ("session".into(), Value::Int(details.id)),
            ("authid".into(), Value::Str(details.authid.clone())),
            ("authrole".into(), Value::Str(details.auth_role.clone())),
            ("authmethod".into(), Value::Str(details.auth_method.clone())),
            ("authextra".into(), Value::Dict(details.auth_extra.clone())),
            ("authprovider".into(), Value::Str(String::new())),
        ]))
    }

    /// Exclude `Router::connect_own` sessions from meta API listings, termination and notifications.
    fn is_client(details: &SessionDetails) -> bool {
        details.auth_method != ROUTER_AUTH_METHOD
    }

    fn meta_event(&mut self, id: i64, joined: bool) {
        let Some(client) = self.clients.get(&id).filter(|c| Self::is_client(&c.details)) else {
            return;
        };
        let args = if joined {
            vec![Self::meta_details(&client.details)]
        } else {
            vec![
                Value::Int(id),
                Value::Str(client.details.authid.clone()),
                Value::Str(client.details.auth_role.clone()),
            ]
        };
        let message = Publish {
            request_id: 1,
            options: HashMap::from([("exclude_me".into(), Value::Bool(true))]),
            topic: if joined {
                "wamp.session.on_join"
            } else {
                "wamp.session.on_leave"
            }
            .into(),
            payload: Payload::new(Some(args), None),
        };

        if let Ok(publication) = self.broker.receive_publish(id, message) {
            for delivery in publication.events {
                self.deliver_event(delivery, true);
            }
        }
    }

    fn meta_call(&mut self, caller: i64, call: &Call) -> Result<bool, Error> {
        if !SESSION_PROCEDURES.contains(&call.procedure.as_str()) {
            return Ok(false);
        }

        let payload = call
            .payload
            .args()
            .and_then(|args| Ok((args.unwrap_or_default(), call.payload.kwargs()?)));
        let result = (|| -> Result<Vec<Value>, &str> {
            let (args, kwargs) = payload.map_err(|_| "wamp.error.invalid_argument")?;
            match call.procedure.as_str() {
                "wamp.session.count" | "wamp.session.list" => {
                    let roles = match args {
                        [] => None,
                        [Value::List(roles)] if roles.iter().all(|r| matches!(r, Value::Str(_))) => Some(roles),
                        _ => return Err("wamp.error.invalid_argument"),
                    };
                    let mut ids: Vec<_> = self
                        .clients
                        .values()
                        .filter(|c| Self::is_client(&c.details))
                        .filter(|c| {
                            roles.is_none_or(|roles| {
                                roles.is_empty()
                                    || roles
                                        .iter()
                                        .any(|role| matches!(role, Value::Str(name) if name == &c.details.auth_role))
                            })
                        })
                        .map(|c| c.details.id)
                        .collect();
                    ids.sort();

                    if call.procedure.ends_with("count") {
                        Ok(vec![Value::Int(ids.len() as i64)])
                    } else {
                        Ok(vec![Value::List(ids.into_iter().map(Value::Int).collect())])
                    }
                }
                "wamp.session.get" => {
                    let id = match args {
                        [Value::Int(id)] => *id,
                        [Value::UInt(id)] => i64::try_from(*id).map_err(|_| "wamp.error.invalid_argument")?,
                        _ => return Err("wamp.error.invalid_argument"),
                    };
                    self.clients
                        .get(&id)
                        .filter(|c| Self::is_client(&c.details))
                        .map(|c| vec![Self::meta_details(&c.details)])
                        .ok_or("wamp.error.no_such_session")
                }
                _ => {
                    let targets: Vec<i64> = match call.procedure.as_str() {
                        "wamp.session.kill" => {
                            let id = match args {
                                [Value::Int(id)] => *id,
                                [Value::UInt(id)] => i64::try_from(*id).map_err(|_| "wamp.error.invalid_argument")?,
                                _ => return Err("wamp.error.invalid_argument"),
                            };

                            if id == caller || !self.clients.get(&id).is_some_and(|c| Self::is_client(&c.details)) {
                                return Err("wamp.error.no_such_session");
                            }

                            vec![id]
                        }
                        "wamp.session.kill_by_authid" | "wamp.session.kill_by_authrole" => {
                            let value = match args {
                                [Value::Str(value)] => value,
                                _ => return Err("wamp.error.invalid_argument"),
                            };
                            self.clients
                                .values()
                                .filter(|c| {
                                    c.details.id != caller
                                        && Self::is_client(&c.details)
                                        && if call.procedure.ends_with("authid") {
                                            &c.details.authid == value
                                        } else {
                                            &c.details.auth_role == value
                                        }
                                })
                                .map(|c| c.details.id)
                                .collect()
                        }
                        _ => {
                            if !args.is_empty() {
                                return Err("wamp.error.invalid_argument");
                            }

                            self.clients
                                .values()
                                .filter(|c| c.details.id != caller && Self::is_client(&c.details))
                                .map(|c| c.details.id)
                                .collect()
                        }
                    };
                    let reason = match kwargs.and_then(|k| k.get("reason")) {
                        None => "wamp.close.killed".into(),
                        Some(Value::Str(s)) => s.clone(),
                        _ => return Err("wamp.error.invalid_argument"),
                    };
                    let mut details = HashMap::new();

                    if let Some(value) = kwargs.and_then(|k| k.get("message")) {
                        if !matches!(value, Value::Str(_)) {
                            return Err("wamp.error.invalid_argument");
                        }

                        details.insert("message".into(), value.clone());
                    }

                    let goodbye: Arc<dyn Message> = Arc::new(Goodbye { details, reason });
                    for id in &targets {
                        self.close_client(*id, goodbye.clone());
                    }

                    if call.procedure == "wamp.session.kill" {
                        Ok(vec![])
                    } else {
                        Ok(vec![Value::List(targets.into_iter().map(Value::Int).collect())])
                    }
                }
            }
        })();

        match result {
            Ok(args) => self.deliver(
                caller,
                Result_ {
                    request_id: call.request_id,
                    details: HashMap::new(),
                    payload: Payload::new(Some(args), None),
                },
            )?,
            Err(uri) => self.deliver(
                caller,
                ProtocolError {
                    message_type: Value::Int(48),
                    request_id: call.request_id,
                    options: HashMap::new(),
                    uri: uri.into(),
                    payload: Payload::default(),
                },
            )?,
        }

        Ok(true)
    }
}

impl Router {
    pub fn realm_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.realms.lock().unwrap().keys().cloned().collect();
        names.sort();
        names
    }

    pub fn has_role(&self, name: &str, role: &str) -> Result<bool, Error> {
        let realm = self.realm(name)?;
        Ok(realm.read().unwrap().config.roles.contains_key(role))
    }

    pub fn enable_meta_api(&self, name: &str) -> Result<(), Error> {
        let realm = self.realm(name)?;
        let realm = &mut *realm.write().unwrap();
        realm.config.meta_api = true;
        for procedure in SESSION_PROCEDURES {
            let updates = realm.probes.answered_by_router(procedure, &realm.broker);
            realm.notify_watches(updates);
        }
        Ok(())
    }

    pub fn set_authorizer(&self, name: &str, authorizer: Authorizer) -> Result<(), Error> {
        let realm = self.realm(name)?;
        let mut realm = realm.write().unwrap();
        realm.config.authorizer = Some(authorizer);
        realm.changed();
        Ok(())
    }

    pub fn add_role(&self, realm: &str, name: String, permissions: Vec<Permission>) -> Result<(), Error> {
        let realm = self.realm(realm)?;
        let mut realm = realm.write().unwrap();

        if realm.config.roles.contains_key(&name) {
            return Err(Error::new("role already exists"));
        }

        realm.config.roles.insert(name, permissions);
        realm.update_guard_policies();
        realm.changed();
        Ok(())
    }

    pub fn remove_role(&self, realm: &str, name: &str) -> Result<(), Error> {
        let realm = self.realm(realm)?;
        let mut realm = realm.write().unwrap();
        realm
            .config
            .roles
            .remove(name)
            .ok_or_else(|| Error::new("no such role"))?;
        realm.update_guard_policies();
        // A guard loses its authority with its role.
        let revoked: Vec<_> = realm
            .guards
            .active()
            .iter()
            .filter(|guard| {
                realm
                    .clients
                    .get(&guard.session)
                    .is_some_and(|c| c.details.auth_role == name)
            })
            .map(|guard| (guard.session, guard.registration))
            .collect();
        for (session, registration_id) in revoked {
            let unregister = Unregister {
                request_id: 0,
                registration_id,
            };
            realm.registration(session, Box::new(unregister))?;
        }
        realm.changed();
        Ok(())
    }

    pub fn remove_realm(&self, name: &str) -> Result<(), Error> {
        self.remove_realm_inner(name, false)
    }

    pub(crate) fn remove_managed_realm(&self, name: &str) -> Result<(), Error> {
        self.remove_realm_inner(name, true)
    }

    fn remove_realm_inner(&self, name: &str, managed_only: bool) -> Result<(), Error> {
        let mut realms = self.realms.lock().unwrap();
        let handle = realms.get(name).cloned().ok_or_else(|| Error::new("no such realm"))?;
        let mut realm = handle.write().unwrap();
        let managed = realm.managed_name.as_deref() == Some(name);
        if managed_only && !managed {
            return Err(Error::new("no such managed realm"));
        }
        if managed {
            realms.retain(|_, realm| !Arc::ptr_eq(realm, &handle));
        } else {
            realms.remove(name);
        }
        drop(realms);
        realm.close_clients("wamp.close.close_realm");
        Ok(())
    }
}

struct Attachment {
    attachment: Arc<()>,
    realm: Arc<RwLock<Realm>>,
    id: i64,
    peer: Arc<dyn Peer>,
}

impl Attachment {
    fn detach(&self) {
        let mut realm = self.realm.write().unwrap();

        if realm
            .clients
            .get(&self.id)
            .is_some_and(|client| Arc::ptr_eq(&client.attachment, &self.attachment))
        {
            realm.detach(self.id);
        }
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        self.detach();
        let peer = self.peer.clone();

        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = peer.close().await;
            });
        }
    }
}

/// Return the request ID and timeout in milliseconds if the timeout is positive.
fn call_timeout(call: &Call) -> Option<(i64, Duration)> {
    let millis = match call.options.get("timeout")? {
        Value::Int(millis) => u64::try_from(*millis).ok()?,
        Value::UInt(millis) => *millis,
        _ => return None,
    };
    (millis > 0).then(|| (call.request_id, Duration::from_millis(millis)))
}

/// Write `batch` to `peer`. On timeout, mark the client as a slow consumer and fail the write.
async fn write_within(
    peer: &dyn Peer,
    batch: Vec<Vec<u8>>,
    deadline: Option<Duration>,
    state: &QueueState,
) -> Result<(), Error> {
    let mut write = std::pin::pin!(peer.write_batch(batch));
    let Some(deadline) = deadline else {
        return write.await;
    };
    // Most writes finish at once; only start a timer for one that has to wait.
    if let std::task::Poll::Ready(result) =
        std::future::poll_fn(|cx| std::task::Poll::Ready(write.as_mut().poll(cx))).await
    {
        return result;
    }
    tokio::time::timeout(deadline, write).await.map_err(|_| {
        state.slow.store(WRITE_DEADLINE, Ordering::Relaxed);
        Error::new("write deadline exceeded")
    })?
}

struct AbortTask(tokio::task::JoinHandle<Result<(), Error>>);

impl Drop for AbortTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Router {
    /// Trusted in-process attachment. This bypasses network authentication;
    /// the embedding application explicitly supplies the local identity/role.
    pub async fn connect_internal(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        serializer: Box<dyn Serializer>,
    ) -> Result<Session, Error> {
        let (peer, details) = self
            .connect_internal_peer(realm_name, authid, role, serializer.clone(), 256)
            .await?;
        Ok(Session::new(details, peer, serializer.clone()))
    }

    /// Open a trusted local peer without starting the client's receive loop.
    pub async fn connect_internal_peer(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        serializer: Box<dyn Serializer>,
        capacity: usize,
    ) -> Result<(Box<dyn Peer>, crate::SessionDetails), Error> {
        self.connect_peer_as(realm_name, authid, role, "internal", serializer, capacity)
            .await
    }

    /// Open an internal session that the session meta API cannot see.
    pub async fn connect_own(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        serializer: Box<dyn Serializer>,
    ) -> Result<Session, Error> {
        let (peer, details) = self
            .connect_peer_as(realm_name, authid, role, ROUTER_AUTH_METHOD, serializer.clone(), 256)
            .await?;
        Ok(Session::new(details, peer, serializer.clone()))
    }

    async fn connect_peer_as(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        auth_method: &str,
        serializer: Box<dyn Serializer>,
        capacity: usize,
    ) -> Result<(Box<dyn Peer>, crate::SessionDetails), Error> {
        let details = SessionDetails::new(
            wampproto::idgen::generate_session_id()?,
            realm_name.into(),
            authid.into(),
            role.into(),
            false,
        )
        .with_authentication(
            auth_method.into(),
            HashMap::new(),
            HashMap::new(),
            wampproto::authenticators::wampcra::utcnow(),
        );
        self.connect_internal_peer_with_details(details, serializer, capacity)
            .await
    }

    /// Attach an already authenticated transport while preserving its session identity.
    pub async fn connect_internal_peer_with_details(
        &self,
        details: SessionDetails,
        serializer: Box<dyn Serializer>,
        capacity: usize,
    ) -> Result<(Box<dyn Peer>, crate::SessionDetails), Error> {
        if !(wampproto::idgen::ID_MIN..=wampproto::idgen::ID_MAX).contains(&details.id) {
            return Err(Error::new("invalid session ID"));
        }

        let realm = self.realm(&details.realm)?;
        let (client, server) = MemoryPeer::routed_pair(capacity);
        let router = self.clone();
        let (ready, mut waiting) = tokio::sync::watch::channel(None);
        tokio::spawn(async move {
            let peer: Arc<dyn Peer> = Arc::from(server);
            let _ = router
                .run_established(
                    realm,
                    peer,
                    serializer,
                    Arc::new(details),
                    SessionTransport {
                        authenticated: Some(ready),
                        #[cfg(feature = "rpc-streams")]
                        streams: None,
                    },
                    None,
                )
                .await;
        });
        let authenticated = waiting
            .wait_for(|value| value.is_some())
            .await
            .map_err(|_| Error::new("internal attachment failed"))?;
        let details = crate::SessionDetails::from_protocol(authenticated.as_ref().unwrap());
        Ok((client, details))
    }

    pub fn kill_session(&self, realm_name: &str, id: i64, reason: &str) -> Result<(), Error> {
        let realm = self.realm(realm_name)?;
        let mut realm = realm.write().unwrap();

        if !realm.clients.contains_key(&id) {
            return Err(Error::new("no such session"));
        }

        realm.close_client(
            id,
            Arc::new(Goodbye {
                details: HashMap::new(),
                reason: reason.into(),
            }),
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Codec;

    #[tokio::test]
    async fn ended_guard_calls_leave_no_invocation() {
        let guard = Permission::prefix("orders.").allow([Action::Guard]);
        let config = RealmConfig {
            roles: HashMap::from([("trusted".into(), vec![Permission::all(), guard])]),
            ..Default::default()
        };
        let router = Router::new();
        router.add_realm("realm", config).unwrap();
        let connect = || router.connect_internal("realm", "a", "trusted", Box::new(Codec::Cbor));
        let (backend, leaving, waiting) = (
            connect().await.unwrap(),
            connect().await.unwrap(),
            connect().await.unwrap(),
        );
        let (sender, mut asked) = mpsc::unbounded_channel();
        backend
            .guard_subscription("orders.", move |_| {
                sender.send(()).unwrap();
                std::future::pending()
            })
            .prefix()
            .await
            .unwrap();
        let realm = router.realm("realm").unwrap();
        let pending = || realm.read().unwrap().dealer.pending_invocations();

        let subscribe = Subscribe {
            request_id: 1,
            options: HashMap::new(),
            topic: "orders.1".into(),
        };
        leaving.send(&subscribe).await.unwrap();
        asked.recv().await.unwrap();
        assert_eq!(pending(), 1);
        router.kill_session("realm", leaving.details().id(), "test").unwrap();
        assert_eq!(pending(), 0, "the subscriber left");

        let response = waiting.subscribe("orders.1", |_| async {}).await.unwrap();
        assert!(response.error.is_some());
        assert_eq!(pending(), 0, "the guard timed out");
    }
}
