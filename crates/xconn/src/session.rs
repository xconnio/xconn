//! Client session runtime. Callbacks, task cancellation and waiters stay in xconn.
use super::{
    peer::Peer,
    types::{EventFn, RegisterFn, RegisterRequest, SubscribeRequest},
};
use crate::{
    Error, Event, Invocation, OutgoingRequest, PublishResponse, RegisterResponse, RpcResult, SessionDetails,
    SubscribeResponse, WampError,
};
use futures_util::FutureExt;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};
use wampproto::messages::payload::Payload;
use wampproto::{
    idgen::SessionScopeIDGenerator,
    messages::{
        call::Call, cancel::Cancel, error::Error as ProtocolError, event::Event as ProtocolEvent, goodbye::Goodbye,
        interrupt::Interrupt, invocation::Invocation as ProtocolInvocation, message::Message, publish::Publish,
        register::Register, result::Result_, subscribe::Subscribe, types::Value, unregister::Unregister,
        unsubscribe::Unsubscribe, yield_::Yield as ProtocolYield,
    },
    serializers::serializer::Serializer,
};

type ContextFn = Arc<dyn Fn(InvocationContext) -> Pin<Box<dyn Future<Output = RpcResult> + Send>> + Send + Sync>;

#[derive(Clone)]
enum Handler {
    Basic(RegisterFn),
    Context(ContextFn),
}

type EventContextFn = Arc<dyn Fn(EventContext) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Clone)]
enum SubscriptionHandler {
    Basic(EventFn),
    Context(EventContextFn),
}

/// Incoming event that remembers whether its args and kwargs were sent, for foreign APIs.
pub struct EventContext {
    pub event: Event,
    has_args: bool,
    has_kwargs: bool,
}

impl EventContext {
    /// The event's args, or `None` if the publisher sent none.
    pub fn args(&self) -> Option<&[Value]> {
        self.has_args.then_some(self.event.args.as_slice())
    }

    /// The event's kwargs, or `None` if the publisher sent none.
    pub fn kwargs(&self) -> Option<&HashMap<String, Value>> {
        self.has_kwargs.then_some(&self.event.kwargs)
    }

    /// Moves the event's args out, or returns `None` if the publisher sent none.
    pub fn take_args(&mut self) -> Option<Vec<Value>> {
        std::mem::take(&mut self.has_args).then(|| std::mem::take(&mut self.event.args))
    }

    /// Moves the event's kwargs out, or returns `None` if the publisher sent none.
    pub fn take_kwargs(&mut self) -> Option<HashMap<String, Value>> {
        std::mem::take(&mut self.has_kwargs).then(|| std::mem::take(&mut self.event.kwargs))
    }
}

enum PendingAction {
    None,
    Register(Handler),
    Subscribe(i64, SubscriptionHandler),
    Unregister(i64),
    Unsubscribe(i64),
    /// Keeps the latest progressive result instead of queueing each one.
    Watch(watch::Sender<Option<bool>>),
}

/// Where a request's replies go. Only a call that asked for progressive results needs a queue.
enum ReplySender {
    Single(oneshot::Sender<Box<dyn Message>>),
    Queue {
        sender: mpsc::Sender<Box<dyn Message>>,
        overflow: Arc<AtomicBool>,
    },
}

impl ReplySender {
    /// Sends the last reply.
    fn finish(self, msg: Box<dyn Message>) {
        match self {
            Self::Single(sender) => {
                let _ = sender.send(msg);
            }
            Self::Queue { sender, overflow } => {
                if sender.try_send(msg).is_err() {
                    overflow.store(true, Ordering::Release);
                }
            }
        }
    }
}

enum ReplyReceiver {
    Single(oneshot::Receiver<Box<dyn Message>>),
    Queue {
        receiver: mpsc::Receiver<Box<dyn Message>>,
        overflow: Arc<AtomicBool>,
    },
}

impl ReplyReceiver {
    /// Returns `None` once the session has dropped the request, as it does when it disconnects.
    async fn recv(&mut self) -> Option<Box<dyn Message>> {
        match self {
            Self::Single(receiver) => receiver.await.ok(),
            Self::Queue { receiver, .. } => receiver.recv().await,
        }
    }

    fn overflowed(&self) -> bool {
        matches!(self, Self::Queue { overflow, .. } if overflow.load(Ordering::Acquire))
    }
}

struct Pending {
    sender: ReplySender,
    action: PendingAction,
}

#[derive(Default)]
struct State {
    #[cfg(feature = "rpc-streams")]
    stream_opener: Option<super::peer::StreamOpener>,
    pending: HashMap<(i64, i64), Pending>,
    registrations: HashMap<i64, Handler>,
    subscriptions: HashMap<i64, Vec<(i64, SubscriptionHandler)>>,
    invocations: HashMap<i64, Arc<Cancellation>>,
    closing: bool,
    /// The receive task has ended, so no more replies will arrive.
    ended: bool,
}

// Dropping the last session aborts the receive task before it can report a disconnect.
struct ReceiveGuard<'a>(&'a Mutex<State>);

impl Drop for ReceiveGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap_or_else(|err| err.into_inner());
        state.ended = true;
        // Release captured application resources outside the session lock.
        let pending = std::mem::take(&mut state.pending);
        let registrations = std::mem::take(&mut state.registrations);
        let subscriptions = std::mem::take(&mut state.subscriptions);
        let invocations = std::mem::take(&mut state.invocations);
        drop(state);

        for cancel in invocations.into_values() {
            cancel.cancel(false);
        }
        drop((pending, registrations, subscriptions));
    }
}

struct Task(tokio::task::JoinHandle<()>, Arc<dyn Peer>, tokio::runtime::Handle);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
        let peer = self.1.clone();
        self.2.spawn(async move {
            let _ = peer.close().await;
        });
    }
}

#[derive(Clone)]
pub struct Session {
    details: Arc<SessionDetails>,
    serializer: Arc<Box<dyn Serializer>>,
    idgen: Arc<SessionScopeIDGenerator>,
    call_order: Arc<tokio::sync::Mutex<i64>>,
    subscription_operations: Arc<tokio::sync::Mutex<()>>,
    peer: Arc<dyn Peer>,
    state: Arc<Mutex<State>>,
    disconnected: watch::Receiver<bool>,
    _task: Arc<Task>,
    executor: tokio::runtime::Handle,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").field("details", &self.details).finish()
    }
}

/// Whether an invocation was interrupted. Lighter than a watch channel, which every invocation
/// would allocate and notify.
#[derive(Default)]
pub(crate) struct Cancellation {
    /// RUNNING, CANCELLED (no reply), KILLED (needs a reply) or FINISHED.
    state: std::sync::atomic::AtomicU8,
    notify: tokio::sync::Notify,
}

const RUNNING: u8 = 0;
const CANCELLED: u8 = 1;
const KILLED: u8 = 2;
const FINISHED: u8 = 3;

impl Cancellation {
    fn cancel(&self, kill: bool) {
        self.end(if kill { KILLED } else { CANCELLED });
    }

    /// Wakes waiters without marking the invocation cancelled.
    fn finish(&self) {
        self.end(FINISHED);
    }

    fn end(&self, state: u8) {
        let _ = self.state.compare_exchange(
            RUNNING,
            state,
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
        );
        self.notify.notify_waiters();
    }

    /// `Some(true)` if killed, `Some(false)` if cancelled otherwise, `None` if not cancelled.
    pub(crate) fn get(&self) -> Option<bool> {
        match self.state.load(std::sync::atomic::Ordering::Acquire) {
            CANCELLED => Some(false),
            KILLED => Some(true),
            _ => None,
        }
    }

    /// Returns once the invocation is cancelled or finished.
    pub(crate) async fn wait(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        // Registered before the check, so an end in between still wakes this waiter.
        notified.as_mut().enable();
        if self.state.load(std::sync::atomic::Ordering::Acquire) == RUNNING {
            notified.await;
        }
    }
}

#[derive(Clone)]
pub struct InvocationContext {
    pub invocation: Invocation,
    pub request_id: i64,
    pub(crate) cancelled: Arc<Cancellation>,
    peer: Arc<dyn Peer>,
    serializer: Arc<Box<dyn Serializer>>,
    receive_progress: bool,
    #[cfg(feature = "rpc-streams")]
    stream_opener: Option<super::peer::StreamOpener>,
    has_args: bool,
    has_kwargs: bool,
}

impl InvocationContext {
    /// Open the transport stream at the same positional index as an ordinary argument.
    #[cfg(feature = "rpc-streams")]
    pub async fn arg_stream(&self, index: usize) -> Result<super::rawsocket::BoxStream, Error> {
        let value = self
            .invocation
            .args
            .get(index)
            .ok_or_else(|| Error::new("argument index out of range"))?;
        self.open_stream_argument(value).await
    }

    #[cfg(feature = "rpc-streams")]
    pub(crate) async fn open_stream_argument(&self, value: &Value) -> Result<super::rawsocket::BoxStream, Error> {
        let open = self
            .stream_opener
            .as_ref()
            .ok_or_else(|| Error::new("transport does not support RPC streams"))?;
        super::rpc_streams::accept(open, value).await
    }

    #[cfg(all(feature = "services", feature = "rpc-streams"))]
    pub(crate) async fn offer_stream(&self) -> Result<(Value, super::rawsocket::BoxStream), Error> {
        let open = self
            .stream_opener
            .as_ref()
            .ok_or_else(|| Error::new("transport does not support RPC streams"))?;
        super::rpc_streams::offer(open).await
    }

    /// The invocation's args, or `None` if the caller sent none.
    pub fn payload_args(&self) -> Option<&[Value]> {
        self.has_args.then_some(self.invocation.args.as_slice())
    }

    /// The invocation's kwargs, or `None` if the caller sent none.
    pub fn payload_kwargs(&self) -> Option<&HashMap<String, Value>> {
        self.has_kwargs.then_some(&self.invocation.kwargs)
    }

    /// Moves the invocation's args out, or returns `None` if the caller sent none.
    pub fn take_payload_args(&mut self) -> Option<Vec<Value>> {
        std::mem::take(&mut self.has_args).then(|| std::mem::take(&mut self.invocation.args))
    }

    /// Moves the invocation's kwargs out, or returns `None` if the caller sent none.
    pub fn take_payload_kwargs(&mut self) -> Option<HashMap<String, Value>> {
        std::mem::take(&mut self.has_kwargs).then(|| std::mem::take(&mut self.invocation.kwargs))
    }

    /// Returns once the invocation is interrupted or its reply has been sent.
    pub async fn cancelled(&self) {
        self.cancelled.wait().await
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.get().is_some()
    }

    /// Whether the caller asked for progressive results.
    pub fn receive_progress(&self) -> bool {
        self.receive_progress
    }

    pub async fn send_progress(&self, args: Vec<Value>, kwargs: HashMap<String, Value>) -> Result<(), Error> {
        self.send_progress_payload(Some(args), Some(kwargs)).await
    }

    pub(crate) async fn send_progress_payload(
        &self,
        args: Option<Vec<Value>>,
        kwargs: Option<HashMap<String, Value>>,
    ) -> Result<(), Error> {
        if !self.receive_progress {
            return Err(Error::new("caller did not request progressive results"));
        }

        if self.is_cancelled() {
            return Err(Error::new("invocation cancelled"));
        }

        let payload = self.serializer.serialize(&ProtocolYield {
            request_id: self.request_id,
            options: HashMap::from([("progress".into(), Value::Bool(true))]),
            payload: Payload::new(args, kwargs),
        })?;
        self.peer.write(payload).await
    }
}

struct PendingGuard {
    state: Arc<Mutex<State>>,
    key: (i64, i64),
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.state.lock().unwrap().pending.remove(&self.key);
    }
}

/// An RPC with progressive results and optional progressive input. Dropping an
/// unfinished call requests killnowait cancellation and removes local correlation.
pub(super) struct CallStream {
    pub request_id: i64,
    receiver: ReplyReceiver,
    session: Session,
    _guard: PendingGuard,
    finished: bool,
    receive_progress: bool,
    /// The procedure and options to repeat on each progressive input, until the last.
    input: Option<(String, HashMap<String, Value>)>,
}

impl CallStream {
    pub(super) async fn next(&mut self) -> Result<Option<RpcResult>, Error> {
        if self.finished {
            return Ok(None);
        }

        let Some(msg) = self.receiver.recv().await else {
            return Err(if self.receiver.overflowed() {
                Error::new("call result queue overflow")
            } else {
                self.session.dropped("call closed")
            });
        };

        if let Some(error) = msg.as_any().downcast_ref::<ProtocolError>() {
            self.finished = true;
            return Ok(Some(RpcResult {
                error: Some(wamp_error(error)?),
                ..Default::default()
            }));
        }

        let result = msg
            .into_any()
            .downcast::<Result_>()
            .map_err(|_| Error::new("unexpected call reply"))?;
        let progressive = result.details.get("progress") == Some(&Value::Bool(true));
        if progressive && !self.receive_progress {
            let _ = self.session.close().await;
            return Err(Error::new("received an unsolicited progressive result"));
        }
        self.finished = !progressive;
        let (args, kwargs) = result.payload.into_parts()?;
        Ok(Some(RpcResult {
            args,
            kwargs,
            details: result.details,
            error: None,
        }))
    }

    pub(super) async fn send_input(
        &mut self,
        args: Vec<Value>,
        kwargs: HashMap<String, Value>,
        more: bool,
    ) -> Result<(), Error> {
        let input = if self.finished { None } else { self.input.take() };
        let Some((procedure, mut options)) = input else {
            return Err(Error::new("call input finished"));
        };

        options.insert("progress".into(), Value::Bool(more));
        if more {
            self.input = Some((procedure.clone(), options.clone()));
        }
        self.session
            .send(&Call {
                request_id: self.request_id,
                procedure,
                options,
                payload: Payload::new(Some(args), Some(kwargs)),
            })
            .await
    }
}

impl Drop for CallStream {
    fn drop(&mut self) {
        if !self.finished && self.session.connected() {
            let session = self.session.clone();
            let request_id = self.request_id;
            self.session.executor.spawn(async move {
                let _ = session
                    .send(&Cancel {
                        request_id,
                        options: HashMap::from([("mode".into(), Value::Str("killnowait".into()))]),
                    })
                    .await;
            });
        }
    }
}

fn wamp_error(error: &ProtocolError) -> Result<WampError, Error> {
    let (args, kwargs) = error.payload.to_parts()?;
    Ok(WampError {
        uri: error.uri.clone(),
        args,
        kwargs,
    })
}

// Begin callbacks in wire order. Pending work continues independently on Tokio,
// so nested client calls can still make progress through the receive loop.
/// The most messages a session handles before sending the replies it holds back.
const HELD_REPLIES: usize = 64;

fn spawn_callback(future: impl Future<Output = ()> + Send + 'static) {
    let mut future = Box::pin(std::panic::AssertUnwindSafe(future).catch_unwind());

    if future.as_mut().now_or_never().is_none() {
        tokio::spawn(future);
    }
}

impl Session {
    /// Build a call to await directly or send explicitly.
    pub fn call(&self, procedure: &str) -> super::requests::CallBuilder<'_> {
        super::requests::CallBuilder {
            session: self,
            request: OutgoingRequest::new(procedure),
        }
    }

    /// Build a read of the events the router keeps for `topic`, without subscribing to it.
    /// Requires history access to the topic, independently of live subscription access.
    pub fn history(&self, topic: &str) -> super::requests::HistoryBuilder<'_> {
        let mut request = OutgoingRequest::new("io.xconn.history");
        request.args = Some(vec![topic.into()]);
        super::requests::HistoryBuilder { session: self, request }
    }

    /// Build a check for callees of a procedure or subscribers of a topic.
    /// Requires probe access to the URI.
    pub fn probe(&self, uri: &str) -> super::requests::ProbeBuilder<'_> {
        super::requests::ProbeBuilder {
            session: self,
            uri: uri.to_owned(),
        }
    }

    /// Build a publication without sending it.
    pub fn publish(&self, topic: &str) -> super::requests::PublishBuilder<'_> {
        super::requests::PublishBuilder {
            session: self,
            request: OutgoingRequest::new(topic),
        }
    }

    pub fn register<F, Fut>(&self, procedure: &str, handler: F) -> super::requests::RegisterBuilder<'_>
    where
        F: Fn(crate::Invocation) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = crate::RpcResult> + Send + 'static,
    {
        super::requests::RegisterBuilder {
            session: self,
            request: RegisterRequest::new(procedure, handler),
        }
    }

    pub fn subscribe<F, Fut>(&self, topic: &str, handler: F) -> super::requests::SubscribeBuilder<'_>
    where
        F: Fn(crate::Event) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        super::requests::SubscribeBuilder {
            session: self,
            request: SubscribeRequest::new(topic, handler),
        }
    }

    /// Build a guard that decides who may subscribe to a topic, for a role with guard access to it.
    /// The handler returns whether to allow the request. The guard lasts until it is removed or
    /// the session disconnects, whether or not the returned handle is kept.
    pub fn guard_subscription<F, Fut>(&self, topic: &str, handler: F) -> super::requests::GuardBuilder<'_>
    where
        F: Fn(crate::SubscriptionGuardRequest) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = bool> + Send + 'static,
    {
        super::requests::GuardBuilder {
            session: self,
            request: guard_request(topic, handler),
        }
    }

    pub fn new(details: SessionDetails, peer: Box<dyn Peer>, serializer: Box<dyn Serializer>) -> Self {
        let peer: Arc<dyn Peer> = Arc::from(peer);
        let serializer = Arc::new(serializer);
        let state = Arc::new(Mutex::new(State {
            #[cfg(feature = "rpc-streams")]
            stream_opener: peer.stream_opener(),
            ..Default::default()
        }));
        let (done, disconnected) = watch::channel(false);
        let (task_peer, task_serializer, task_state) = (peer.clone(), serializer.clone(), state.clone());
        let task = tokio::spawn(async move {
            let guard = ReceiveGuard(&task_state);
            loop {
                let msg = match task_peer
                    .read()
                    .await
                    .and_then(|data| task_serializer.deserialize(data).map_err(Error::from))
                {
                    Ok(msg) => msg,
                    Err(_) => break,
                };

                // Replies to messages that have already arrived go out in one write.
                task_peer.hold_writes();
                let mut open = Self::receive(msg, &task_state, &task_serializer, &task_peer).await;
                let mut handled = 1;
                while open && handled < HELD_REPLIES {
                    let Some(data) = task_peer.try_read() else { break };
                    open = match data.and_then(|data| task_serializer.deserialize(data).map_err(Error::from)) {
                        Ok(msg) => Self::receive(msg, &task_state, &task_serializer, &task_peer).await,
                        Err(_) => false,
                    };
                    handled += 1;
                }
                // Continue reading while a flush waits for socket capacity.
                let peer = task_peer.clone();
                let mut flush = Box::pin(async move {
                    if peer.flush().await.is_err() {
                        let _ = peer.close().await;
                    }
                });
                if flush.as_mut().now_or_never().is_none() {
                    tokio::spawn(flush);
                }
                if !open {
                    break;
                }
            }

            drop(guard);
            done.send_replace(true);
            let _ = task_peer.close().await;
        });
        Self {
            details: Arc::new(details),
            peer: peer.clone(),
            serializer,
            state,
            idgen: Arc::new(SessionScopeIDGenerator::new()),
            call_order: Arc::new(tokio::sync::Mutex::new(0)),
            subscription_operations: Arc::new(tokio::sync::Mutex::new(())),
            disconnected,
            _task: Arc::new(Task(task, peer, tokio::runtime::Handle::current())),
            executor: tokio::runtime::Handle::current(),
        }
    }

    async fn receive(
        msg: Box<dyn Message>,
        state: &Arc<Mutex<State>>,
        serializer: &Arc<Box<dyn Serializer>>,
        peer: &Arc<dyn Peer>,
    ) -> bool {
        let code = match msg.message_type() {
            Value::Int(code) => code,
            _ => return false,
        };
        let mut invocation = None;
        let mut event = None;
        let mut goodbye_reply = false;
        {
            let mut state = state.lock().unwrap();

            match code {
                6 => {
                    goodbye_reply = !state.closing;
                    state.closing = true;
                }
                3 => return false,
                68 => {
                    let v = *msg.into_any().downcast::<ProtocolInvocation>().unwrap();

                    if let Some(handler) = state.registrations.get(&v.registration_id).cloned() {
                        let Ok((args, kwargs)) = v.payload.into_parts() else {
                            return false;
                        };
                        let receive_progress = v.details.get("receive_progress") == Some(&Value::Bool(true));
                        let cancelled = state.invocations.entry(v.request_id).or_default().clone();
                        let context = InvocationContext {
                            has_args: args.is_some(),
                            has_kwargs: kwargs.is_some(),
                            invocation: Invocation {
                                args: args.unwrap_or_default(),
                                kwargs: kwargs.unwrap_or_default(),
                                details: v.details,
                            },
                            request_id: v.request_id,
                            #[cfg(feature = "rpc-streams")]
                            stream_opener: state.stream_opener.clone(),
                            cancelled,
                            peer: peer.clone(),
                            serializer: serializer.clone(),
                            receive_progress,
                        };
                        invocation = Some((handler, context));
                    }
                }
                69 => {
                    let v = msg.as_any().downcast_ref::<Interrupt>().unwrap();

                    if let Some(cancel) = state.invocations.remove(&v.request_id) {
                        cancel.cancel(v.options.get("mode") == Some(&Value::Str("kill".into())));
                    }
                }
                36 => {
                    let message = *msg.into_any().downcast::<ProtocolEvent>().unwrap();
                    if let Some(handlers) = state.subscriptions.get(&message.subscription_id) {
                        event = Some((handlers.clone(), message));
                    }
                }
                _ => {
                    // Only the small replies are marshalled; a RESULT's payload is left to its reader.
                    let wire = match code {
                        8 | 50 => Vec::new(),
                        _ => match msg.marshal() {
                            Ok(wire) => wire,
                            Err(_) => return false,
                        },
                    };
                    let (kind, id) = if code == 8 {
                        let error = msg.as_any().downcast_ref::<ProtocolError>().unwrap();
                        (
                            match error.message_type {
                                Value::Int(v) => v,
                                _ => return false,
                            },
                            error.request_id,
                        )
                    } else {
                        let kind = match code {
                            17 => 16,
                            33 => 32,
                            35 => 34,
                            50 => 48,
                            65 => 64,
                            67 => 66,
                            _ => return false,
                        };
                        let id = match (code, wire.get(1)) {
                            (50, _) => msg.as_any().downcast_ref::<Result_>().unwrap().request_id,
                            (_, Some(Value::Int(v))) => *v,
                            _ => return false,
                        };
                        (kind, id)
                    };
                    let key = (kind, id);
                    let progress = code == 50
                        && msg.as_any().downcast_ref::<Result_>().unwrap().details.get("progress")
                            == Some(&Value::Bool(true));
                    if progress {
                        if let Some(Pending {
                            action: PendingAction::Watch(latest),
                            ..
                        }) = state.pending.get(&key)
                        {
                            let result = msg.as_any().downcast_ref::<Result_>().unwrap();
                            match result.payload.args() {
                                Ok(Some([Value::Bool(available)])) => {
                                    latest.send_replace(Some(*available));
                                }
                                _ => {
                                    state.pending.remove(&key);
                                }
                            }
                        } else if let Some(Pending {
                            sender: ReplySender::Queue { sender, overflow },
                            ..
                        }) = state.pending.get(&key)
                        {
                            if sender.try_send(msg).is_err() {
                                overflow.store(true, Ordering::Release);
                                state.pending.remove(&key);
                            }
                        } else if let Some(pending) = state.pending.remove(&key) {
                            // The call did not ask for progress, so its reader closes the session.
                            pending.sender.finish(msg);
                        }

                        return true;
                    }

                    if let Some(pending) = state.pending.remove(&key) {
                        if code != 8 {
                            match pending.action {
                                PendingAction::Register(handler) => {
                                    if let Some(Value::Int(id)) = wire.get(2) {
                                        state.registrations.insert(*id, handler);
                                    }
                                }
                                PendingAction::Subscribe(token, handler) => {
                                    if let Some(Value::Int(id)) = wire.get(2) {
                                        state.subscriptions.entry(*id).or_default().push((token, handler));
                                    }
                                }
                                PendingAction::Unregister(id) => {
                                    state.registrations.remove(&id);
                                }
                                PendingAction::Unsubscribe(id) => {
                                    state.subscriptions.remove(&id);
                                }
                                PendingAction::None | PendingAction::Watch(_) => {}
                            }
                        }

                        pending.sender.finish(msg);
                    }
                }
            }
        }

        if let Some((handlers, message)) = event {
            let Ok((args, kwargs)) = message.payload.into_parts() else {
                return false;
            };
            // The last handler takes the original payload.
            let payloads = std::iter::repeat_n((args, kwargs, message.details), handlers.len());
            for ((_, handler), (args, kwargs, details)) in handlers.into_iter().zip(payloads) {
                let (has_args, has_kwargs) = (args.is_some(), kwargs.is_some());
                let event = Event {
                    args: args.unwrap_or_default(),
                    kwargs: kwargs.unwrap_or_default(),
                    details,
                };
                spawn_callback(async move {
                    match handler {
                        SubscriptionHandler::Basic(handler) => handler.invoke(event).await,
                        SubscriptionHandler::Context(handler) => {
                            handler(EventContext {
                                event,
                                has_args,
                                has_kwargs,
                            })
                            .await;
                        }
                    }
                });
            }
        }

        if let Some((callback, context)) = invocation {
            let state = state.clone();
            spawn_callback(async move {
                let request_id = context.request_id;
                let cancelled = context.cancelled.clone();
                let peer = context.peer.clone();
                let serializer = context.serializer.clone();
                let invoke = async move {
                    match callback {
                        Handler::Basic(handler) => handler.invoke(context.invocation).await,
                        Handler::Context(handler) => handler(context).await,
                    }
                };
                let response = tokio::select! {
                    biased;
                    response = invoke => response,
                    _ = cancelled.wait() => RpcResult::error("wamp.error.canceled"),
                };

                if let Some(kill) = cancelled.get() {
                    // kill requires acknowledgement; killnowait and connection
                    // teardown must not send a response to the interrupted call.
                    if !kill {
                        return;
                    }

                    let data = serializer.serialize(&ProtocolError {
                        message_type: Value::Int(68),
                        request_id,
                        options: HashMap::new(),
                        uri: "wamp.error.canceled".into(),
                        payload: Payload::default(),
                    });

                    if let Ok(data) = data {
                        let _ = peer.write(data).await;
                    }

                    return;
                }

                if response.error.as_ref().is_some_and(|e| e.uri == "io.xconn.no_result") {
                    return;
                }

                let msg: Box<dyn Message> = if let Some(error) = response.error {
                    Box::new(ProtocolError {
                        message_type: Value::Int(68),
                        request_id,
                        options: HashMap::new(),
                        uri: error.uri,
                        payload: Payload::new(error.args, error.kwargs),
                    })
                } else {
                    Box::new(ProtocolYield {
                        request_id,
                        options: HashMap::new(),
                        payload: Payload::new(response.args, response.kwargs),
                    })
                };
                let data = serializer.serialize(msg.as_ref());

                if let Ok(data) = data {
                    let _ = peer.write(data).await;
                }

                state.lock().unwrap().invocations.remove(&request_id);
                // Waiters on `cancelled()` also return once the reply is sent.
                cancelled.finish();
            });
        }

        if code == 6 {
            if goodbye_reply {
                let data = serializer.serialize(&Goodbye {
                    details: HashMap::new(),
                    reason: "wamp.close.goodbye_and_out".into(),
                });

                if let Ok(data) = data {
                    let _ = peer.write(data).await;
                }
            }

            return false;
        }

        true
    }

    /// Attach a stream factory supplied by a trusted transport adapter.
    /// The adapter must bind streams to this session's authenticated connection.
    #[cfg(feature = "rpc-streams")]
    pub fn with_stream_opener(self, open: super::peer::StreamOpener) -> Self {
        self.state.lock().unwrap().stream_opener = Some(open);
        self
    }

    /// Create an owned stream and its positional RPC argument reference.
    /// Byte traffic uses the transport; WAMP carries only the reference.
    #[cfg(feature = "rpc-streams")]
    pub async fn offer_stream(&self) -> Result<(Value, super::rawsocket::BoxStream), Error> {
        let open = self
            .state
            .lock()
            .unwrap()
            .stream_opener
            .clone()
            .ok_or_else(|| Error::new("transport does not support RPC streams"))?;
        super::rpc_streams::offer(&open).await
    }

    /// Open a stream reference received in invocation or result arguments.
    #[cfg(feature = "rpc-streams")]
    pub async fn open_stream_argument(&self, value: &Value) -> Result<super::rawsocket::BoxStream, Error> {
        let open = self
            .state
            .lock()
            .unwrap()
            .stream_opener
            .clone()
            .ok_or_else(|| Error::new("transport does not support RPC streams"))?;
        super::rpc_streams::accept(&open, value).await
    }

    pub fn connected(&self) -> bool {
        !*self.disconnected.borrow() && !self.state.lock().unwrap().closing
    }

    pub fn details(&self) -> &SessionDetails {
        &self.details
    }

    pub fn send(&self, msg: &dyn Message) -> impl Future<Output = Result<(), Error>> + Send + '_ {
        let payload = self.serializer.serialize(msg).map_err(Error::from);
        async move { self.peer.write(payload?).await }
    }

    /// Adds a request whose replies go to the returned receiver. `progress` allows more than one.
    fn pending(
        &self,
        kind: i64,
        id: i64,
        action: PendingAction,
        progress: bool,
    ) -> Result<(PendingGuard, ReplyReceiver), Error> {
        let (sender, receiver) = if progress {
            let (sender, receiver) = mpsc::channel(32);
            let overflow = Arc::new(AtomicBool::new(false));
            (
                ReplySender::Queue {
                    sender,
                    overflow: overflow.clone(),
                },
                ReplyReceiver::Queue { receiver, overflow },
            )
        } else {
            let (sender, receiver) = oneshot::channel();
            (ReplySender::Single(sender), ReplyReceiver::Single(receiver))
        };
        let key = (kind, id);
        let mut state = self.state.lock().unwrap();
        // Nothing would drop the request if it were added after the receive task ended.
        if state.ended {
            return Err(Error::new("connection closed"));
        }
        state.pending.insert(key, Pending { sender, action });
        drop(state);
        Ok((
            PendingGuard {
                state: self.state.clone(),
                key,
            },
            receiver,
        ))
    }

    /// The error for a request that the session dropped without a reply.
    fn dropped(&self, message: &str) -> Error {
        let ended = self.state.lock().unwrap().ended;
        Error::new(if ended { "connection closed" } else { message })
    }

    async fn request(
        &self,
        msg: Box<dyn Message>,
        kind: i64,
        id: i64,
        action: PendingAction,
    ) -> Result<Box<dyn Message>, Error> {
        if !self.connected() {
            return Err(Error::new("session not established"));
        }

        let (_guard, mut receiver) = self.pending(kind, id, action, false)?;
        self.send(msg.as_ref()).await?;
        tokio::select! {
            result = receiver.recv() => result.ok_or_else(|| self.dropped("request closed")),
            _ = tokio::time::sleep(Duration::from_secs(10)) => Err(Error::new("request timed out")),
        }
    }

    pub(super) async fn start_call(&self, request: OutgoingRequest) -> Result<CallStream, Error> {
        self.start_call_with(request, PendingAction::None).await
    }

    async fn start_call_with(&self, request: OutgoingRequest, action: PendingAction) -> Result<CallStream, Error> {
        if !self.connected() {
            return Err(Error::new("session not established"));
        }

        // Allocate and send new CALL IDs in the same order. Continuations retain
        // their original ID and can interleave with newer calls.
        let mut last_call = self.call_order.lock().await;
        let id = self.idgen.next_id();
        if id <= *last_call {
            return Err(Error::new("session call ID space exhausted; reconnect"));
        }
        *last_call = id;

        let msg = request.into_call(id);
        let receive_progress = msg.options.get("receive_progress") == Some(&Value::Bool(true));
        let (guard, receiver) = self.pending(48, id, action, receive_progress)?;
        let progressive_input = msg.options.get("progress") == Some(&Value::Bool(true));
        let stream = CallStream {
            request_id: id,
            receiver,
            session: self.clone(),
            _guard: guard,
            finished: false,
            receive_progress,
            input: progressive_input.then(|| (msg.procedure.clone(), msg.options.clone())),
        };
        self.send(&msg).await?;
        Ok(stream)
    }

    pub(crate) async fn execute_call(&self, request: OutgoingRequest) -> Result<RpcResult, Error> {
        if request.options.get("progress") == Some(&Value::Bool(true)) {
            return Err(Error::new("progressive input requires stream()"));
        }

        let mut stream = self.start_call(request).await?;

        loop {
            let result = stream.next().await?.ok_or_else(|| Error::new("call closed"))?;

            if stream.finished {
                return Ok(result);
            }
        }
    }

    /// Start a watch and wait for its first result. Dropping the returned call ends the watch.
    async fn open_watch(&self, request: OutgoingRequest) -> Result<(CallStream, watch::Receiver<Option<bool>>), Error> {
        let mut request = request.option("receive_progress", true);
        request
            .kwargs
            .get_or_insert_with(HashMap::new)
            .insert("watch".into(), Value::Bool(true));
        let (latest, mut results) = watch::channel(None);
        let mut stream = self.start_call_with(request, PendingAction::Watch(latest)).await?;
        tokio::select! {
            biased;
            reply = stream.next() => {
                return Err(match reply?.and_then(|reply| reply.error) {
                    Some(error) => Error::application(error),
                    None => Error::new("the router did not start a watch"),
                });
            }
            Ok(()) = results.changed() => {}
        }
        Ok((stream, results))
    }

    pub(crate) async fn execute_wait(&self, request: OutgoingRequest, timeout: Duration) -> Result<(), Error> {
        tokio::time::timeout(timeout, async {
            let (_stream, mut results) = self.open_watch(request).await?;
            results
                .wait_for(|available| *available == Some(true))
                .await
                .map(drop)
                .map_err(|_| Error::new("connection closed"))
        })
        .await
        .map_err(|_| Error::new("probe wait timed out"))?
    }

    pub(crate) async fn execute_watch<F, Fut>(
        &self,
        request: OutgoingRequest,
        handler: F,
    ) -> Result<ProbeWatcher, Error>
    where
        F: Fn(bool) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (stream, mut results) = self.open_watch(request).await?;
        let task = self.executor.spawn(async move {
            // Cancels the watch when this task ends.
            let _stream = stream;
            let mut last = None;
            loop {
                let latest = *results.borrow_and_update();
                if let Some(available) = latest.filter(|_| latest != last) {
                    last = latest;
                    let _ = std::panic::AssertUnwindSafe(async { handler(available).await })
                        .catch_unwind()
                        .await;
                }
                if results.changed().await.is_err() {
                    break;
                }
            }
        });
        Ok(ProbeWatcher(task.abort_handle()))
    }

    pub(crate) async fn execute_publish(&self, request: OutgoingRequest) -> Result<Option<PublishResponse>, Error> {
        let id = self.idgen.next_id();
        let msg: Publish = request.into_publish(id);

        if msg.options.get("acknowledge") != Some(&Value::Bool(true)) {
            if !self.connected() {
                return Err(Error::new("session not established"));
            }

            self.send(&msg).await?;
            return Ok(None);
        }

        let result = self.request(Box::new(msg), 16, id, PendingAction::None).await?;
        Ok(Some(PublishResponse {
            error: result
                .as_any()
                .downcast_ref::<ProtocolError>()
                .map(wamp_error)
                .transpose()?,
        }))
    }

    pub(crate) async fn execute_register(&self, request: RegisterRequest) -> Result<RegisterResponse, Error> {
        self.register_handler(request.procedure, request.options, Handler::Basic(request.callback))
            .await
    }

    pub(crate) async fn execute_guard(&self, request: RegisterRequest) -> Result<SubscriptionGuard, Error> {
        let response = self.execute_register(request).await?;
        match response.error {
            Some(error) => Err(Error::application(error)),
            None => Ok(SubscriptionGuard {
                session: self.clone(),
                id: response.registration_id,
            }),
        }
    }

    pub async fn register_context<F, Fut>(
        &self,
        procedure: impl Into<String>,
        options: HashMap<String, Value>,
        handler: F,
    ) -> Result<RegisterResponse, Error>
    where
        F: Fn(InvocationContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = RpcResult> + Send + 'static,
    {
        self.register_handler(
            procedure.into(),
            options,
            Handler::Context(Arc::new(move |context| Box::pin(handler(context)))),
        )
        .await
    }

    async fn register_handler(
        &self,
        procedure: String,
        options: HashMap<String, Value>,
        handler: Handler,
    ) -> Result<RegisterResponse, Error> {
        let session = self.clone();
        let mut output = self
            .executor
            .spawn(async move {
                let response = session.register_inner(procedure, options, handler).await?;
                Ok::<_, Error>(RegistrationOutput {
                    session,
                    response: Some(response),
                })
            })
            .await
            .map_err(|_| Error::new("registration operation stopped"))??;
        Ok(output.response.take().unwrap())
    }

    async fn register_inner(
        &self,
        procedure: String,
        options: HashMap<String, Value>,
        handler: Handler,
    ) -> Result<RegisterResponse, Error> {
        let id = self.idgen.next_id();
        let reply = self
            .request(
                Box::new(Register {
                    request_id: id,
                    options,
                    procedure,
                }),
                64,
                id,
                PendingAction::Register(handler),
            )
            .await?;
        if let Some(error) = reply.as_any().downcast_ref::<ProtocolError>() {
            return Ok(RegisterResponse {
                registration_id: 0,
                error: Some(wamp_error(error)?),
            });
        }

        Ok(RegisterResponse {
            registration_id: reply
                .as_any()
                .downcast_ref::<wampproto::messages::registered::Registered>()
                .unwrap()
                .registration_id,
            error: None,
        })
    }

    pub async fn unregister(&self, id: i64) -> Result<Option<WampError>, Error> {
        let request_id = self.idgen.next_id();
        let reply = self
            .request(
                Box::new(Unregister {
                    request_id,
                    registration_id: id,
                }),
                66,
                request_id,
                PendingAction::Unregister(id),
            )
            .await?;
        reply
            .as_any()
            .downcast_ref::<ProtocolError>()
            .map(wamp_error)
            .transpose()
    }

    pub(crate) async fn execute_subscribe(&self, request: SubscribeRequest) -> Result<SubscribeResponse, Error> {
        self.subscribe_inner(request, self.idgen.next_id()).await
    }

    pub(super) async fn subscribe_handle(&self, request: SubscribeRequest) -> Result<Subscription, Error> {
        let token = self.idgen.next_id();
        let response = self.subscribe_inner(request, token).await?;

        if let Some(error) = response.error {
            return Err(Error::new(error.uri));
        }

        Ok(Subscription {
            session: self.clone(),
            id: response.subscription_id,
            token,
        })
    }

    async fn subscribe_inner(&self, request: SubscribeRequest, id: i64) -> Result<SubscribeResponse, Error> {
        self.subscribe_handler(
            request.topic,
            request.options,
            SubscriptionHandler::Basic(request.callback),
            id,
        )
        .await
    }

    pub async fn subscribe_context<F, Fut>(
        &self,
        topic: String,
        options: HashMap<String, Value>,
        handler: F,
    ) -> Result<Subscription, Error>
    where
        F: Fn(EventContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let token = self.idgen.next_id();
        let handler = SubscriptionHandler::Context(Arc::new(move |event| Box::pin(handler(event))));
        let response = self.subscribe_handler(topic, options, handler, token).await?;

        if let Some(error) = response.error {
            return Err(Error::new(error.uri));
        }

        Ok(Subscription {
            session: self.clone(),
            id: response.subscription_id,
            token,
        })
    }

    async fn subscribe_handler(
        &self,
        topic: String,
        options: HashMap<String, Value>,
        handler: SubscriptionHandler,
        id: i64,
    ) -> Result<SubscribeResponse, Error> {
        let session = self.clone();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.executor.spawn(async move {
            let _operation = session.subscription_operations.lock().await;
            if sender.is_closed() {
                return;
            }

            let response = session.subscribe_handler_inner(topic, options, handler, id).await;
            if response.is_err() {
                // A failed/timed-out exchange leaves remote subscription state
                // unknown. Closing the transport makes that state unambiguous.
                let _ = session.close().await;
            }
            let output = response.map(|response| SubscriptionOutput {
                session: session.clone(),
                response: Some(response),
                token: id,
            });
            let _ = sender.send(output);
        });
        let mut output = receiver
            .await
            .map_err(|_| Error::new("subscription operation stopped"))??;
        Ok(output.response.take().unwrap())
    }

    async fn subscribe_handler_inner(
        &self,
        topic: String,
        options: HashMap<String, Value>,
        handler: SubscriptionHandler,
        id: i64,
    ) -> Result<SubscribeResponse, Error> {
        let reply = self
            .request(
                Box::new(Subscribe {
                    request_id: id,
                    options,
                    topic,
                }),
                32,
                id,
                PendingAction::Subscribe(id, handler),
            )
            .await?;
        if let Some(error) = reply.as_any().downcast_ref::<ProtocolError>() {
            return Ok(SubscribeResponse {
                subscription_id: 0,
                error: Some(wamp_error(error)?),
            });
        }

        Ok(SubscribeResponse {
            subscription_id: reply
                .as_any()
                .downcast_ref::<wampproto::messages::subscribed::Subscribed>()
                .unwrap()
                .subscription_id,
            error: None,
        })
    }

    pub async fn unsubscribe(&self, id: i64) -> Result<Option<WampError>, Error> {
        self.unsubscribe_token(id, None).await
    }

    async fn unsubscribe_token(&self, id: i64, token: Option<i64>) -> Result<Option<WampError>, Error> {
        let session = self.clone();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.executor.spawn(async move {
            let _operation = session.subscription_operations.lock().await;
            if sender.is_closed() {
                return;
            }

            if let Some(token) = token {
                let mut state = session.state.lock().unwrap();
                let Some(handlers) = state.subscriptions.get_mut(&id) else {
                    let _ = sender.send(Ok(None));
                    return;
                };
                if !handlers.iter().any(|(existing, _)| *existing == token) {
                    let _ = sender.send(Ok(None));
                    return;
                }
                if handlers.len() > 1 {
                    handlers.retain(|(existing, _)| *existing != token);
                    let _ = sender.send(Ok(None));
                    return;
                }
            }

            let response = session.unsubscribe_inner(id).await;
            if response.is_err() {
                let _ = session.close().await;
            }
            let _ = sender.send(response);
        });
        receiver
            .await
            .map_err(|_| Error::new("unsubscribe operation stopped"))?
    }

    async fn unsubscribe_inner(&self, id: i64) -> Result<Option<WampError>, Error> {
        let request_id = self.idgen.next_id();
        let reply = self
            .request(
                Box::new(Unsubscribe {
                    request_id,
                    subscription_id: id,
                }),
                34,
                request_id,
                PendingAction::Unsubscribe(id),
            )
            .await?;
        reply
            .as_any()
            .downcast_ref::<ProtocolError>()
            .map(wamp_error)
            .transpose()
    }

    pub async fn leave(&self) -> Result<(), Error> {
        {
            let mut state = self.state.lock().unwrap();

            if state.closing {
                return Err(Error::new("session already closing"));
            }

            state.closing = true;
        }

        self.send(&Goodbye {
            details: HashMap::new(),
            reason: "wamp.close.close_realm".into(),
        })
        .await?;
        tokio::time::timeout(Duration::from_secs(10), self.wait_disconnect())
            .await
            .map_err(|_| Error::new("leave timeout"))?;
        Ok(())
    }

    pub async fn ping_with_timeout(&self, timeout: Option<Duration>) -> Result<Duration, Error> {
        self.peer.ping(timeout).await
    }

    pub async fn ping(&self, timeout: Duration) -> Result<Duration, Error> {
        self.peer.ping(Some(timeout)).await
    }

    pub async fn close(&self) -> Result<(), Error> {
        self.peer.close().await
    }

    pub async fn wait_disconnect(&self) {
        let mut rx = self.disconnected.clone();
        let _ = rx.wait_for(|v| *v).await;
    }
}

/// An open watch started by `Session::probe`. Dropping it ends the watch and cancels an
/// asynchronous handler that is still running.
#[must_use = "Dropping the watcher ends the watch"]
#[derive(Debug)]
pub struct ProbeWatcher(tokio::task::AbortHandle);

impl Drop for ProbeWatcher {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A guard declared by `Session::guard_subscription`.
#[derive(Debug)]
pub struct SubscriptionGuard {
    session: Session,
    id: i64,
}

impl SubscriptionGuard {
    /// Stop guarding. The router rejects new subscriptions to the topics until another guard is
    /// available, and keeps approved ones.
    pub async fn remove(self) -> Result<(), Error> {
        match self.session.unregister(self.id).await? {
            Some(error) => Err(Error::application(error)),
            None => Ok(()),
        }
    }
}

/// A registration whose `handler` answers the router's requests to a guard of `topic`.
pub(crate) fn guard_request<F, Fut>(topic: &str, handler: F) -> RegisterRequest
where
    F: Fn(crate::SubscriptionGuardRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = bool> + Send + 'static,
{
    RegisterRequest::new(format!("{}{topic}", super::guard::PROCEDURE), move |invocation| {
        let decision = crate::SubscriptionGuardRequest::from_kwargs(invocation.kwargs).map(&handler);
        async move {
            match decision {
                Some(decision) => RpcResult {
                    args: Some(vec![decision.await.into()]),
                    ..Default::default()
                },
                None => RpcResult::error("wamp.error.invalid_argument"),
            }
        }
    })
}

/// An individual local subscription. Several handles can share one router ID.
pub struct Subscription {
    session: Session,
    pub id: i64,
    token: i64,
}

impl Subscription {
    pub async fn unsubscribe(&self) -> Result<Option<WampError>, Error> {
        self.session.unsubscribe_token(self.id, Some(self.token)).await
    }
}

// An abandoned registration can be acknowledged after the caller has stopped waiting.
struct RegistrationOutput {
    session: Session,
    response: Option<RegisterResponse>,
}

impl Drop for RegistrationOutput {
    fn drop(&mut self) {
        if let Some(response) = self.response.take()
            && response.error.is_none()
        {
            let session = self.session.clone();
            self.session.executor.spawn(async move {
                let _ = session.unregister(response.registration_id).await;
            });
        }
    }
}

// Own a successful subscription until its result reaches the caller. Dropping
// the caller's future cannot leave an acknowledged handler/resource orphaned.
struct SubscriptionOutput {
    session: Session,
    response: Option<SubscribeResponse>,
    token: i64,
}

impl Drop for SubscriptionOutput {
    fn drop(&mut self) {
        if let Some(response) = self.response.take()
            && response.error.is_none()
        {
            let session = self.session.clone();
            let token = self.token;
            self.session.executor.spawn(async move {
                let _ = session.unsubscribe_token(response.subscription_id, Some(token)).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Codec, peer::MemoryPeer};

    #[tokio::test]
    async fn pending_call_reply_queue_reports_overflow() {
        let (peer, _remote) = MemoryPeer::pair(2);
        let session = Session::new(
            SessionDetails::new(1, "realm".into(), String::new(), String::new()),
            peer,
            Box::new(Codec::Json),
        );
        let mut call = session
            .start_call(OutgoingRequest::new("burst").option("receive_progress", true))
            .await
            .unwrap();
        let ReplyReceiver::Queue { receiver, .. } = &call.receiver else {
            panic!("expected a queue")
        };
        let capacity = receiver.max_capacity();

        for _ in 0..=capacity {
            let result = Result_ {
                request_id: call.request_id,
                details: HashMap::from([("progress".into(), Value::Bool(true))]),
                payload: Payload::default(),
            };
            assert!(Session::receive(Box::new(result), &session.state, &session.serializer, &session.peer).await);
        }

        for _ in 0..capacity {
            assert!(call.next().await.unwrap().unwrap().is_progress());
        }
        assert_eq!(call.next().await.unwrap_err().message, "call result queue overflow");
    }

    #[tokio::test]
    async fn plain_call_does_not_request_progressive_results() {
        let (peer, remote) = MemoryPeer::pair(2);
        let session = Session::new(
            SessionDetails::new(1, "realm".into(), String::new(), String::new()),
            peer,
            Box::new(Codec::Json),
        );
        let call = session.start_call(OutgoingRequest::new("plain")).await.unwrap();
        assert!(call.input.is_none());

        let wire = Codec::Json
            .deserialize(remote.read().await.unwrap())
            .unwrap()
            .marshal()
            .unwrap();
        assert_eq!(wire[2], Value::Dict(HashMap::new()));
    }
}
