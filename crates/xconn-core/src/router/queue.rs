//! Per-client delivery, queue limits and batched writes.
use super::*;
use crate::probe::ProbeWatch;
use std::sync::{
    OnceLock,
    atomic::{AtomicBool, AtomicU8, AtomicUsize},
};
use tokio::sync::{Notify, mpsc};
use wampproto::broker::EventDelivery;

/// Maximum messages per write batch.
const WRITE_BATCH: usize = 32;
/// Maximum bytes per write batch. A single larger message forms its own batch.
const WRITE_BATCH_BYTES: usize = 64 * 1024;

type EventFrame = OnceLock<Result<Vec<u8>, AuthenticationError>>;

pub(super) struct SharedEvent {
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
pub(super) enum Outgoing {
    Event(Arc<SharedEvent>),
    Frame(Vec<u8>),
    History(Box<Result_>),
    /// The availability that a watch reports when this is written, not when it is queued.
    Probe(Arc<ProbeWatch>),
    Message(Arc<dyn Message>),
    /// A request that a transfer quota refused.
    Refusal(Box<ProtocolError>),
    /// Replaces everything still queued. The writer stops after sending it.
    Goodbye(Arc<dyn Message>),
}

const SLOW_CONSUMER: &str = "xconn.close.slow_consumer";

/// Limit the queue by message count as well as bytes. Router-generated messages may have no encoded size.
const MAX_QUEUED_MESSAGES: usize = 65_536;

impl Outgoing {
    /// Return true for replies to the client. EVENT, INVOCATION and INTERRUPT originate elsewhere.
    fn is_reply(&self) -> bool {
        match self {
            Outgoing::Event(_) => false,
            Outgoing::Message(message) => !matches!(message.message_type(), Value::Int(36 | 68 | 69)),
            Outgoing::History(_)
            | Outgoing::Probe(_)
            | Outgoing::Frame(_)
            | Outgoing::Refusal(_)
            | Outgoing::Goodbye(_) => true,
        }
    }

    /// How traffic accounting counts this message, or None for WELCOME, which is part of the login.
    fn kind(&self, traffic: &SessionTraffic) -> Option<traffic::Kind> {
        Some(match self {
            Outgoing::Event(event) => traffic.sent_kind(event.message.as_ref()),
            Outgoing::Frame(_) => return None,
            Outgoing::History(result) => traffic.sent_kind(result.as_ref()),
            Outgoing::Probe(_) => traffic::Kind::Charged,
            Outgoing::Refusal(error) => {
                traffic.sent_kind(error.as_ref());
                traffic::Kind::Control
            }
            Outgoing::Message(message) | Outgoing::Goodbye(message) => traffic.sent_kind(message.as_ref()),
        })
    }

    /// See `quota::reply`. A probe's reply is only known once it is taken.
    fn reply(&self) -> Option<(i64, bool)> {
        match self {
            Outgoing::History(result) => quota::reply(result.as_ref()),
            Outgoing::Message(message) => quota::reply(message.as_ref()),
            Outgoing::Refusal(error) => quota::reply(error.as_ref()),
            _ => None,
        }
    }

    /// Estimate the encoded size from the received payload and a fixed overhead.
    fn size(&self) -> usize {
        match self {
            Outgoing::Event(event) => event.size,
            Outgoing::Frame(data) => data.len(),
            Outgoing::History(result) => 64 + result.payload.size_hint(),
            Outgoing::Probe(_) => 64,
            Outgoing::Refusal(error) => 64 + error.payload.size_hint(),
            Outgoing::Message(message) | Outgoing::Goodbye(message) => {
                64 + message.payload().map_or(0, Payload::size_hint)
            }
        }
    }
}

/// Slow consumer status codes for `QueueState::slow`.
const QUEUE_FULL: u8 = 1;
const WRITE_DEADLINE: u8 = 2;

pub(super) struct QueueState {
    /// `QUEUE_FULL` or `WRITE_DEADLINE` once the client is a slow consumer, or 0.
    slow: AtomicU8,
    bytes: AtomicUsize,
    /// Bytes of queued replies to the client's own requests.
    reply_bytes: AtomicUsize,
    pub(super) messages: AtomicUsize,
    /// Number of queued replies to the client's own requests.
    reply_messages: AtomicUsize,
    max_bytes: usize,
    /// In-process sessions have no limits because the application cannot reconnect them automatically.
    limited: bool,
    /// Count read pauses that may leave a PONG unread.
    pub(super) pauses: AtomicU64,
    /// Count write batches that may delay a PING.
    pub(super) batches: AtomicU64,
    /// Count incoming messages so keepalive probes only idle clients.
    pub(super) reads: AtomicU64,
    pub(super) closing: AtomicBool,
    pub(super) closed: Notify,
    /// Notified whenever the writer has written a batch.
    pub(super) drained: Notify,
    /// Set when a network session joins, if the router counts traffic.
    pub(super) traffic: OnceLock<Arc<SessionTraffic>>,
}

impl QueueState {
    pub(super) fn slow_reason(&self) -> Option<&'static str> {
        match self.slow.load(Ordering::Relaxed) {
            QUEUE_FULL => Some("its queue is full"),
            WRITE_DEADLINE => Some("a write to it exceeded the write deadline"),
            _ => None,
        }
    }

    /// Returns true if messages other than replies to the client's own requests fill the queue.
    pub(super) fn full(&self) -> bool {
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
    pub(super) fn paused(&self) -> bool {
        self.limited
            && (self.reply_bytes.load(Ordering::Relaxed) >= self.max_bytes
                || self.reply_messages.load(Ordering::Relaxed) >= MAX_QUEUED_MESSAGES)
    }

    /// Decode a message from the client, and count it. Also returns the quota that refuses it, if any.
    pub(super) fn decode(
        &self,
        serializer: &dyn Serializer,
        data: Vec<u8>,
    ) -> Result<(Box<dyn Message>, Option<quota::Exceeded>), AuthenticationError> {
        let size = data.len();
        let message = serializer.deserialize(data);
        let exceeded = self.received(message.as_deref().ok(), size);
        Ok((message?, exceeded))
    }

    /// Count a message from the client, or one that could not be read, if the router counts traffic.
    pub(super) fn received(&self, message: Option<&dyn Message>, size: usize) -> Option<quota::Exceeded> {
        self.traffic.get()?.received(message, size).err()
    }
}

/// Outgoing messages of one client. Queuing never waits for the client.
pub(super) struct Queue {
    sender: mpsc::UnboundedSender<Outgoing>,
    pub(super) state: Arc<QueueState>,
}

impl Queue {
    pub(super) fn new(max_bytes: usize, limited: bool) -> (Self, mpsc::UnboundedReceiver<Outgoing>) {
        let (sender, incoming) = mpsc::unbounded_channel();
        let state = Arc::new(QueueState {
            slow: AtomicU8::new(0),
            bytes: AtomicUsize::new(0),
            reply_bytes: AtomicUsize::new(0),
            messages: AtomicUsize::new(0),
            reply_messages: AtomicUsize::new(0),
            max_bytes,
            limited,
            pauses: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            closing: AtomicBool::new(false),
            closed: Notify::new(),
            drained: Notify::new(),
            traffic: OnceLock::new(),
        });
        (Self { sender, state }, incoming)
    }

    /// A full subscriber must disconnect rather than silently miss an event.
    /// The router's own messages, including meta events, are always queued.
    /// RPC dispatch handles full callees separately in `deliver_rpc`.
    pub(super) fn push(&self, item: Outgoing, own: bool) -> Result<(), Error> {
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

    pub(super) fn enqueue(&self, item: Outgoing) -> Result<(), Error> {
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
    pub(super) fn close(&self, goodbye: Arc<dyn Message>) {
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

impl Realm {
    pub(super) fn deliver_event(&self, delivery: EventDelivery, own: bool) {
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

    pub(super) fn deliver(&self, recipient: i64, message: impl Message + 'static) -> Result<(), Error> {
        self.deliver_shared(recipient, Arc::new(message))
    }

    /// Queue a message for encoding by the writer. Reject unsupported values here to keep the session open.
    pub(super) fn deliver_shared(&self, recipient: i64, message: Arc<dyn Message>) -> Result<(), Error> {
        self.queue(recipient, Outgoing::Message(message), false)
    }

    /// Queues a message the router sends on its own account, which is never refused.
    pub(super) fn deliver_own(&self, recipient: i64, message: Arc<dyn Message>) -> Result<(), Error> {
        self.queue(recipient, Outgoing::Message(message), true)
    }

    /// Queues `message` for `recipient`, as `Queue::push` does.
    pub(super) fn queue(&self, recipient: i64, message: Outgoing, own: bool) -> Result<(), Error> {
        if let Some(client) = self.clients.get(&recipient) {
            return client.outgoing.lock().unwrap().push(message, own);
        }

        Ok(())
    }
}

pub(super) async fn write(
    mut incoming: mpsc::UnboundedReceiver<Outgoing>,
    output_peer: Arc<dyn TransportPeer>,
    output_serializer: Box<dyn Serializer>,
    writer_state: Arc<QueueState>,
    write_deadline: Option<Duration>,
) -> Result<(), Error> {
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
            let mut kind = writer_state.traffic.get().and_then(|traffic| outgoing.kind(traffic));
            let quota = writer_state.traffic.get().and_then(|traffic| traffic.quota.as_deref());
            let mut reply = quota.and_then(|_| outgoing.reply());
            let data = match outgoing {
                Outgoing::Goodbye(goodbye) => {
                    let goodbye = output_serializer.serialize(goodbye.as_ref())?;
                    if let (Some(traffic), Some(kind)) = (writer_state.traffic.get(), kind) {
                        traffic.writing(kind, goodbye.len());
                    }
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
                    Some(result) => {
                        reply = quota::reply(&result);
                        output_serializer.serialize(&result)
                    }
                    None => continue,
                },
                Outgoing::Refusal(error) => output_serializer.serialize(error.as_ref()),
                Outgoing::Message(message) => output_serializer.serialize(message.as_ref()),
                Outgoing::Event(event) => event.encode(output_serializer.as_ref()),
            };
            let data = match (data, quota, kind) {
                (Ok(data), Some(quota), Some(charged)) => match quota.sending(charged, reply, data.len()) {
                    quota::Sending::Send => Ok(data),
                    quota::Sending::Drop => continue,
                    quota::Sending::Replace(error) => {
                        kind = Some(traffic::Kind::Control);
                        output_serializer.serialize(&error)
                    }
                },
                (data, ..) => data,
            };
            let data = match data {
                Ok(data) => data,
                Err(e) => {
                    // Messages queued before this one still reach the client.
                    write_within(output_peer.as_ref(), batch, write_deadline, &writer_state).await?;
                    return Err(e.into());
                }
            };
            if let (Some(traffic), Some(kind)) = (writer_state.traffic.get(), kind) {
                traffic.writing(kind, data.len());
            }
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

    Ok(())
}

/// Write `batch` to `peer`. On timeout, mark the client as a slow consumer and fail the write.
async fn write_within(
    peer: &dyn TransportPeer,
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
        result?;
    } else {
        tokio::time::timeout(deadline, write).await.map_err(|_| {
            state.slow.store(WRITE_DEADLINE, Ordering::Relaxed);
            Error::new("write deadline exceeded")
        })??;
    }
    if let Some(traffic) = state.traffic.get() {
        traffic.written();
    }
    Ok(())
}
