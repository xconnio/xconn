//! Counts the bytes of WAMP messages and byte streams by user and realm. Each session has its own
//! counters, so that sessions do not contend for one, and a snapshot adds them up.
use super::*;
use std::collections::{HashSet, hash_map::Entry};
use wampproto::messages::event::Event;

/// The users and realms tracked at most, each. Later ones share one entry, because removing an
/// entry would forget its usage.
const MAX_TRACKED: usize = 65_536;
/// Procedures and topics that set up direct connections.
pub(super) const SIGNALING: &str = "io.xconn.peer.";
const KINDS: usize = 4;

/// Bytes of serialized messages and stream payloads, as seen by the router.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrafficBytes {
    pub received: u64,
    pub sent: u64,
}

/// The traffic of a user, a realm or the whole router.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Traffic {
    /// Calls, their replies and their streams on the caller's side, publications, and events on each
    /// subscriber's side.
    pub charged: TrafficBytes,
    /// Calls, their replies and their streams on the callee's side.
    pub backend: TrafficBytes,
    /// Like `charged`, for the procedures and topics that set up direct connections.
    pub signaling: TrafficBytes,
    /// Everything else, such as subscriptions, registrations and acknowledgements.
    pub control: TrafficBytes,
}

/// Whom traffic is attributed to.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TrafficUser {
    /// The account its authenticator named, in every realm.
    Account(String),
    /// A user without an account, who is a different one in every realm.
    Authid { realm: String, authid: String },
    /// All anonymous sessions of a realm.
    Anonymous { realm: String },
}

impl TrafficUser {
    pub(super) fn of(details: &SessionDetails) -> Self {
        let realm = details.realm.clone();
        match &details.account {
            Some(account) => Self::Account(account.clone()),
            None if details.auth_method == "anonymous" => Self::Anonymous { realm },
            None => Self::Authid {
                realm,
                authid: details.authid.clone(),
            },
        }
    }
}

/// The traffic since the router started. Users and `other_users` add up to `total`, as do realms and
/// `other_realms`.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct TrafficSnapshot {
    pub total: Traffic,
    pub users: HashMap<TrafficUser, Traffic>,
    pub realms: HashMap<String, Traffic>,
    /// Users that joined when too many were tracked already.
    pub other_users: Traffic,
    /// Realms that were joined when too many were tracked already.
    pub other_realms: Traffic,
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Charged,
    Backend,
    Signaling,
    Control,
}

impl Kind {
    fn charged(signaling: bool) -> Self {
        if signaling { Kind::Signaling } else { Kind::Charged }
    }
}

/// Bytes of each `Kind`.
type Tally = [u64; KINDS];

impl Traffic {
    fn add(&mut self, received: Tally, sent: Tally) {
        // In the order of `Kind`.
        let kinds = [
            &mut self.charged,
            &mut self.backend,
            &mut self.signaling,
            &mut self.control,
        ];
        for (kind, bytes) in kinds.into_iter().enumerate() {
            bytes.received = bytes.received.saturating_add(received[kind]);
            bytes.sent = bytes.sent.saturating_add(sent[kind]);
        }
    }
}

impl TrafficSnapshot {
    fn add(&mut self, session: &Counted) {
        let load = |counters: &[AtomicU64; KINDS]| counters.each_ref().map(|count| count.load(Ordering::Relaxed));
        let (received, sent) = (load(&session.received), load(&session.sent));
        self.total.add(received, sent);
        let user = session.user.as_ref().and_then(|user| self.users.get_mut(user));
        user.unwrap_or(&mut self.other_users).add(received, sent);
        let realm = session.realm.as_ref().and_then(|realm| self.realms.get_mut(realm));
        realm.unwrap_or(&mut self.other_realms).add(received, sent);
    }
}

/// The counters of one session.
struct Counted {
    /// None for a user or realm that is not tracked on its own.
    user: Option<TrafficUser>,
    realm: Option<String>,
    received: [AtomicU64; KINDS],
    sent: [AtomicU64; KINDS],
}

fn count(counter: &AtomicU64, bytes: u64) {
    let before = counter.fetch_add(bytes, Ordering::Relaxed);
    if before.checked_add(bytes).is_none() {
        counter.store(u64::MAX, Ordering::Relaxed);
    }
}

/// The traffic of a router and its clones.
#[derive(Default)]
pub(super) struct Accounting(Mutex<Sessions>);

#[derive(Default)]
struct Sessions {
    next: u64,
    open: HashMap<u64, Arc<Counted>>,
    /// The traffic of sessions that have ended. Holds an entry for every tracked user and realm.
    ended: TrafficSnapshot,
}

/// Returns `key` if it has an entry in `tracked` or still gets one.
fn track<K: Clone + Eq + std::hash::Hash>(tracked: &mut HashMap<K, Traffic>, key: K) -> Option<K> {
    let full = tracked.len() >= MAX_TRACKED;
    match tracked.entry(key.clone()) {
        Entry::Vacant(_) if full => return None,
        entry => entry.or_default(),
    };
    Some(key)
}

impl Accounting {
    pub(super) fn join(self: &Arc<Self>, details: &SessionDetails) -> SessionTraffic {
        let user = TrafficUser::of(details);
        let mut sessions = self.0.lock().unwrap();
        let counted = Arc::new(Counted {
            user: track(&mut sessions.ended.users, user),
            realm: track(&mut sessions.ended.realms, details.realm.clone()),
            received: Default::default(),
            sent: Default::default(),
        });
        let id = sessions.next;
        sessions.next += 1;
        sessions.open.insert(id, counted.clone());
        SessionTraffic {
            id,
            counted,
            accounting: self.clone(),
            signaling: Mutex::default(),
            writing: Mutex::default(),
            quota: None,
        }
    }

    pub(super) fn snapshot(&self) -> TrafficSnapshot {
        let sessions = self.0.lock().unwrap();
        let mut snapshot = sessions.ended.clone();
        for session in sessions.open.values() {
            snapshot.add(session);
        }
        snapshot
    }
}

/// Counts the messages of one session. Dropping it keeps what it counted.
pub(super) struct SessionTraffic {
    id: u64,
    counted: Arc<Counted>,
    accounting: Arc<Accounting>,
    signaling: Mutex<Signaling>,
    /// What is being written. Only the writer uses it.
    writing: Mutex<Tally>,
    pub(super) quota: Option<Box<SessionQuota>>,
}

/// What the client asked for below `SIGNALING`. Replies and events do not name their URI.
#[derive(Default)]
struct Signaling {
    calls: HashSet<i64>,
    /// The latest call, if it is new in `calls`.
    new_call: Option<i64>,
    subscribes: HashSet<i64>,
    subscriptions: HashSet<i64>,
}

impl SessionTraffic {
    /// Count a message from the client, or one that could not be read. Fails if a quota refuses it.
    pub(super) fn received(&self, message: Option<&dyn Message>, size: usize) -> Result<(), quota::Exceeded> {
        let kind = message.map_or(Kind::Control, |message| self.received_kind(message));
        count(&self.counted.received[kind as usize], size as u64);
        self.quota.as_ref().map_or(Ok(()), |quota| quota.claim(kind, size))
    }

    fn received_kind(&self, message: &dyn Message) -> Kind {
        let any = message.as_any();
        if let Some(call) = any.downcast_ref::<Call>() {
            let signaling = call.procedure.starts_with(SIGNALING);
            if signaling {
                let mut tracked = self.signaling.lock().unwrap();
                tracked.new_call = tracked.calls.insert(call.request_id).then_some(call.request_id);
            }
            Kind::charged(signaling)
        } else if let Some(publish) = any.downcast_ref::<Publish>() {
            Kind::charged(publish.topic.starts_with(SIGNALING))
        } else if matches!(message.message_type(), Value::Int(8 | 70)) {
            Kind::Backend
        } else {
            if let Some(subscribe) = any.downcast_ref::<Subscribe>()
                && subscribe.topic.starts_with(SIGNALING)
            {
                self.signaling.lock().unwrap().subscribes.insert(subscribe.request_id);
            } else if let Some(unsubscribe) = any.downcast_ref::<Unsubscribe>() {
                let subscriptions = &mut self.signaling.lock().unwrap().subscriptions;
                subscriptions.remove(&unsubscribe.subscription_id);
            }
            Kind::Control
        }
    }

    /// Forget the latest signaling call, because nothing will answer it. If it was tracked before, the
    /// final reply to the earlier call is still queued and removes it.
    pub(super) fn call_ignored(&self) {
        let mut signaling = self.signaling.lock().unwrap();
        if let Some(call) = signaling.new_call.take() {
            signaling.calls.remove(&call);
        }
    }

    /// The kind of a message to the client. Call this in the order in which messages are sent.
    pub(super) fn sent_kind(&self, message: &dyn Message) -> Kind {
        let any = message.as_any();
        if let Some(event) = any.downcast_ref::<Event>() {
            let signaling = self.signaling.lock().unwrap();
            return Kind::charged(signaling.subscriptions.contains(&event.subscription_id));
        }
        if let Some(result) = any.downcast_ref::<Result_>() {
            let calls = &mut self.signaling.lock().unwrap().calls;
            return Kind::charged(match result.details.get("progress") {
                Some(Value::Bool(true)) => calls.contains(&result.request_id),
                _ => calls.remove(&result.request_id),
            });
        }
        if let Some(error) = any.downcast_ref::<ProtocolError>() {
            let mut signaling = self.signaling.lock().unwrap();
            match error.message_type {
                Value::Int(48) => return Kind::charged(signaling.calls.remove(&error.request_id)),
                Value::Int(32) => signaling.subscribes.remove(&error.request_id),
                _ => false,
            };
        } else if let Some(subscribed) = any.downcast_ref::<Subscribed>() {
            let mut signaling = self.signaling.lock().unwrap();
            if signaling.subscribes.remove(&subscribed.request_id) {
                signaling.subscriptions.insert(subscribed.subscription_id);
            }
        } else if message.message_type() == Value::Int(68) {
            return Kind::Backend;
        }
        Kind::Control
    }

    /// Add a message to the next write, which `written` counts once it has succeeded.
    pub(super) fn writing(&self, kind: Kind, size: usize) {
        self.writing.lock().unwrap()[kind as usize] += size as u64;
    }

    pub(super) fn written(&self) {
        let sent = std::mem::take(&mut *self.writing.lock().unwrap());
        for (counter, bytes) in self.counted.sent.iter().zip(sent) {
            if bytes > 0 {
                count(counter, bytes);
            }
        }
    }
}

impl Drop for SessionTraffic {
    fn drop(&mut self) {
        let mut sessions = self.accounting.0.lock().unwrap();
        sessions.open.remove(&self.id);
        sessions.ended.add(&self.counted);
    }
}

/// Counts the bytes of the streams of a call, on both connections they are relayed between.
#[cfg(feature = "rpc-streams")]
pub(crate) struct StreamTraffic {
    /// None for a session that is not counted.
    sessions: [Option<Arc<SessionTraffic>>; 2],
    /// The index of the caller in `sessions`.
    caller: usize,
}

#[cfg(feature = "rpc-streams")]
impl StreamTraffic {
    /// Returns None if neither session is counted.
    pub(super) fn new(sessions: [Option<Arc<SessionTraffic>>; 2], caller: usize) -> Option<Arc<Self>> {
        let counted = sessions.iter().any(Option::is_some);
        counted.then(|| Arc::new(Self { sessions, caller }))
    }

    /// Charge bytes to the caller's quotas, whichever way they go. Returns how many may pass.
    pub(crate) fn claim(&self, size: usize) -> usize {
        let quota = self.sessions[self.caller].as_ref().and_then(|s| s.quota.as_ref());
        quota.map_or(size, |quota| quota.claim_stream(size))
    }

    /// Count bytes that were read from one connection, by its index.
    pub(crate) fn received(&self, from: usize, size: usize) {
        if let Some(session) = &self.sessions[from] {
            count(&session.counted.received[self.kind(from) as usize], size as u64);
        }
    }

    /// Count bytes that were written to one connection, by its index.
    pub(crate) fn sent(&self, to: usize, size: usize) {
        if let Some(session) = &self.sessions[to] {
            count(&session.counted.sent[self.kind(to) as usize], size as u64);
        }
    }

    fn kind(&self, session: usize) -> Kind {
        if session == self.caller {
            Kind::Charged
        } else {
            Kind::Backend
        }
    }
}

#[cfg(test)]
#[path = "../../tests/internal/traffic.rs"]
mod tests;
