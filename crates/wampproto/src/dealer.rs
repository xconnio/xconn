//! Sans-I/O RPC registration, dispatch, progress, and cancellation.
//!
//! Hosts must assign session IDs themselves. Both dealers use a fast hash
//! for session and invocation IDs and the standard hash for client request IDs.
use crate::messages::payload::Payload;
use crate::{
    idgen::SessionScopeIDGenerator,
    messages::{
        call::Call,
        cancel::Cancel,
        error::Error as ProtocolError,
        interrupt::Interrupt,
        invocation::Invocation,
        message::Message,
        register::Register,
        registered::Registered,
        result::Result_,
        schema::WireValue,
        types::{Error, Value},
        unregister::Unregister,
        unregistered::Unregistered,
        yield_::Yield,
    },
    routing::{self, LeftRoutes, MatchPolicy, RoutedMessage},
    types::SessionDetails,
};
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

type IdMap<V> = foldhash::HashMap<i64, V>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvocationPolicy {
    Single,
    First,
    Last,
    RoundRobin,
    Random,
}

impl InvocationPolicy {
    pub fn parse(s: &str) -> Result<Self, Error> {
        match s {
            "" | "single" => Ok(Self::Single),
            "first" => Ok(Self::First),
            "last" => Ok(Self::Last),
            "roundrobin" => Ok(Self::RoundRobin),
            "random" => Ok(Self::Random),
            _ => Err(Error::new("invalid invocation policy")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Registration {
    pub id: i64,
    pub procedure: String,
    pub match_policy: MatchPolicy,
    pub invocation_policy: InvocationPolicy,
    pub callees: Vec<i64>,
    next: Arc<AtomicUsize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelMode {
    Skip,
    Kill,
    KillNoWait,
}

#[derive(Clone, Debug)]
pub struct PendingInvocation {
    pub request_id: i64,
    pub caller_id: i64,
    pub callee_id: i64,
    pub registration_id: i64,
    pub progress: bool,
    pub receive_progress: bool,
    pub cancel_mode: Option<CancelMode>,
    procedure: Option<String>,
    // Position in this shard’s by_callee vector for constant-time removal.
    callee_index: usize,
}

#[derive(Default)]
struct CallerRequests {
    // Keep one (request, invocation) pair inline for sequential callers.
    first: Option<(i64, i64)>,
    overflow: HashMap<i64, i64>,
    highest: i64,
    progressive: bool,
}

impl CallerRequests {
    fn insert(&mut self, request: i64, invocation: i64) {
        if self.first.is_none() {
            self.first = Some((request, invocation));
        } else {
            self.overflow.insert(request, invocation);
        }
    }

    fn remove(&mut self, request: i64, invocation: i64) {
        if self.first == Some((request, invocation)) {
            self.first = None;
        } else {
            self.overflow.remove(&request);
        }
    }

    fn into_invocations(self) -> impl Iterator<Item = i64> {
        self.first
            .into_iter()
            .map(|(_, id)| id)
            .chain(self.overflow.into_values())
    }

    fn invocation(&self, request: i64) -> Option<i64> {
        if let Some((key, id)) = self.first
            && key == request
        {
            return Some(id);
        }
        self.overflow.get(&request).copied()
    }
}

#[derive(Default)]
struct Registry {
    sessions: IdMap<Arc<SessionDetails>>,
    by_session: IdMap<BTreeSet<i64>>,
    registrations: BTreeMap<i64, Registration>,
    /// Exact registrations by procedure, so most calls skip the scan in `matching`.
    exact: HashMap<String, i64>,
    ids: SessionScopeIDGenerator,
    disclose: bool,
}

#[derive(Default)]
struct Calls {
    // Zero selects the standalone dealer's existing session counter.
    next_invocation: i64,
    pending: IdMap<PendingInvocation>,
    by_callee: IdMap<Vec<i64>>,
    // Once a caller uses progressive input, older inactive IDs are continuations.
    // One watermark per session avoids unbounded or expiring call tombstones.
    caller_requests: IdMap<CallerRequests>,
}

#[derive(Default)]
pub struct Dealer {
    registry: Registry,
    calls: Calls,
}

impl Dealer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_session(&mut self, details: SessionDetails) -> Result<(), Error> {
        self.add_shared_session(Arc::new(details))
    }

    pub fn add_shared_session(&mut self, details: Arc<SessionDetails>) -> Result<(), Error> {
        self.registry.add_session(details)
    }

    /// Returns errors and interrupts for affected peers.
    pub fn remove_session(&mut self, session: i64) -> Result<Vec<RoutedMessage>, Error> {
        self.registry.remove_session(session)?;
        self.calls.remove_session(&self.registry, session)
    }

    pub fn has_procedure(&self, procedure: &str) -> bool {
        self.registry.registrations.values().any(|r| r.procedure == procedure)
    }

    pub fn auto_disclose_caller(&mut self, disclose: bool) {
        self.registry.disclose = disclose;
    }

    pub fn registrations(&self) -> impl Iterator<Item = &Registration> {
        self.registry.registrations.values()
    }

    pub fn pending_invocations(&self) -> impl Iterator<Item = (&i64, &PendingInvocation)> {
        self.calls.pending.iter()
    }

    pub fn receive_message(&mut self, session: i64, message: Box<dyn Message>) -> Result<Option<RoutedMessage>, Error> {
        if matches!(message.message_type(), Value::Int(64 | 66)) {
            return self.registry.registration(session, message).map(Some);
        }
        self.calls.receive_message(&self.registry, session, message, &|_| true)
    }

    pub fn receive_cancel(&mut self, session: i64, cancel: &Cancel) -> Result<Vec<RoutedMessage>, Error> {
        self.calls.receive_cancel(&self.registry, session, cancel)
    }

    /// Returns true while the caller has an outstanding request with this ID.
    pub fn has_call(&self, session: i64, request_id: i64) -> bool {
        self.calls.has_call(session, request_id)
    }

    /// Cancels the request if it has not already ended.
    pub fn receive_timeout(&mut self, session: i64, request_id: i64) -> Result<Vec<RoutedMessage>, Error> {
        self.calls.receive_timeout(&self.registry, session, request_id)
    }
}

// A caller and all of its outstanding requests belong to one shard. The low
// bits of the invocation ID let replies find it without a shared lookup.
const SHARDS: usize = 16;

/// Dealer for hosts that process calls concurrently within a realm.
pub struct ConcurrentDealer {
    registry: Registry,
    shards: [Mutex<Calls>; SHARDS],
}

impl ConcurrentDealer {
    pub fn new(disclose: bool) -> Self {
        Self {
            registry: Registry {
                disclose,
                ..Registry::default()
            },
            shards: std::array::from_fn(|i| {
                Mutex::new(Calls {
                    next_invocation: if i == 0 { SHARDS as i64 } else { i as i64 },
                    ..Calls::default()
                })
            }),
        }
    }

    fn shard(&self, key: i64) -> &Mutex<Calls> {
        &self.shards[key as usize % SHARDS]
    }

    pub fn add_session(&mut self, details: SessionDetails) -> Result<(), Error> {
        self.add_shared_session(Arc::new(details))
    }

    pub fn add_shared_session(&mut self, details: Arc<SessionDetails>) -> Result<(), Error> {
        self.registry.add_session(details)
    }

    /// Returns errors and interrupts for affected peers, and the registrations the session left.
    pub fn remove_session(&mut self, session: i64) -> Result<(Vec<RoutedMessage>, LeftRoutes), Error> {
        let left = self.registry.remove_session(session)?;
        let mut out = Vec::new();
        for calls in &mut self.shards {
            out.extend(calls.get_mut().unwrap().remove_session(&self.registry, session)?);
        }
        Ok((out, left))
    }

    pub fn registrations(&self) -> impl Iterator<Item = &Registration> {
        self.registry.registrations.values()
    }

    pub fn find_registration(&self, id: i64) -> Option<&Registration> {
        self.registry.registrations.get(&id)
    }

    /// Whether a call to `procedure` is routed to a callee.
    pub fn has_callee(&self, procedure: &str) -> bool {
        self.registrations()
            .any(|r| r.match_policy.matches(&r.procedure, procedure))
    }

    /// The number of invocations that wait for a callee's reply.
    pub fn pending_invocations(&self) -> usize {
        self.shards
            .iter()
            .map(|calls| calls.lock().unwrap().pending.len())
            .sum()
    }

    /// Handles REGISTER and UNREGISTER while the host holds exclusive access.
    pub fn registration(&mut self, session: i64, message: Box<dyn Message>) -> Result<RoutedMessage, Error> {
        self.registry.registration(session, message)
    }

    /// Routes CALL, YIELD and invocation ERROR messages.
    pub fn receive_message(&self, session: i64, message: Box<dyn Message>) -> Result<Option<RoutedMessage>, Error> {
        self.receive_message_with(session, message, &|_| true)
    }

    /// Routes messages as `receive_message` does, but sends a new call to the first callee of a
    /// shared registration that is `ready`, in the order of its invocation policy. If no callee is
    /// ready, the call goes to the callee the policy picks.
    pub fn receive_message_with(
        &self,
        session: i64,
        message: Box<dyn Message>,
        ready: &dyn Fn(i64) -> bool,
    ) -> Result<Option<RoutedMessage>, Error> {
        let key = if let Some(reply) = message.as_any().downcast_ref::<Yield>() {
            reply.request_id
        } else if let Some(error) = message.as_any().downcast_ref::<ProtocolError>() {
            error.request_id
        } else {
            session
        };
        self.shard(key)
            .lock()
            .unwrap()
            .receive_message(&self.registry, session, message, ready)
    }

    /// Routes `call` to the registration `id`, whichever registration its procedure matches.
    pub fn call_registration(&self, session: i64, id: i64, call: Call) -> Result<Option<RoutedMessage>, Error> {
        if !self.registry.sessions.contains_key(&session) {
            return Err(Error::new("dealer: unknown session"));
        }
        self.shard(session)
            .lock()
            .unwrap()
            .receive_call(&self.registry, session, call, Some(id), &|_| true)
    }

    /// Ends the call without waiting for its callee's reply, and returns the callee's interrupt.
    /// Returns None if the call has already ended.
    pub fn abandon_call(&self, session: i64, request_id: i64) -> Result<Option<RoutedMessage>, Error> {
        self.shard(session).lock().unwrap().abandon(session, request_id)
    }

    pub fn receive_cancel(&self, session: i64, cancel: &Cancel) -> Result<Vec<RoutedMessage>, Error> {
        self.shard(session)
            .lock()
            .unwrap()
            .receive_cancel(&self.registry, session, cancel)
    }

    /// Returns true while the caller has an outstanding request with this ID.
    pub fn has_call(&self, session: i64, request_id: i64) -> bool {
        self.shard(session).lock().unwrap().has_call(session, request_id)
    }

    /// Cancels the request if it has not already ended.
    pub fn receive_timeout(&self, session: i64, request_id: i64) -> Result<Vec<RoutedMessage>, Error> {
        self.shard(session)
            .lock()
            .unwrap()
            .receive_timeout(&self.registry, session, request_id)
    }
}

impl Registry {
    fn add_session(&mut self, details: Arc<SessionDetails>) -> Result<(), Error> {
        if self.sessions.contains_key(&details.id) {
            return Err(Error::new("dealer: session already exists"));
        };
        self.sessions.insert(details.id, details);
        Ok(())
    }

    /// Returns the registrations the session left.
    fn remove_session(&mut self, session: i64) -> Result<LeftRoutes, Error> {
        if self.sessions.remove(&session).is_none() {
            return Err(Error::new("dealer: unknown session"));
        }

        let routes = self.by_session.remove(&session).unwrap_or_default();
        let mut left = Vec::with_capacity(routes.len());
        for route in routes {
            left.push((route, self.remove_callee(session, route)));
        }
        Ok(left)
    }

    fn remove_callee(&mut self, session: i64, id: i64) -> usize {
        let r = self.registrations.get_mut(&id).unwrap();
        r.callees.retain(|callee| *callee != session);
        r.next.store(0, Ordering::Relaxed);
        let remaining = r.callees.len();
        if remaining == 0 {
            if r.match_policy == MatchPolicy::Exact {
                self.exact.remove(&r.procedure);
            }
            self.registrations.remove(&id);
        }
        remaining
    }

    fn matching(&self, procedure: &str) -> Option<i64> {
        if let Some(id) = self.exact.get(procedure) {
            return Some(*id);
        }
        self.registrations
            .values()
            .filter(|r| r.match_policy.matches(&r.procedure, procedure))
            .min_by_key(|r| match r.match_policy {
                MatchPolicy::Exact => (0, 0, r.id),
                MatchPolicy::Prefix => (1, usize::MAX - r.procedure.len(), r.id),
                MatchPolicy::Wildcard => (2, 0, r.id),
            })
            .map(|r| r.id)
    }

    fn registration(&mut self, session: i64, message: Box<dyn Message>) -> Result<RoutedMessage, Error> {
        if !self.sessions.contains_key(&session) {
            return Err(Error::new("dealer: unknown session"));
        }
        if let Some(register) = message.as_any().downcast_ref::<Register>() {
            return self.receive_register(session, register);
        }
        if let Some(unregister) = message.as_any().downcast_ref::<Unregister>() {
            return self.receive_unregister(session, unregister);
        }
        Err(Error::new("dealer: unexpected message"))
    }

    fn receive_register(&mut self, session: i64, register: &Register) -> Result<RoutedMessage, Error> {
        let (request, procedure, opts) = (register.request_id, &register.procedure, &register.options);
        let Ok(policy) = InvocationPolicy::parse(routing::option(opts, "invoke", "single")) else {
            return routing::error(session, 64, request, "wamp.error.invalid_argument");
        };
        let Ok(matching) = MatchPolicy::parse(routing::option(opts, "match", "exact")) else {
            return routing::error(session, 64, request, "wamp.error.invalid_argument");
        };
        let existing = if matching == MatchPolicy::Exact {
            self.exact.get(procedure).copied()
        } else {
            self.registrations
                .values()
                .find(|r| &r.procedure == procedure && r.match_policy == matching)
                .map(|r| r.id)
        };
        let id = existing.unwrap_or_else(|| self.ids.next_id());

        if let Some(r) = self.registrations.get_mut(&id) {
            if r.invocation_policy == InvocationPolicy::Single
                || r.invocation_policy != policy
                || r.callees.contains(&session)
            {
                return routing::error(session, 64, request, "wamp.error.procedure_already_exists");
            };
            // Preserve the next callee when the round-robin group grows.
            r.next
                .store(r.next.load(Ordering::Relaxed) % r.callees.len(), Ordering::Relaxed);
            r.callees.push(session);
        } else {
            if matching == MatchPolicy::Exact {
                self.exact.insert(procedure.clone(), id);
            }
            self.registrations.insert(
                id,
                Registration {
                    id,
                    procedure: procedure.clone(),
                    match_policy: matching,
                    invocation_policy: policy,
                    callees: vec![session],
                    next: Arc::default(),
                },
            );
        }

        self.by_session.entry(session).or_default().insert(id);
        Ok(RoutedMessage::new(
            session,
            Box::new(Registered {
                request_id: request,
                registration_id: id,
            }),
        ))
    }

    fn receive_unregister(&mut self, session: i64, unregister: &Unregister) -> Result<RoutedMessage, Error> {
        let (request, id) = (unregister.request_id, unregister.registration_id);
        if !self
            .by_session
            .get_mut(&session)
            .is_some_and(|routes| routes.remove(&id))
        {
            return routing::error(session, 66, request, "wamp.error.no_such_registration");
        }
        self.remove_callee(session, id);

        Ok(RoutedMessage::new(
            session,
            Box::new(Unregistered { request_id: request }),
        ))
    }

    /// Static peers are told which serializer encoded a static payload.
    fn declare_serializer(&self, recipient: i64, payload: &Payload, details: &mut HashMap<String, Value>) {
        if let Some(id) = payload.serializer()
            && self.sessions[&recipient].static_serializer
        {
            details.insert("x_payload_serializer".into(), Value::Int(i64::from(id)));
        }
    }
}

impl Calls {
    fn remove_session(&mut self, registry: &Registry, session: i64) -> Result<Vec<RoutedMessage>, Error> {
        let caller = self.caller_requests.remove(&session).unwrap_or_default();
        let incoming = self.by_callee.remove(&session).unwrap_or_default();
        let mut out = Vec::new();

        for id in caller.into_invocations().chain(incoming) {
            // A self-call appears in both indexes.
            let Some(p) = self.finish(id) else {
                continue;
            };

            if p.caller_id == session && registry.sessions.contains_key(&p.callee_id) {
                out.push(self.interrupt(id, p.callee_id, "killnowait")?);
            } else if p.callee_id == session && registry.sessions.contains_key(&p.caller_id) {
                out.push(routing::error(p.caller_id, 48, p.request_id, "wamp.error.canceled")?);
            }
        }

        Ok(out)
    }

    fn finish(&mut self, id: i64) -> Option<PendingInvocation> {
        let p = self.pending.remove(&id)?;
        if let Some(caller) = self.caller_requests.get_mut(&p.caller_id) {
            caller.remove(p.request_id, id);
        }
        if let Some(incoming) = self.by_callee.get_mut(&p.callee_id) {
            incoming.swap_remove(p.callee_index);
            if let Some(moved) = incoming.get(p.callee_index) {
                self.pending.get_mut(moved).unwrap().callee_index = p.callee_index;
            }
        }

        Some(p)
    }

    fn call_id(&self, session: i64, request: i64) -> Option<i64> {
        self.caller_requests.get(&session)?.invocation(request)
    }

    fn abandon(&mut self, session: i64, request_id: i64) -> Result<Option<RoutedMessage>, Error> {
        let Some(id) = self.call_id(session, request_id) else {
            return Ok(None);
        };
        self.finish(id)
            .map(|p| self.interrupt(id, p.callee_id, "killnowait"))
            .transpose()
    }

    fn interrupt(&self, id: i64, callee: i64, mode: &str) -> Result<RoutedMessage, Error> {
        Ok(RoutedMessage::new(
            callee,
            Box::new(Interrupt {
                request_id: id,
                options: HashMap::from([
                    ("mode".into(), Value::Str(mode.into())),
                    ("reason".into(), Value::Str("wamp.error.canceled".into())),
                ]),
            }),
        ))
    }

    fn receive_message(
        &mut self,
        registry: &Registry,
        session: i64,
        message: Box<dyn Message>,
        ready: &dyn Fn(i64) -> bool,
    ) -> Result<Option<RoutedMessage>, Error> {
        if !registry.sessions.contains_key(&session) {
            return Err(Error::new("dealer: unknown session"));
        }

        let message = match message.into_any().downcast::<Call>() {
            Ok(call) => return self.receive_call(registry, session, *call, None, ready),
            Err(message) => message,
        };
        let message = match message.downcast::<Yield>() {
            Ok(reply) => {
                let progress = routing::flag(&reply.options, "progress");
                let Yield {
                    request_id, payload, ..
                } = *reply;
                return self.receive_reply(registry, session, request_id, progress, None, payload);
            }
            Err(message) => message,
        };

        match message.downcast::<ProtocolError>() {
            Ok(error) => {
                if error.message_type.integer() != Some(68) {
                    return Err(Error::new("dealer: expected invocation error"));
                }

                let ProtocolError {
                    request_id,
                    options,
                    uri,
                    payload,
                    ..
                } = *error;
                self.receive_reply(registry, session, request_id, false, Some((options, uri)), payload)
            }
            Err(_) => Err(Error::new("dealer: unexpected message")),
        }
    }

    fn receive_call(
        &mut self,
        registry: &Registry,
        session: i64,
        mut call: Call,
        target: Option<i64>,
        ready: &dyn Fn(i64) -> bool,
    ) -> Result<Option<RoutedMessage>, Error> {
        let (request, procedure, opts) = (call.request_id, call.procedure.as_str(), &call.options);
        let progress = routing::flag(opts, "progress");
        let caller = self.caller_requests.entry(session).or_default();
        let (invocation, p) = if let Some(id) = caller.invocation(request) {
            let p = self.pending.get_mut(&id).unwrap();

            if !p.progress || p.procedure.as_deref() != Some(procedure) || p.cancel_mode.is_some() {
                return routing::error(session, 48, request, "wamp.error.invalid_argument").map(Some);
            }

            p.progress = progress;
            (id, p)
        } else {
            if caller.progressive && request <= caller.highest {
                return Ok(None);
            }
            caller.highest = caller.highest.max(request);
            caller.progressive |= progress;

            let Some(r) = target
                .or_else(|| registry.matching(procedure))
                .and_then(|id| registry.registrations.get(&id))
            else {
                return routing::error(session, 48, request, "wamp.error.no_such_procedure").map(Some);
            };
            let index = match r.invocation_policy {
                InvocationPolicy::Single | InvocationPolicy::First => 0,
                InvocationPolicy::Last => r.callees.len() - 1,
                InvocationPolicy::RoundRobin => r.next.fetch_add(1, Ordering::Relaxed) % r.callees.len(),
                InvocationPolicy::Random => random_index(r.callees.len())?,
            };
            // Try the other callees in policy order: backward from the last, forward otherwise.
            let len = r.callees.len();
            let step = if r.invocation_policy == InvocationPolicy::Last {
                len - 1
            } else {
                1
            };
            let callee = if len == 1 {
                r.callees[0]
            } else {
                (0..len)
                    .map(|k| r.callees[(index + k * step) % len])
                    .find(|&callee| ready(callee))
                    .unwrap_or(r.callees[index])
            };
            let invocation = if self.next_invocation == 0 {
                registry.ids.next_id()
            } else {
                let id = self.next_invocation;
                self.next_invocation += SHARDS as i64;
                if self.next_invocation > crate::idgen::ID_MAX {
                    self.next_invocation -= crate::idgen::ID_MAX;
                }
                id
            };
            let incoming = self.by_callee.entry(callee).or_default();
            let p = PendingInvocation {
                callee_index: incoming.len(),
                request_id: request,
                caller_id: session,
                callee_id: callee,
                registration_id: r.id,
                progress,
                receive_progress: routing::flag(opts, "receive_progress"),
                cancel_mode: None,
                procedure: progress.then(|| procedure.to_owned()),
            };
            caller.insert(request, invocation);
            incoming.push(invocation);
            let p = self.pending.entry(invocation).insert_entry(p).into_mut();
            (invocation, p)
        };
        let mut details = HashMap::new();

        if p.receive_progress {
            details.insert("receive_progress".into(), Value::Bool(true));
        }

        if progress {
            details.insert("progress".into(), Value::Bool(true));
        }

        let reg = registry.registrations.get(&p.registration_id);

        if registry.disclose || reg.is_some_and(|r| r.match_policy != MatchPolicy::Exact) {
            details.insert("procedure".into(), Value::Str(procedure.into()));
        }

        if registry.disclose || routing::flag(opts, "disclose_me") {
            let caller = &registry.sessions[&session];
            details.insert("caller".into(), Value::UInt(session as u64));
            details.insert("caller_authid".into(), Value::Str(caller.authid.clone()));
            details.insert("caller_authrole".into(), Value::Str(caller.auth_role.clone()));
            if let ("cryptosign", Some(Value::Str(key))) =
                (caller.auth_method.as_str(), caller.auth_extra.get("pubkey"))
            {
                details.insert("caller_pubkey".into(), Value::Str(key.clone()));
            }
        }

        // Only the router's own and in-process sessions may say whom they call for.
        if matches!(registry.sessions[&session].auth_method.as_str(), "internal" | "router")
            && let Some(forward_for @ Value::List(_)) = call.options.remove("forward_for")
        {
            details.insert("forward_for".into(), forward_for);
        }

        registry.declare_serializer(p.callee_id, &call.payload, &mut details);
        let invocation = Box::new(Invocation {
            request_id: invocation,
            registration_id: p.registration_id,
            details,
            payload: call.payload,
        });
        Ok(Some(RoutedMessage::new(p.callee_id, invocation)))
    }

    /// A callee's YIELD, or its ERROR details and URI when `error` is set.
    fn receive_reply(
        &mut self,
        registry: &Registry,
        session: i64,
        request: i64,
        progress: bool,
        error: Option<(HashMap<String, Value>, String)>,
        payload: Payload,
    ) -> Result<Option<RoutedMessage>, Error> {
        // Replies can race with caller departure or cancellation. The
        // invocation is already finished; discard its late response.
        let Some(p) = self.pending.get(&request) else {
            return Ok(None);
        };

        if p.callee_id != session {
            return Err(Error::new("dealer: invocation belongs to another callee"));
        }

        let (caller_id, request_id) = (p.caller_id, p.request_id);
        if p.cancel_mode == Some(CancelMode::Kill) {
            self.finish(request);
            return routing::error(caller_id, 48, request_id, "wamp.error.canceled").map(Some);
        }

        if progress && !p.receive_progress {
            return Err(Error::new("dealer: progressive result was not requested"));
        }

        let result: Box<dyn Message> = if let Some((details, uri)) = error {
            Box::new(ProtocolError {
                message_type: Value::Int(48),
                request_id,
                options: details,
                uri,
                payload,
            })
        } else {
            let mut details = HashMap::new();

            if progress {
                details.insert("progress".into(), Value::Bool(true));
            }

            registry.declare_serializer(caller_id, &payload, &mut details);
            Box::new(Result_ {
                request_id,
                details,
                payload,
            })
        };

        if !progress {
            self.finish(request);
        }

        Ok(Some(RoutedMessage::new(caller_id, result)))
    }

    fn receive_cancel(
        &mut self,
        registry: &Registry,
        session: i64,
        cancel: &Cancel,
    ) -> Result<Vec<RoutedMessage>, Error> {
        if !registry.sessions.contains_key(&session) {
            return Err(Error::new("dealer: unknown session"));
        }

        let (mode, name) = match routing::option(&cancel.options, "mode", "killnowait") {
            "skip" => (CancelMode::Skip, "skip"),
            "kill" => (CancelMode::Kill, "kill"),
            "" | "killnowait" => (CancelMode::KillNoWait, "killnowait"),
            _ => {
                return Ok(vec![routing::error(
                    session,
                    48,
                    cancel.request_id,
                    "wamp.error.invalid_argument",
                )?]);
            }
        };
        let Some(id) = self.call_id(session, cancel.request_id) else {
            return Ok(vec![routing::error(
                session,
                48,
                cancel.request_id,
                "wamp.error.invalid_argument",
            )?]);
        };
        let p = self.pending.get_mut(&id).unwrap();

        if p.cancel_mode.is_some() {
            return Ok(vec![]);
        }

        p.cancel_mode = Some(mode);
        let callee = p.callee_id;
        let mut out = Vec::new();

        if mode != CancelMode::Skip {
            out.push(self.interrupt(id, callee, name)?);
        }

        if mode != CancelMode::Kill {
            out.push(routing::error(session, 48, cancel.request_id, "wamp.error.canceled")?);
            // The caller's request is complete. A late reply from the callee finds no invocation
            // and is discarded.
            self.finish(id);
        }

        Ok(out)
    }

    /// Returns true if call `request_id` of `session` is still pending.
    fn has_call(&self, session: i64, request_id: i64) -> bool {
        self.call_id(session, request_id).is_some()
    }

    /// Ends call `request_id` of `session` because its timeout expired: interrupts the callee and
    /// returns `wamp.error.canceled` to the caller. Returns no messages if the call has already
    /// ended.
    fn receive_timeout(
        &mut self,
        registry: &Registry,
        session: i64,
        request_id: i64,
    ) -> Result<Vec<RoutedMessage>, Error> {
        let Some(id) = self.call_id(session, request_id) else {
            return Ok(vec![]);
        };
        // A call canceled with mode `kill` waits for its callee; the timeout ends it regardless,
        // and the callee's late reply is then discarded.
        if self.pending.get(&id).is_some_and(|p| p.cancel_mode.is_some()) {
            self.finish(id);
            return Ok(vec![routing::error(session, 48, request_id, "wamp.error.canceled")?]);
        }
        self.receive_cancel(
            registry,
            session,
            &Cancel {
                request_id,
                options: HashMap::new(),
            },
        )
    }
}

fn random_index(length: usize) -> Result<usize, Error> {
    if length == 1 {
        return Ok(0);
    }

    // Keep this non-cryptographic generator local to callee selection.
    thread_local! {
        static RNG: RefCell<Option<SmallRng>> = const { RefCell::new(None) };
    }
    RNG.with_borrow_mut(|slot| {
        let rng = match slot {
            Some(rng) => rng,
            None => {
                let seed = getrandom::u64().map_err(|e| Error::new(format!("failed to select callee: {e}")))?;
                slot.insert(SmallRng::seed_from_u64(seed))
            }
        };
        Ok(rng.random_range(0..length))
    })
}
