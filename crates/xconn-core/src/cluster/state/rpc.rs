use super::*;
use crate::cluster::READ_BUFFER;
use std::{sync::MutexGuard, time::Instant};
use tokio::sync::oneshot;
use wampproto::messages::{
    error::Error as ProtocolError, interrupt::Interrupt, invocation::Invocation, message::Message, payload::Payload,
    register::Register, types::Value, yield_::Yield,
};
use xconn_cluster::{
    batch::MAX_PINNED,
    registry::{Decision, GRANT_TTL},
    wire::{self, CancelMode},
};
type Grant = Result<(u64, u64), String>;
type Handle = Weak<RwLock<Realm>>;
/// Claims waiting for the owner's answer, by request.
pub(super) type Claims = HashMap<u64, oneshot::Sender<Grant>>;

/// One link's calls, with their own lock, so calls on different links never wait for each other.
pub(super) struct Lane {
    link: Link,
    calls: Mutex<Calls>,
}

impl Lane {
    pub(super) fn new(link: Link) -> Self {
        Self {
            link,
            calls: Mutex::default(),
        }
    }

    /// Interrupt the calls this node was running for the peer.
    pub(super) fn disconnect(&self, replies: &Replies) {
        let incoming = std::mem::take(&mut self.calls.lock().unwrap().incoming);
        for call in incoming.into_values() {
            let target = call.target;
            replies.remove((target.callee, target.invocation));
            if let Some(realm) = target.realm.upgrade() {
                realm
                    .read()
                    .unwrap()
                    .interrupt(target.callee, target.invocation, "killnowait");
            }
        }
    }
}

const REPLY_SHARDS: usize = 16;

/// The peer and link request each local invocation answers, split over several locks so callees
/// replying at once rarely wait for each other.
#[derive(Default)]
pub(super) struct Replies([Mutex<ReplyMap>; REPLY_SHARDS]);
/// (callee, invocation) to the lane and request the call came in on. Holding the lane, not the
/// node ID, keeps a reply from reaching a newer link to the same node.
type ReplyMap = HashMap<(i64, i64), (Arc<Lane>, u64)>;

impl Replies {
    fn shard(&self, (callee, invocation): (i64, i64)) -> MutexGuard<'_, ReplyMap> {
        let hash = (invocation as u64 ^ (callee as u64).rotate_left(32)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0[(hash >> 60) as usize % REPLY_SHARDS].lock().unwrap()
    }

    fn insert(&self, key: (i64, i64), target: (Arc<Lane>, u64)) {
        self.shard(key).insert(key, target);
    }

    fn get(&self, key: (i64, i64)) -> Option<(Arc<Lane>, u64)> {
        self.shard(key).get(&key).cloned()
    }

    fn remove(&self, key: (i64, i64)) {
        self.shard(key).remove(&key);
    }

    /// Remove and return the calls a callee was answering.
    fn take_callee(&self, callee: i64) -> Vec<(Arc<Lane>, u64)> {
        let mut taken = Vec::new();
        for shard in &self.0 {
            shard.lock().unwrap().retain(|&(id, _), target| {
                if id == callee {
                    taken.push(target.clone());
                }
                id != callee
            });
        }
        taken
    }
}

pub(crate) enum Update {
    Add(u64, u64, ClusterRegistration),
    Remove(u64, u64),
    Leave(u64),
    Revoke(u64),
}

impl Replication {
    pub(crate) fn bind(&self, name: &str, realm: &Arc<RwLock<Realm>>) {
        let mut guard = realm.write().unwrap();
        if let Some(cluster) = guard.cluster.as_mut() {
            cluster.handle = Arc::downgrade(realm);
        }
        let mut state = self.state.lock().unwrap();
        state.realms.retain(|_, r| r.strong_count() > 0);
        state.realms.insert(name.into(), Arc::downgrade(realm));
        let State { peers, registry, .. } = &mut *state;
        for (&node, remote) in peers.iter() {
            for (&(registration, callee), entry) in &remote.state.registrations {
                if entry.realm == name && registry.lookup(name, &entry.procedure, entry.matching) == Some(registration)
                {
                    guard.remote_change(node, Update::Add(registration, callee, entry.clone()));
                }
            }
        }
    }
}

fn option<'a>(opts: &'a HashMap<String, Value>, key: &str) -> &'a str {
    match opts.get(key) {
        Some(Value::Str(s)) => s,
        _ => "",
    }
}
fn flag(opts: &HashMap<String, Value>, key: &str) -> bool {
    opts.get(key) == Some(&Value::Bool(true))
}

impl LocalRealm {
    pub(crate) fn claim(&self, register: &Register) -> impl Future<Output = Grant> + use<> {
        let cluster = self.cluster.clone();
        let mut state = cluster.state.lock().unwrap();
        let owner = state.members.owner(&self.name, &register.procedure);
        state.next_claim += 1;
        let request = state.next_claim;
        let (tx, rx) = oneshot::channel();
        let policy = MatchPolicy::parse(option(&register.options, "match"));
        let invoke = InvocationPolicy::parse(option(&register.options, "invoke"));
        if let (Ok(policy), Ok(invoke)) = (policy, invoke) {
            let matching = matching(policy);
            let invoke = match invoke {
                InvocationPolicy::Single => Invoke::Single,
                InvocationPolicy::First => Invoke::First,
                InvocationPolicy::Last => Invoke::Last,
                InvocationPolicy::RoundRobin => Invoke::RoundRobin,
                InvocationPolicy::Random => Invoke::Random,
            };
            if owner == state.members.local() {
                let now = Instant::now();
                state.registry.expire(now);
                let decision =
                    state
                        .registry
                        .decide(owner, request, &self.name, &register.procedure, matching, invoke, now);
                let _ = tx.send(match decision {
                    Decision::Grant(id) => Ok((id, request)),
                    Decision::Deny(uri) => Err(uri.into()),
                });
            } else if let Some(remote) = state.peers.get_mut(&owner) {
                remote.claims.insert(request, tx);
                let _ = send(
                    &remote.link,
                    &Frame::Claim {
                        request,
                        realm: Inline(&self.name),
                        procedure: Inline(&register.procedure),
                        matching,
                        invoke,
                    },
                );
            }
        } else {
            let _ = tx.send(Err("wamp.error.invalid_argument".into()));
        }
        drop(state);
        async move {
            match tokio::time::timeout(GRANT_TTL, rx).await {
                Ok(Ok(grant)) => grant,
                _ => {
                    if let Some(remote) = cluster.state.lock().unwrap().peers.get_mut(&owner) {
                        remote.claims.remove(&request);
                    }
                    Err("wamp.error.unavailable".into())
                }
            }
        }
    }
}

#[derive(Clone)]
struct Target {
    realm: Handle,
    callee: i64,
    invocation: i64,
}
struct Incoming {
    target: Target,
    registration: i64,
    /// The caller accepts progressive results.
    receive_progress: bool,
    details: HashMap<String, Value>,
}
#[derive(Default)]
pub(super) struct Calls {
    outgoing: xconn_cluster::calls::Calls<Target>,
    requests: HashMap<(i64, i64), u64>,
    incoming: HashMap<u64, Incoming>,
}

impl Calls {
    fn finish(&mut self, request: u64, replies: &Replies) -> Option<Incoming> {
        let call = self.incoming.remove(&request)?;
        replies.remove((call.target.callee, call.target.invocation));
        Some(call)
    }
    fn end(&mut self, request: u64) -> Option<Target> {
        let target = self.outgoing.finish(request)?;
        self.requests.remove(&(target.callee, target.invocation));
        Some(target)
    }
}

impl Replication {
    /// Tell peers that the calls a leaving callee was answering are unavailable.
    pub(super) fn callee_gone(&self, id: i64) {
        for (lane, request) in self.replies.take_callee(id) {
            if lane.calls.lock().unwrap().incoming.remove(&request).is_some() {
                unavailable(&lane.link, request);
            }
        }
    }
}

fn unavailable(link: &Link, request: u64) {
    let _ = send(
        link,
        &Frame::Error {
            request,
            error: Inline("wamp.error.unavailable"),
            payload: wire::Payload::Empty,
        },
    );
}

/// The buffer holding an encoded payload, or an empty one.
pub(super) fn source(payload: &Payload) -> &Bytes {
    static EMPTY: Bytes = Bytes::new();
    payload.encoded_source().unwrap_or(&EMPTY)
}

pub(crate) fn encode<'a>(payload: &'a Payload, scratch: &'a mut Vec<u8>) -> Result<wire::Payload<'a>, Error> {
    if let (Some(serializer), Some(data)) = (payload.serializer(), payload.serialized()) {
        return Ok(wire::Payload::Serialized { serializer, data });
    }
    if let Some((codec, kwargs, data)) = payload.encoded_elements() {
        let codec = match codec {
            Codec::Json => wire::Codec::Json,
            Codec::Cbor => wire::Codec::Cbor,
            Codec::MsgPack => wire::Codec::MsgPack,
        };
        return Ok(wire::Payload::Encoded { codec, kwargs, data });
    }
    let (args, kwargs) = (payload.args()?, payload.kwargs()?);
    if args.is_none() && kwargs.is_none() {
        return Ok(wire::Payload::Empty);
    }
    *scratch = Codec::MsgPack.encode(&args.unwrap_or_default())?;
    if let Some(kw) = kwargs {
        scratch.extend(Codec::MsgPack.encode(kw)?);
    }
    Ok(wire::Payload::Encoded {
        codec: wire::Codec::MsgPack,
        kwargs: kwargs.is_some(),
        data: scratch,
    })
}
/// Payloads from peers are not checked again: the node that took them from a client checked them.
/// A payload stays a slice of the link's read buffer if it is at least a quarter of it; smaller
/// payloads are copied, so a slow local session cannot keep many read buffers alive.
pub(crate) fn decode(payload: wire::Payload<'_>, source: &Bytes) -> Result<Payload, Error> {
    Ok(match payload {
        wire::Payload::Empty => Payload::default(),
        wire::Payload::Serialized { serializer, data } => Payload::from_serializer(serializer, data.to_vec())?,
        wire::Payload::Encoded { codec, kwargs, data } => {
            let codec = match codec {
                wire::Codec::Json => Codec::Json,
                wire::Codec::Cbor => Codec::Cbor,
                wire::Codec::MsgPack => Codec::MsgPack,
            };
            // A chunk shares its read buffer's allocation, which is at least `READ_BUFFER`.
            let data = if data.len().saturating_mul(MAX_PINNED) >= source.len().max(READ_BUFFER) {
                source.slice_ref(data)
            } else {
                Bytes::copy_from_slice(data)
            };
            Payload::from_checked_elements(codec, kwargs, data)
        }
    })
}

impl LocalRealm {
    pub(crate) fn forward(&self, callee: i64, msg: &dyn Message) -> bool {
        let Some(node) = self.remote.get(&callee) else {
            return false;
        };
        let Some(lane) = self.cluster.lanes.read().unwrap().get(node).cloned() else {
            return false;
        };
        let realm = self.handle.clone();
        let mut calls = lane.calls.lock().unwrap();
        let rpc = &mut *calls;
        let mut scratch = Vec::new();
        if let Some(inv) = msg.as_any().downcast_ref::<Invocation>() {
            let Ok(payload) = encode(&inv.payload, &mut scratch) else {
                return false;
            };
            let progress = flag(&inv.details, "progress");
            let key = (callee, inv.request_id);
            let frame = if let Some(&request) = rpc.requests.get(&key) {
                let frame = Frame::CallMore {
                    request,
                    progress,
                    payload,
                };
                if send_from(&lane.link, &frame, source(&inv.payload)).is_err() {
                    rpc.end(request);
                    return false;
                }
                return true;
            } else {
                let request = rpc.outgoing.start(Target {
                    realm,
                    callee,
                    invocation: inv.request_id,
                });
                rpc.requests.insert(key, request);
                let procedure = match inv.details.get("procedure") {
                    Some(Value::Str(uri)) => Some(Inline(uri)),
                    _ => None,
                };
                let caller = match inv.details.get("caller") {
                    Some(Value::UInt(id)) => Some(*id),
                    _ => None,
                };
                Frame::Call(wire::Call {
                    request,
                    callee: (-callee) as u64,
                    registration: inv.registration_id as u64,
                    caller,
                    procedure,
                    receive_progress: flag(&inv.details, "receive_progress"),
                    progress,
                    payload,
                })
            };
            // A new call is offered: when the link is busy, only this call fails, and the caller is
            // told at once instead of every call on the link failing with it.
            if let Frame::Call(call) = &frame
                && let Err(err) = lane.link.offer(&frame, source(&inv.payload))
            {
                if err != SendError::Busy {
                    lane.link.close();
                }
                rpc.end(call.request);
                return false;
            }
        } else if let Some(cancel) = msg.as_any().downcast_ref::<Interrupt>() {
            if let Some(&request) = rpc.requests.get(&(callee, cancel.request_id)) {
                let mode = if option(&cancel.options, "mode") == "kill" {
                    CancelMode::Kill
                } else {
                    rpc.end(request);
                    CancelMode::KillNoWait
                };
                let _ = send(&lane.link, &Frame::Cancel { request, mode });
            }
        } else {
            return false;
        }
        true
    }

    pub(crate) fn reply(&self, callee: i64, msg: &dyn Message) -> Result<bool, Error> {
        let (id, progress, error, payload) = if let Some(reply) = msg.as_any().downcast_ref::<Yield>() {
            (reply.request_id, flag(&reply.options, "progress"), None, &reply.payload)
        } else if let Some(error) = msg.as_any().downcast_ref::<ProtocolError>()
            && error.message_type == Value::Int(68)
        {
            (error.request_id, false, Some(error.uri.as_str()), &error.payload)
        } else {
            return Ok(false);
        };
        let Some((lane, request)) = self.cluster.replies.get((callee, id)) else {
            return Ok(false);
        };
        // Encode first: a reply that cannot be encoded leaves the call open for `callee_gone`.
        let from = source(payload);
        let mut scratch = Vec::new();
        let payload = encode(payload, &mut scratch)?;
        {
            let mut calls = lane.calls.lock().unwrap();
            let Some(call) = calls.incoming.get(&request) else {
                // The link closed and its calls were interrupted.
                return Ok(true);
            };
            if progress && !call.receive_progress {
                return Err(Error::new("progressive result was not requested"));
            }
            if !progress {
                calls.finish(request, &self.cluster.replies);
            }
        }
        {
            let frame = match error {
                Some(uri) => Frame::Error {
                    request,
                    error: Inline(uri),
                    payload,
                },
                None => Frame::Result {
                    request,
                    progress,
                    payload,
                },
            };
            let _ = send_from(&lane.link, &frame, from);
        }
        Ok(true)
    }
}

/// Claims and new calls need the `State` lock; replies, continuations and cancels only lock the
/// link's calls.
pub(super) fn receive(cluster: &Replication, node: u16, frame: Frame<'_>, source: &Bytes) -> Result<(), Error> {
    let Some(lane) = cluster.lanes.read().unwrap().get(&node).cloned() else {
        return Ok(());
    };
    match frame {
        Frame::Claim { .. } | Frame::Grant { .. } | Frame::Deny { .. } | Frame::Call(_) => {
            receive_locked(cluster, &lane, node, frame, source)
        }
        frame => receive_reply(cluster, &lane, node, frame, source),
    }
}

fn receive_locked(
    cluster: &Replication,
    lane: &Arc<Lane>,
    node: u16,
    frame: Frame<'_>,
    source: &Bytes,
) -> Result<(), Error> {
    let mut state = cluster.state.lock().unwrap();
    let State {
        peers,
        registry,
        local,
        realms,
        ..
    } = &mut *state;
    let Some(remote) = peers.get_mut(&node) else {
        return Ok(());
    };
    let resolve = |sid| {
        remote
            .peer
            .strings()
            .resolve(sid)
            .map_err(|e| Error::new(e.to_string()))
    };
    match frame {
        Frame::Claim {
            request,
            realm,
            procedure,
            matching,
            invoke,
        } => {
            let now = Instant::now();
            registry.expire(now);
            let decision = registry.decide(
                node,
                request,
                resolve(realm)?,
                resolve(procedure)?,
                matching,
                invoke,
                now,
            );
            let answer = match decision {
                Decision::Grant(registration) => Frame::Grant { request, registration },
                Decision::Deny(uri) => Frame::Deny {
                    request,
                    error: Inline(uri),
                },
            };
            let _ = send(&remote.link, &answer);
        }
        Frame::Grant { request, registration } => {
            if let Some(tx) = remote.claims.remove(&request) {
                let _ = tx.send(Ok((registration, request)));
            }
        }
        Frame::Deny { request, error } => {
            if let Some(tx) = remote.claims.remove(&request) {
                let _ = tx.send(Err(resolve(error)?.into()));
            }
        }
        Frame::Call(call) => {
            let request = call.request;
            if lane.calls.lock().unwrap().incoming.contains_key(&request) {
                return Err(Error::new("duplicate cluster call"));
            }
            let Some(entry) = local.registrations.get(&(call.registration, call.callee)) else {
                unavailable(&lane.link, request);
                return Ok(());
            };
            let Some(realm) = realms.get(&entry.realm).and_then(Weak::upgrade) else {
                unavailable(&lane.link, request);
                return Ok(());
            };
            let mut details = HashMap::new();
            if let Some(sid) = call.procedure {
                details.insert("procedure".into(), Value::Str(resolve(sid)?.into()));
            }
            if call.receive_progress {
                details.insert("receive_progress".into(), Value::Bool(true));
            }
            if call.progress {
                details.insert("progress".into(), Value::Bool(true));
            }
            if let Some(caller) = call.caller {
                let Some(session) = remote.state.sessions.get(&caller).filter(|s| s.realm == entry.realm) else {
                    unavailable(&lane.link, request);
                    return Ok(());
                };
                details.insert("caller".into(), Value::UInt(caller));
                details.insert("caller_authid".into(), Value::Str(session.authid.clone()));
                details.insert("caller_authrole".into(), Value::Str(session.authrole.clone()));
                if let Some(key) = &session.pubkey {
                    details.insert("caller_pubkey".into(), Value::Str(key.clone()));
                }
            }
            let callee = call.callee as i64;
            let registration = call.registration as i64;
            let payload = match decode(call.payload, source) {
                Ok(payload) => payload,
                Err(err) => {
                    tracing::warn!("cluster: invalid call payload from node {node}: {err}");
                    unavailable(&lane.link, request);
                    return Ok(());
                }
            };
            drop(state);
            let guard = realm.read().unwrap();
            let invocation = guard.invocation_id(callee);
            let target = Target {
                realm: Arc::downgrade(&realm),
                callee,
                invocation,
            };
            // Unregistering needs the realm's write lock, so the callee cannot leave while this runs.
            if !guard.has_callee(registration, callee) {
                unavailable(&lane.link, request);
                return Ok(());
            }
            let saved = if call.progress { details.clone() } else { HashMap::new() };
            // Record where the reply goes before invoking: the callee may answer at once.
            cluster.replies.insert((callee, invocation), (lane.clone(), request));
            lane.calls.lock().unwrap().incoming.insert(
                request,
                Incoming {
                    target,
                    registration,
                    receive_progress: call.receive_progress,
                    details: saved,
                },
            );
            let invocation = Invocation {
                request_id: invocation,
                registration_id: registration,
                details,
                payload,
            };
            if !guard.invoke(callee, invocation) {
                lane.calls.lock().unwrap().finish(request, &cluster.replies);
                unavailable(&lane.link, request);
            }
        }
        _ => {}
    }
    Ok(())
}

fn receive_reply(cluster: &Replication, lane: &Lane, node: u16, frame: Frame<'_>, source: &Bytes) -> Result<(), Error> {
    match frame {
        Frame::CallMore {
            request,
            progress,
            payload,
        } => {
            let mut calls = lane.calls.lock().unwrap();
            let Some(call) = calls.incoming.get_mut(&request) else {
                return Ok(());
            };
            if !flag(&call.details, "progress") {
                return Err(Error::new("unexpected cluster call continuation"));
            }
            if !progress {
                call.details.remove("progress");
            }
            let target = call.target.clone();
            let payload = match decode(payload, source) {
                Ok(payload) => payload,
                Err(err) => {
                    tracing::warn!("cluster: invalid call payload from node {node}: {err}");
                    calls.finish(request, &cluster.replies);
                    unavailable(&lane.link, request);
                    return Ok(());
                }
            };
            let inv = Invocation {
                request_id: target.invocation,
                registration_id: call.registration,
                details: call.details.clone(),
                payload,
            };
            drop(calls);
            if let Some(realm) = target.realm.upgrade() {
                let guard = realm.read().unwrap();
                if !guard.invoke(target.callee, inv) {
                    lane.calls.lock().unwrap().finish(request, &cluster.replies);
                    unavailable(&lane.link, request);
                }
            }
        }
        Frame::Cancel { request, mode } => {
            let mut calls = lane.calls.lock().unwrap();
            let target = match mode {
                CancelMode::Kill => calls.incoming.get(&request).map(|c| c.target.clone()),
                CancelMode::KillNoWait => calls.finish(request, &cluster.replies).map(|c| c.target),
            };
            drop(calls);
            if let Some(target) = target
                && let Some(realm) = target.realm.upgrade()
            {
                realm.read().unwrap().interrupt(
                    target.callee,
                    target.invocation,
                    if mode == CancelMode::Kill { "kill" } else { "killnowait" },
                );
            }
        }
        Frame::Result {
            request,
            progress,
            payload,
        } => {
            let mut calls = lane.calls.lock().unwrap();
            let target = if progress {
                calls.outgoing.progress(request).cloned()
            } else {
                calls.end(request)
            };
            drop(calls);
            if let Some(target) = target
                && let Some(realm) = target.realm.upgrade()
            {
                let mut options = HashMap::new();
                if progress {
                    options.insert("progress".into(), Value::Bool(true));
                }
                let guard = realm.read().unwrap();
                // A bad reply fails its own call, never the link that carries the others.
                match decode(payload, source) {
                    Ok(payload) => {
                        let reply = Yield {
                            request_id: target.invocation,
                            options,
                            payload,
                        };
                        if let Err(err) = guard.remote_reply(target.callee, Box::new(reply)) {
                            tracing::debug!("cluster: result from node {node} refused: {err}");
                        }
                    }
                    Err(err) => {
                        tracing::warn!("cluster: invalid result payload from node {node}: {err}");
                        if !progress {
                            guard.remote_failed(target.callee, target.invocation);
                        }
                    }
                }
            }
        }
        Frame::Error {
            request,
            error,
            payload,
        } => {
            let target = lane.calls.lock().unwrap().end(request);
            let uri = match error {
                Inline(uri) => uri.to_owned(),
                handle => {
                    let state = cluster.state.lock().unwrap();
                    let Some(remote) = state.peers.get(&node) else {
                        return Ok(());
                    };
                    let uri = remote.peer.strings().resolve(handle);
                    uri.map_err(|e| Error::new(e.to_string()))?.to_owned()
                }
            };
            if let Some(target) = target
                && let Some(realm) = target.realm.upgrade()
            {
                let guard = realm.read().unwrap();
                match decode(payload, source) {
                    Ok(payload) => {
                        let error = ProtocolError {
                            message_type: Value::Int(68),
                            request_id: target.invocation,
                            options: HashMap::new(),
                            uri,
                            payload,
                        };
                        if let Err(err) = guard.remote_reply(target.callee, Box::new(error)) {
                            tracing::debug!("cluster: error from node {node} refused: {err}");
                        }
                    }
                    Err(err) => {
                        tracing::warn!("cluster: invalid error payload from node {node}: {err}");
                        guard.remote_failed(target.callee, target.invocation);
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shares(payload: &Payload, source: &Bytes) -> bool {
        let data = payload.encoded_source().unwrap();
        let range = source.as_ptr() as usize..source.as_ptr() as usize + source.len();
        range.contains(&(data.as_ptr() as usize))
    }

    #[test]
    fn decode_pins_only_payloads_large_for_the_read_buffer() {
        // A chunk split from a read buffer is short, but it keeps the whole buffer alive.
        let mut buf = bytes::BytesMut::with_capacity(READ_BUFFER);
        buf.resize(READ_BUFFER, 0x90);
        let small = buf.split_to(200).freeze();
        let data = &small[10..110];
        let payload = wire::Payload::Encoded {
            codec: wire::Codec::MsgPack,
            kwargs: false,
            data,
        };
        assert!(!shares(&decode(payload, &small).unwrap(), &small));

        let quarter = buf.split_to(READ_BUFFER / 4).freeze();
        let payload = wire::Payload::Encoded {
            codec: wire::Codec::MsgPack,
            kwargs: false,
            data: &quarter[..],
        };
        assert!(shares(&decode(payload, &quarter).unwrap(), &quarter));
    }
}
