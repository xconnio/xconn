use super::*;
use std::{sync::MutexGuard, time::Instant};
use tokio::sync::oneshot;
use wampproto::messages::{
    error::Error as ProtocolError, interrupt::Interrupt, invocation::Invocation, message::Message, payload::Payload,
    register::Register, types::Value, yield_::Yield,
};
use xconn_cluster::{
    registry::{Decision, GRANT_TTL},
    wire::{self, CancelMode},
};
type Grant = Result<(u64, u64), String>;
type Handle = Weak<RwLock<Realm>>;

pub(crate) enum Update {
    Add(u64, u64, ClusterRegistration),
    Remove(u64, u64),
    Leave(u64),
    Revoke(u64),
}

impl Replication {
    pub(crate) fn bind(&self, name: &str, realm: &Arc<RwLock<Realm>>) {
        let mut guard = realm.write().unwrap();
        let mut state = self.0.lock().unwrap();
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
        let mut state = cluster.0.lock().unwrap();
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
                remote.rpc.claims.insert(request, tx);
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
                    if let Some(remote) = cluster.0.lock().unwrap().peers.get_mut(&owner) {
                        remote.rpc.claims.remove(&request);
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
    claims: HashMap<u64, oneshot::Sender<Grant>>,
    outgoing: xconn_cluster::calls::Calls<Target>,
    requests: HashMap<(i64, i64), u64>,
    incoming: HashMap<u64, Incoming>,
    replies: HashMap<(i64, i64), u64>,
}

impl Calls {
    pub(super) fn disconnect(self) {
        for incoming in self.incoming.into_values() {
            let target = incoming.target;
            if let Some(realm) = target.realm.upgrade() {
                realm
                    .read()
                    .unwrap()
                    .interrupt(target.callee, target.invocation, "killnowait");
            }
        }
    }
    fn finish(&mut self, request: u64) -> Option<Incoming> {
        let call = self.incoming.remove(&request)?;
        self.replies.remove(&(call.target.callee, call.target.invocation));
        Some(call)
    }
    fn end(&mut self, request: u64) -> Option<Target> {
        let target = self.outgoing.finish(request)?;
        self.requests.remove(&(target.callee, target.invocation));
        Some(target)
    }
}

impl State {
    pub(super) fn callee_gone(&mut self, id: i64) {
        for peer in self.peers.values_mut() {
            let requests: Vec<_> = peer
                .rpc
                .replies
                .iter()
                .filter_map(|(&(callee, _), &request)| (id == callee).then_some(request))
                .collect();
            for request in requests {
                peer.rpc.finish(request);
                unavailable(&peer.link, request);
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
pub(crate) fn decode(payload: wire::Payload<'_>) -> Result<Payload, Error> {
    Ok(match payload {
        wire::Payload::Empty => Payload::default(),
        wire::Payload::Serialized { serializer, data } => Payload::from_serializer(serializer, data.to_vec())?,
        wire::Payload::Encoded { codec, kwargs, data } => {
            let codec = match codec {
                wire::Codec::Json => Codec::Json,
                wire::Codec::Cbor => Codec::Cbor,
                wire::Codec::MsgPack => Codec::MsgPack,
            };
            Payload::from_elements(codec, kwargs, data)?
        }
    })
}

impl LocalRealm {
    pub(crate) fn forward(&self, callee: i64, msg: &dyn Message) -> bool {
        let Some(node) = self.remote.get(&callee) else {
            return false;
        };
        let mut state = self.cluster.0.lock().unwrap();
        let Some(realm) = state.realms.get(&self.name).cloned() else {
            return false;
        };
        let Some(remote) = state.peers.get_mut(node) else {
            return false;
        };
        let rpc = &mut remote.rpc;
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
                if send(&remote.link, &frame).is_err() {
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
                && let Err(err) = remote.link.offer(&frame, &Bytes::new())
            {
                if err != SendError::Busy {
                    remote.link.close();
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
                let _ = send(&remote.link, &Frame::Cancel { request, mode });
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
        let mut state = self.cluster.0.lock().unwrap();
        for remote in state.peers.values_mut() {
            let Some(&request) = remote.rpc.replies.get(&(callee, id)) else {
                continue;
            };
            if progress
                && remote
                    .rpc
                    .incoming
                    .get(&request)
                    .is_some_and(|call| !call.receive_progress)
            {
                return Err(Error::new("progressive result was not requested"));
            }
            let mut scratch = Vec::new();
            let payload = encode(payload, &mut scratch)?;
            if !progress {
                remote.rpc.finish(request);
            }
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
            let _ = send(&remote.link, &frame);
            return Ok(true);
        }
        Ok(false)
    }
}

pub(super) fn receive(mut state: MutexGuard<'_, State>, node: u16, frame: Frame<'_>) -> Result<(), Error> {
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
    let rpc = &mut remote.rpc;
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
            if let Some(tx) = rpc.claims.remove(&request) {
                let _ = tx.send(Ok((registration, request)));
            }
        }
        Frame::Deny { request, error } => {
            if let Some(tx) = rpc.claims.remove(&request) {
                let _ = tx.send(Err(resolve(error)?.into()));
            }
        }
        Frame::Call(call) => {
            let request = call.request;
            if rpc.incoming.contains_key(&request) {
                return Err(Error::new("duplicate cluster call"));
            }
            let Some(entry) = local.registrations.get(&(call.registration, call.callee)) else {
                unavailable(&remote.link, request);
                return Ok(());
            };
            let Some(realm) = realms.get(&entry.realm).and_then(Weak::upgrade) else {
                unavailable(&remote.link, request);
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
                    unavailable(&remote.link, request);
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
            let payload = match decode(call.payload) {
                Ok(payload) => payload,
                Err(err) => {
                    tracing::warn!("cluster: invalid call payload from node {node}: {err}");
                    unavailable(&remote.link, request);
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
            let mut state = guard.cluster.as_ref().unwrap().cluster.0.lock().unwrap();
            let active = state
                .local
                .registrations
                .contains_key(&(call.registration, call.callee));
            let Some(remote) = state.peers.get_mut(&node) else {
                return Ok(());
            };
            if !active {
                unavailable(&remote.link, request);
                return Ok(());
            }
            let saved = if call.progress { details.clone() } else { HashMap::new() };
            if guard.invoke(
                callee,
                Invocation {
                    request_id: invocation,
                    registration_id: registration,
                    details,
                    payload,
                },
            ) {
                remote.rpc.replies.insert((callee, invocation), request);
                remote.rpc.incoming.insert(
                    request,
                    Incoming {
                        target,
                        registration,
                        receive_progress: call.receive_progress,
                        details: saved,
                    },
                );
            } else {
                unavailable(&remote.link, request);
            }
        }
        Frame::CallMore {
            request,
            progress,
            payload,
        } => {
            let Some(call) = rpc.incoming.get_mut(&request) else {
                return Ok(());
            };
            if !flag(&call.details, "progress") {
                return Err(Error::new("unexpected cluster call continuation"));
            }
            if !progress {
                call.details.remove("progress");
            }
            let target = call.target.clone();
            let payload = match decode(payload) {
                Ok(payload) => payload,
                Err(err) => {
                    tracing::warn!("cluster: invalid call payload from node {node}: {err}");
                    rpc.finish(request);
                    unavailable(&remote.link, request);
                    return Ok(());
                }
            };
            let inv = Invocation {
                request_id: target.invocation,
                registration_id: call.registration,
                details: call.details.clone(),
                payload,
            };
            drop(state);
            if let Some(realm) = target.realm.upgrade() {
                let guard = realm.read().unwrap();
                if !guard.invoke(target.callee, inv) {
                    let mut state = guard.cluster.as_ref().unwrap().cluster.0.lock().unwrap();
                    if let Some(remote) = state.peers.get_mut(&node) {
                        remote.rpc.finish(request);
                        unavailable(&remote.link, request);
                    }
                }
            }
        }
        Frame::Cancel { request, mode } => {
            let target = match mode {
                CancelMode::Kill => rpc.incoming.get(&request).map(|c| c.target.clone()),
                CancelMode::KillNoWait => rpc.finish(request).map(|c| c.target),
            };
            drop(state);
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
            let target = if progress {
                rpc.outgoing.progress(request).cloned()
            } else {
                rpc.end(request)
            };
            drop(state);
            if let Some(target) = target
                && let Some(realm) = target.realm.upgrade()
            {
                let mut options = HashMap::new();
                if progress {
                    options.insert("progress".into(), Value::Bool(true));
                }
                let guard = realm.read().unwrap();
                // A bad reply fails its own call, never the link that carries the others.
                match decode(payload) {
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
            let target = rpc.end(request);
            let uri = resolve(error)?.to_string();
            drop(state);
            if let Some(target) = target
                && let Some(realm) = target.realm.upgrade()
            {
                let guard = realm.read().unwrap();
                match decode(payload) {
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
