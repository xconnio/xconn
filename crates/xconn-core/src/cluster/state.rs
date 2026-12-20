//! Local changes and link snapshots share one lock so a delta cannot overtake a snapshot.
//! Release the state lock before entering a realm from a link callback.
use super::SendError;
mod pubsub;
mod rpc;
use super::{Bytes, Frame, Handler, Link, Peer};
use crate::router::Realm;
use crate::{Codec, Error};
pub(crate) use rpc::Update;
use std::sync::{RwLock, Weak};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use wampproto::{
    broker::Subscription,
    dealer::{InvocationPolicy, Registration},
    routing::MatchPolicy,
    types::SessionDetails,
};
use xconn_cluster::{
    handshake::MIN_MAX_FRAME,
    members::Members,
    peer::{Change, PeerState},
    registry::Registry,
    wire::{self, Invoke, MAX_NODE, Match, Sid::Inline},
};

#[derive(Clone, Debug, Default)]
pub struct NodeState {
    pub sessions: HashMap<u64, ClusterSession>,
    /// Indexed by (cluster registration ID, callee session ID).
    pub registrations: HashMap<(u64, u64), ClusterRegistration>,
    pub subscriptions: HashMap<u64, Interest>,
}

#[derive(Clone, Debug)]
pub struct ClusterSession {
    pub realm: String,
    pub authid: String,
    pub authrole: String,
    pub authmethod: String,
    pub authprovider: Option<String>,
    pub pubkey: Option<String>,
    /// MessagePack dictionary, when present.
    pub authextra: Option<Vec<u8>>,
}

#[derive(Clone, Debug)]
pub struct ClusterRegistration {
    pub realm: String,
    pub procedure: String,
    pub matching: MatchPolicy,
    pub invoke: InvocationPolicy,
}

#[derive(Clone, Debug)]
pub struct Interest {
    pub realm: String,
    pub topic: String,
    pub matching: MatchPolicy,
}

impl ClusterSession {
    fn frame(&self, session: u64) -> Frame<'_> {
        Frame::SessionJoin {
            session,
            realm: Inline(&self.realm),
            authid: Inline(&self.authid),
            authrole: Inline(&self.authrole),
            authmethod: Inline(&self.authmethod),
            authprovider: self.authprovider.as_deref().map(Inline),
            pubkey: self.pubkey.as_deref(),
            authextra: self.authextra.as_deref(),
        }
    }
}

impl ClusterRegistration {
    fn frame(&self, registration: u64, callee: u64, claim: u64) -> Frame<'_> {
        Frame::Register {
            registration,
            callee,
            realm: Inline(&self.realm),
            procedure: Inline(&self.procedure),
            matching: wire_match(self.matching),
            invoke: wire_invoke(self.invoke),
            claim,
        }
    }
}

impl Interest {
    fn frame(&self, subscription: u64) -> Frame<'_> {
        Frame::Subscribe {
            subscription,
            realm: Inline(&self.realm),
            topic: Inline(&self.topic),
            matching: wire_match(self.matching),
        }
    }
}

struct Remote {
    link: Link,
    peer: PeerState,
    state: NodeState,
    ready: bool,
    claims: rpc::Claims,
    interests: HashMap<String, wampproto::routing::RouteIndex>,
}

struct State {
    members: Members,
    registry: Registry,
    realms: HashMap<String, Weak<RwLock<Realm>>>,
    next_claim: u64,
    next_publication: u64,
    next_interest: u64,
    local: NodeState,
    peers: HashMap<u16, Remote>,
}

/// Calls, replies and events do not take the `State` lock: calls are tracked per link, each with
/// its own lock, and replies are found through a sharded map. `State` holds what changes rarely:
/// membership, sync, registrations and claims. Locks are taken in this order: `State`, `lanes`,
/// one lane's calls, one reply shard.
pub(crate) struct Replication {
    state: Mutex<State>,
    lanes: RwLock<HashMap<u16, Arc<rpc::Lane>>>,
    replies: rpc::Replies,
}

impl Replication {
    pub(crate) fn new(node: u16, incarnation: u64) -> Result<Self, Error> {
        if !(1..=MAX_NODE).contains(&node) {
            return Err(Error::new("invalid cluster node ID"));
        }
        let state = Mutex::new(State {
            members: Members::new(node),
            registry: Registry::new(node, incarnation),
            realms: HashMap::new(),
            next_claim: 0,
            next_publication: incarnation & ((1 << 42) - 1),
            next_interest: 0,
            local: NodeState::default(),
            peers: HashMap::new(),
        });
        Ok(Self {
            state,
            lanes: RwLock::default(),
            replies: rpc::Replies::default(),
        })
    }

    pub(crate) fn realm(self: &Arc<Self>, name: &str) -> LocalRealm {
        LocalRealm {
            cluster: self.clone(),
            name: name.into(),
            handle: Weak::new(),
            remote: HashMap::new(),
            subscriptions: HashMap::new(),
        }
    }

    pub(crate) fn snapshot(&self, node: u16) -> Option<NodeState> {
        let state = self.state.lock().unwrap();
        let remote = state.peers.get(&node)?;
        remote.ready.then(|| remote.state.clone())
    }
}

/// Whether every peer accepts `frame`: valid and within the smallest frame limit a node may
/// announce. Entries that do not fit are never sent, so they cannot close links again and again.
fn fits(frame: &Frame<'_>) -> bool {
    let mut out = Vec::new();
    wire::encode(frame, &mut out).is_ok() && out.len() as u64 <= MIN_MAX_FRAME
}

/// Queue `frame`; a full or closed link is closed and dialed again, so the frame is not retried.
fn send(link: &Link, frame: &Frame<'_>) -> Result<(), SendError> {
    send_from(link, frame, &Bytes::new())
}

/// Send a frame whose payload may lie in `source`, which the link then keeps instead of a copy.
fn send_from(link: &Link, frame: &Frame<'_>, source: &Bytes) -> Result<(), SendError> {
    let result = link.send(frame, source);
    if result.is_err() {
        link.close();
    }
    result
}

impl State {
    fn broadcast(&self, frame: Frame<'_>) {
        for remote in self.peers.values() {
            let _ = send(&remote.link, &frame);
        }
    }
}

impl Handler for Replication {
    fn up(&self, link: &Link) {
        let mut state = self.state.lock().unwrap();
        let node = link.peer().node;
        state.members.add(node);
        let sessions = state.local.sessions.iter().map(|(&id, session)| session.frame(id));
        let registrations = (state.local.registrations.iter()).map(|(&(id, callee), entry)| entry.frame(id, callee, 0));
        let interests = state
            .local
            .subscriptions
            .iter()
            .map(|(&id, interest)| interest.frame(id));
        let snapshot = std::iter::once(Frame::SyncStart)
            .chain(sessions)
            .chain(registrations)
            .chain(interests)
            .chain(std::iter::once(Frame::SyncEnd));
        for frame in snapshot {
            if let Err(err) = send(link, &frame) {
                if err == SendError::Full {
                    tracing::warn!(
                        "cluster: the state snapshot for node {node} is over four times max_queued_bytes; raise the limit"
                    );
                }
                break;
            }
        }
        state.peers.insert(
            node,
            Remote {
                link: link.clone(),
                peer: PeerState::new(),
                state: NodeState::default(),
                ready: false,
                claims: Default::default(),
                interests: HashMap::new(),
            },
        );
        (self.lanes.write().unwrap()).insert(node, Arc::new(rpc::Lane::new(link.clone())));
    }

    fn down(&self, peer: Peer) {
        let mut state = self.state.lock().unwrap();
        state.members.remove(peer.node);
        state.registry.node_gone(peer.node);
        if let Some(remote) = state.peers.remove(&peer.node) {
            let realms: Vec<_> = state.realms.values().filter_map(Weak::upgrade).collect();
            for &(registration, _) in remote.state.registrations.keys() {
                state.registry.unregistered(registration);
            }
            let lane = self.lanes.write().unwrap().remove(&peer.node);
            drop(state);
            for realm in realms {
                realm.write().unwrap().peer_gone(peer.node);
            }
            if let Some(lane) = lane {
                lane.disconnect(&self.replies);
            }
        }
    }

    fn frame(&self, link: &Link, frame: Frame<'_>, source: &Bytes) {
        let node = link.peer().node;
        if let Frame::Event(event) = frame {
            if pubsub::receive(self.state.lock().unwrap(), node, event, source).is_err() {
                link.close();
            }
            return;
        }
        if !matches!(
            frame,
            Frame::SyncStart
                | Frame::SyncEnd
                | Frame::Define { .. }
                | Frame::SessionJoin { .. }
                | Frame::SessionLeave { .. }
                | Frame::Register { .. }
                | Frame::Unregister { .. }
                | Frame::Subscribe { .. }
                | Frame::Unsubscribe { .. }
        ) {
            if rpc::receive(self, node, frame, source).is_err() {
                link.close();
            }
            return;
        }
        let mut state = self.state.lock().unwrap();
        let mut updates = Vec::new();
        let State {
            registry,
            peers,
            realms,
            ..
        } = &mut *state;
        let Some(remote) = peers.get_mut(&node) else { return };
        let mut invalid = false;
        let result = remote.peer.apply(&frame, |change| {
            let tables = &mut remote.state;
            match change {
                Change::Joined {
                    session,
                    realm,
                    authid,
                    authrole,
                    authmethod,
                    authprovider,
                    pubkey,
                    authextra,
                } => {
                    tables.sessions.insert(
                        session,
                        ClusterSession {
                            realm: realm.into(),
                            authid: authid.into(),
                            authrole: authrole.into(),
                            authmethod: authmethod.into(),
                            authprovider: authprovider.map(Into::into),
                            pubkey: pubkey.map(Into::into),
                            authextra: authextra.map(Into::into),
                        },
                    );
                }
                Change::Left { session } => {
                    if let Some(details) = tables.sessions.remove(&session) {
                        updates.push((realms.get(&details.realm).cloned(), rpc::Update::Leave(session)));
                    }
                }
                Change::Registered {
                    realm,
                    registration,
                    callee,
                    claim,
                    procedure,
                    matching,
                    invoke,
                } => {
                    let mut revoked = false;
                    if registry
                        .registered(node, claim, registration, realm, procedure, matching, invoke, |loser| {
                            revoked |= loser == registration;
                            updates.push((realms.get(realm).cloned(), rpc::Update::Revoke(loser)));
                        })
                        .is_err()
                    {
                        invalid = true;
                        return;
                    }
                    let entry = ClusterRegistration {
                        realm: realm.into(),
                        procedure: procedure.into(),
                        matching: policy(matching),
                        invoke: invocation(invoke),
                    };
                    if !revoked {
                        updates.push((
                            realms.get(realm).cloned(),
                            rpc::Update::Add(registration, callee, entry.clone()),
                        ));
                    }
                    tables.registrations.insert((registration, callee), entry);
                }
                Change::Unregistered { registration, callee } => {
                    if let Some(entry) = tables.registrations.remove(&(registration, callee)) {
                        updates.push((
                            realms.get(&entry.realm).cloned(),
                            rpc::Update::Remove(registration, callee),
                        ));
                        registry.unregistered(registration);
                    }
                }
                Change::Subscribed {
                    realm,
                    subscription,
                    topic,
                    matching,
                } => {
                    let index = remote.interests.entry(realm.into()).or_default();
                    let matching = policy(matching);
                    if index.get(matching, topic).is_some() {
                        invalid = true;
                        return;
                    }
                    index.insert(matching, topic, subscription as i64);
                    tables.subscriptions.insert(
                        subscription,
                        Interest {
                            realm: realm.into(),
                            topic: topic.into(),
                            matching,
                        },
                    );
                }
                Change::Unsubscribed { subscription } => {
                    if let Some(entry) = tables.subscriptions.remove(&subscription)
                        && let Some(index) = remote.interests.get_mut(&entry.realm)
                    {
                        index.remove(entry.matching, &entry.topic);
                        if index.is_empty() {
                            remote.interests.remove(&entry.realm);
                        }
                    }
                }
            }
        });
        if invalid || result.is_err() {
            link.close();
            return;
        }
        match frame {
            Frame::SyncStart => remote.ready = false,
            Frame::SyncEnd => remote.ready = true,
            _ => {}
        }
        drop(state);
        for (realm, update) in updates {
            if let Some(realm) = realm.and_then(|r| r.upgrade()) {
                realm.write().unwrap().remote_change(node, update);
            }
        }
    }
}

/// Broker and dealer IDs are only unique within their realm.
pub(crate) struct LocalRealm {
    cluster: Arc<Replication>,
    name: String,
    /// This realm, set when it is added to the router.
    handle: Weak<RwLock<Realm>>,
    pub(crate) remote: HashMap<i64, u16>,
    subscriptions: HashMap<i64, u64>,
}

fn wire_match(policy: MatchPolicy) -> Match {
    match policy {
        MatchPolicy::Exact => Match::Exact,
        MatchPolicy::Prefix => Match::Prefix,
        MatchPolicy::Wildcard => Match::Wildcard,
    }
}

fn policy(matching: Match) -> MatchPolicy {
    match matching {
        Match::Exact => MatchPolicy::Exact,
        Match::Prefix => MatchPolicy::Prefix,
        Match::Wildcard => MatchPolicy::Wildcard,
    }
}

fn wire_invoke(policy: InvocationPolicy) -> Invoke {
    match policy {
        InvocationPolicy::Single => Invoke::Single,
        InvocationPolicy::First => Invoke::First,
        InvocationPolicy::Last => Invoke::Last,
        InvocationPolicy::RoundRobin => Invoke::RoundRobin,
        InvocationPolicy::Random => Invoke::Random,
    }
}

fn invocation(invoke: Invoke) -> InvocationPolicy {
    match invoke {
        Invoke::Single => InvocationPolicy::Single,
        Invoke::First => InvocationPolicy::First,
        Invoke::Last => InvocationPolicy::Last,
        Invoke::RoundRobin => InvocationPolicy::RoundRobin,
        Invoke::Random => InvocationPolicy::Random,
    }
}

impl LocalRealm {
    pub(crate) fn join(&self, details: &SessionDetails) -> Result<(), Error> {
        let id = details.id as u64;
        let session = ClusterSession {
            realm: self.name.clone(),
            authid: details.authid.clone(),
            authrole: details.auth_role.clone(),
            authmethod: details.auth_method.clone(),
            authprovider: None,
            pubkey: match (details.auth_method.as_str(), details.auth_extra.get("pubkey")) {
                ("cryptosign", Some(crate::Value::Str(key))) => Some(key.clone()),
                _ => None,
            },
            authextra: if details.auth_extra.is_empty() {
                None
            } else {
                Some(Codec::MsgPack.encode(&details.auth_extra)?)
            },
        };
        let mut session = session;
        if !fits(&session.frame(id)) {
            tracing::warn!("cluster: authextra of session {id} is too large to replicate; sending it without");
            session.authextra = None;
        }
        let mut state = self.cluster.state.lock().unwrap();
        if state.local.sessions.contains_key(&id) {
            return Err(Error::new("session ID already in use on this cluster node"));
        }
        state.broadcast(session.frame(id));
        state.local.sessions.insert(id, session);
        Ok(())
    }

    pub(crate) fn leave(&mut self, id: i64, registrations: &[(i64, usize)], subscriptions: &[(i64, usize)]) {
        for &(reg, _) in registrations {
            self.unregister(id, reg);
        }
        for &(sub, left) in subscriptions {
            if left == 0 {
                self.unsubscribe(sub);
            }
        }
        self.cluster.callee_gone(id);
        let mut state = self.cluster.state.lock().unwrap();
        state.local.sessions.remove(&(id as u64));
        state.broadcast(Frame::SessionLeave { session: id as u64 });
    }

    pub(crate) fn register(&mut self, callee: i64, reg: &Registration, claim: u64) -> Result<(), Error> {
        let mut state = self.cluster.state.lock().unwrap();
        let id = reg.id as u64;
        let entry = ClusterRegistration {
            realm: self.name.clone(),
            procedure: reg.procedure.clone(),
            matching: reg.match_policy,
            invoke: reg.invocation_policy,
        };
        if !fits(&entry.frame(id, callee as u64, claim)) {
            return Err(Error::new("registration is too large to replicate to the cluster"));
        }
        let node = state.members.local();
        state
            .registry
            .registered(
                node,
                claim,
                id,
                &entry.realm,
                &entry.procedure,
                wire_match(entry.matching),
                wire_invoke(entry.invoke),
                |_| {},
            )
            .map_err(|e| Error::new(e.to_string()))?;
        state.broadcast(entry.frame(id, callee as u64, claim));
        state.local.registrations.insert((id, callee as u64), entry);
        Ok(())
    }

    pub(crate) fn unregister(&mut self, callee: i64, reg: i64) {
        let registration = reg as u64;
        let mut state = self.cluster.state.lock().unwrap();
        let callee = callee as u64;
        if state.local.registrations.remove(&(registration, callee)).is_none() {
            return;
        }
        state.registry.unregistered(registration);
        state.broadcast(Frame::Unregister { registration, callee });
    }

    pub(crate) fn subscribe(&mut self, sub: &Subscription) {
        if self.subscriptions.contains_key(&sub.id) {
            return;
        }
        let mut state = self.cluster.state.lock().unwrap();
        state.next_interest += 1;
        let id = state.next_interest;
        self.subscriptions.insert(sub.id, id);
        let entry = Interest {
            realm: self.name.clone(),
            topic: sub.topic.clone(),
            matching: sub.match_policy,
        };
        if !fits(&entry.frame(id)) {
            tracing::warn!("cluster: topic {} is too large to replicate", sub.topic);
            return;
        }
        state.broadcast(entry.frame(id));
        state.local.subscriptions.insert(id, entry);
    }

    pub(crate) fn unsubscribe(&mut self, sub: i64) {
        let Some(subscription) = self.subscriptions.remove(&sub) else {
            return;
        };
        let mut state = self.cluster.state.lock().unwrap();
        if state.local.subscriptions.remove(&subscription).is_some() {
            state.broadcast(Frame::Unsubscribe { subscription });
        }
    }
}
