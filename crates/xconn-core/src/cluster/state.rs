//! Local changes and link snapshots share one lock so a delta cannot overtake a snapshot.
//! Link callbacks never acquire a realm lock.
use super::SendError;
use super::{Bytes, Frame, Handler, Link, Peer};
use crate::{Codec, Error};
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
    pub matching: Match,
    pub invoke: Invoke,
}

#[derive(Clone, Debug)]
pub struct Interest {
    pub realm: String,
    pub topic: String,
    pub matching: Match,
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
    fn frame(&self, registration: u64, callee: u64) -> Frame<'_> {
        Frame::Register {
            registration,
            callee,
            realm: Inline(&self.realm),
            procedure: Inline(&self.procedure),
            matching: self.matching,
            invoke: self.invoke,
            claim: 0,
        }
    }
}

impl Interest {
    fn frame(&self, subscription: u64) -> Frame<'_> {
        Frame::Subscribe {
            subscription,
            realm: Inline(&self.realm),
            topic: Inline(&self.topic),
            matching: self.matching,
        }
    }
}

struct Remote {
    link: Link,
    peer: PeerState,
    state: NodeState,
    ready: bool,
}

struct State {
    members: Members,
    registry: Registry,
    next_interest: u64,
    local: NodeState,
    peers: HashMap<u16, Remote>,
}

pub(crate) struct Replication(Mutex<State>);

impl Replication {
    pub(crate) fn new(node: u16, incarnation: u64) -> Result<Self, Error> {
        if !(1..=MAX_NODE).contains(&node) {
            return Err(Error::new("invalid cluster node ID"));
        }
        Ok(Self(Mutex::new(State {
            members: Members::new(node),
            registry: Registry::new(node, incarnation),
            next_interest: 0,
            local: NodeState::default(),
            peers: HashMap::new(),
        })))
    }

    pub(crate) fn realm(self: &Arc<Self>, name: &str) -> LocalRealm {
        LocalRealm {
            cluster: self.clone(),
            name: name.into(),
            registrations: HashMap::new(),
            subscriptions: HashMap::new(),
        }
    }

    pub(crate) fn snapshot(&self, node: u16) -> Option<NodeState> {
        let state = self.0.lock().unwrap();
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
    let result = link.send(frame, &Bytes::new());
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
        let mut state = self.0.lock().unwrap();
        let node = link.peer().node;
        state.members.add(node);
        let sessions = state.local.sessions.iter().map(|(&id, session)| session.frame(id));
        let registrations = (state.local.registrations.iter()).map(|(&(id, callee), entry)| entry.frame(id, callee));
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
            },
        );
    }

    fn down(&self, peer: Peer) {
        let mut state = self.0.lock().unwrap();
        state.members.remove(peer.node);
        state.registry.node_gone(peer.node);
        if let Some(remote) = state.peers.remove(&peer.node) {
            for &(registration, _) in remote.state.registrations.keys() {
                state.registry.unregistered(registration);
            }
        }
    }

    fn frame(&self, link: &Link, frame: Frame<'_>, _: &Bytes) {
        let node = link.peer().node;
        let mut state = self.0.lock().unwrap();
        let State { registry, peers, .. } = &mut *state;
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
                    tables.sessions.remove(&session);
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
                    if registry
                        .registered(node, claim, registration, realm, procedure, matching, invoke, |_| {})
                        .is_err()
                    {
                        invalid = true;
                        return;
                    }
                    tables.registrations.insert(
                        (registration, callee),
                        ClusterRegistration {
                            realm: realm.into(),
                            procedure: procedure.into(),
                            matching,
                            invoke,
                        },
                    );
                }
                Change::Unregistered { registration, callee } => {
                    if tables.registrations.remove(&(registration, callee)).is_some() {
                        registry.unregistered(registration);
                    }
                }
                Change::Subscribed {
                    realm,
                    subscription,
                    topic,
                    matching,
                } => {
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
                    tables.subscriptions.remove(&subscription);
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
    }
}

/// Broker and dealer IDs are only unique within their realm.
pub(crate) struct LocalRealm {
    cluster: Arc<Replication>,
    name: String,
    registrations: HashMap<i64, u64>,
    subscriptions: HashMap<i64, u64>,
}

fn matching(policy: MatchPolicy) -> Match {
    match policy {
        MatchPolicy::Exact => Match::Exact,
        MatchPolicy::Prefix => Match::Prefix,
        MatchPolicy::Wildcard => Match::Wildcard,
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
            pubkey: None,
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
        let mut state = self.cluster.0.lock().unwrap();
        if state.local.sessions.contains_key(&id) {
            return Err(Error::new("session ID already in use on this cluster node"));
        }
        state.broadcast(session.frame(id));
        state.local.sessions.insert(id, session);
        Ok(())
    }

    pub(crate) fn leave(&mut self, id: i64, registrations: &[(i64, usize)], subscriptions: &[(i64, usize)]) {
        for &(reg, left) in registrations {
            self.unregister(id, reg, left == 0);
        }
        for &(sub, left) in subscriptions {
            if left == 0 {
                self.unsubscribe(sub);
            }
        }
        let mut state = self.cluster.0.lock().unwrap();
        state.local.sessions.remove(&(id as u64));
        state.broadcast(Frame::SessionLeave { session: id as u64 });
    }

    pub(crate) fn register(&mut self, callee: i64, reg: &Registration) {
        let mut state = self.cluster.0.lock().unwrap();
        let id = *self
            .registrations
            .entry(reg.id)
            .or_insert_with(|| state.registry.next_id());
        let entry = ClusterRegistration {
            realm: self.name.clone(),
            procedure: reg.procedure.clone(),
            matching: matching(reg.match_policy),
            invoke: match reg.invocation_policy {
                InvocationPolicy::Single => Invoke::Single,
                InvocationPolicy::First => Invoke::First,
                InvocationPolicy::Last => Invoke::Last,
                InvocationPolicy::Random => Invoke::Random,
                InvocationPolicy::RoundRobin => Invoke::RoundRobin,
            },
        };
        if !fits(&entry.frame(id, callee as u64)) {
            tracing::warn!("cluster: registration {} is too large to replicate", reg.procedure);
            return;
        }
        let node = state.members.local();
        let registered = state.registry.registered(
            node,
            0,
            id,
            &entry.realm,
            &entry.procedure,
            entry.matching,
            entry.invoke,
            |_| {},
        );
        if let Err(err) = registered {
            tracing::warn!("cluster: registration {} not replicated: {err}", reg.procedure);
            return;
        }
        state.broadcast(entry.frame(id, callee as u64));
        state.local.registrations.insert((id, callee as u64), entry);
    }

    pub(crate) fn unregister(&mut self, callee: i64, reg: i64, last: bool) {
        let Some(&registration) = self.registrations.get(&reg) else {
            return;
        };
        if last {
            self.registrations.remove(&reg);
        }
        let mut state = self.cluster.0.lock().unwrap();
        let callee = callee as u64;
        // Registrations that were not replicated are not unregistered either.
        if state.local.registrations.remove(&(registration, callee)).is_some() {
            state.registry.unregistered(registration);
            state.broadcast(Frame::Unregister { registration, callee });
        }
    }

    pub(crate) fn subscribe(&mut self, sub: &Subscription) {
        if self.subscriptions.contains_key(&sub.id) {
            return;
        }
        let mut state = self.cluster.0.lock().unwrap();
        state.next_interest += 1;
        let id = state.next_interest;
        self.subscriptions.insert(sub.id, id);
        let entry = Interest {
            realm: self.name.clone(),
            topic: sub.topic.clone(),
            matching: matching(sub.match_policy),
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
        let mut state = self.cluster.0.lock().unwrap();
        if state.local.subscriptions.remove(&subscription).is_some() {
            state.broadcast(Frame::Unsubscribe { subscription });
        }
    }
}
