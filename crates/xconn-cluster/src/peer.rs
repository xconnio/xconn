//! What one peer node owns, as copied over its link: its sessions, their registrations, and the
//! topics it has subscribers for.
//!
//! [`PeerState`] checks the state frames and turns them into [`Change`]s for the router. It keeps
//! only IDs: the router stores the details it needs. A full sync after each connect is wrapped in
//! `SyncStart` and `SyncEnd`. Entries sent again during a sync cause no change; entries the peer did
//! not send again are removed at `SyncEnd`. A short reconnect therefore reports only what really
//! changed. Subscription IDs are the peer's node-wide interest IDs, so they are unique across its
//! realms.
use crate::intern::{self, Strings};
use crate::wire::{Frame, Invoke, Match};
use foldhash::{HashMap, HashSet};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Strings(intern::Error),
    /// A session, registration or subscription that is already known.
    Duplicate(&'static str),
    /// A session, callee, registration or subscription that is not known.
    Unknown(&'static str),
    /// `SyncStart` during a sync, or `SyncEnd` outside one.
    Sync,
    /// A registration in another realm than its callee's, or a session sent again in another realm.
    Realm,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Strings(err) => err.fmt(f),
            Error::Duplicate(what) => write!(f, "{what} is already known"),
            Error::Unknown(what) => write!(f, "unknown {what}"),
            Error::Sync => f.write_str("sync frames out of order"),
            Error::Realm => f.write_str("realm differs from the session's"),
        }
    }
}

impl std::error::Error for Error {}

impl From<intern::Error> for Error {
    fn from(err: intern::Error) -> Self {
        Error::Strings(err)
    }
}

/// A change to apply to the router's copy of the peer's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change<'a> {
    Joined {
        session: u64,
        realm: &'a str,
        authid: &'a str,
        authrole: &'a str,
        authmethod: &'a str,
        authprovider: Option<&'a str>,
        pubkey: Option<&'a str>,
        authextra: Option<&'a [u8]>,
    },
    /// The session left. Each of its registrations is reported as
    /// [`Change::Unregistered`] first.
    Left {
        session: u64,
    },
    Registered {
        realm: &'a str,
        registration: u64,
        callee: u64,
        /// The claim the register used, or 0.
        claim: u64,
        procedure: &'a str,
        matching: Match,
        invoke: Invoke,
    },
    Unregistered {
        registration: u64,
        callee: u64,
    },
    /// The peer has subscribers for this topic.
    Subscribed {
        realm: &'a str,
        subscription: u64,
        topic: &'a str,
        matching: Match,
    },
    Unsubscribed {
        subscription: u64,
    },
}

/// One peer's state. Keep it across reconnects to the same incarnation of the peer.
#[derive(Debug, Default)]
pub struct PeerState {
    strings: Strings,
    realms: Realms,
    sessions: HashMap<u64, Session>,
    subscriptions: HashSet<u64>,
    stale: Option<Stale>,
}

#[derive(Debug)]
struct Session {
    realm: u32,
    registrations: HashSet<u64>,
}

/// What a sync has not sent again yet.
#[derive(Debug)]
struct Stale {
    sessions: HashSet<u64>,
    /// (registration, callee)
    registrations: HashSet<(u64, u64)>,
    subscriptions: HashSet<u64>,
}

impl PeerState {
    pub fn new() -> Self {
        PeerState::default()
    }

    /// The peer's string handles, to read the fields of its other frames.
    #[inline]
    pub fn strings(&self) -> &Strings {
        &self.strings
    }

    #[inline]
    pub fn has_session(&self, session: u64) -> bool {
        self.sessions.contains_key(&session)
    }

    /// Apply a frame from the peer, passing each change to `on`. Returns `false` for frames that
    /// are not state frames, which change nothing. After an error, close the link.
    pub fn apply(&mut self, frame: &Frame<'_>, mut on: impl FnMut(Change<'_>)) -> Result<bool, Error> {
        let strings = &self.strings;
        match *frame {
            Frame::Define { id, value } => self.strings.define(id, value)?,
            Frame::SyncStart => {
                if self.stale.is_some() {
                    return Err(Error::Sync);
                }
                self.stale = Some(Stale {
                    sessions: self.sessions.keys().copied().collect(),
                    registrations: self
                        .sessions
                        .iter()
                        .flat_map(|(&callee, session)| session.registrations.iter().map(move |&r| (r, callee)))
                        .collect(),
                    subscriptions: self.subscriptions.clone(),
                });
            }
            Frame::SyncEnd => {
                let stale = self.stale.take().ok_or(Error::Sync)?;
                for session in stale.sessions {
                    if let Some(entry) = self.sessions.remove(&session) {
                        self.realms.release(entry.realm);
                        leave(session, entry, &mut on);
                    }
                }
                for (registration, callee) in stale.registrations {
                    if let Some(session) = self.sessions.get_mut(&callee)
                        && session.registrations.remove(&registration)
                    {
                        on(Change::Unregistered { registration, callee });
                    }
                }
                for subscription in stale.subscriptions {
                    if self.subscriptions.remove(&subscription) {
                        on(Change::Unsubscribed { subscription });
                    }
                }
            }
            Frame::SessionJoin {
                session,
                realm,
                authid,
                authrole,
                authmethod,
                authprovider,
                pubkey,
                authextra,
            } => {
                let realm = strings.resolve(realm)?;
                let change = Change::Joined {
                    session,
                    realm,
                    authid: strings.resolve(authid)?,
                    authrole: strings.resolve(authrole)?,
                    authmethod: strings.resolve(authmethod)?,
                    authprovider: authprovider.map(|sid| strings.resolve(sid)).transpose()?,
                    pubkey,
                    authextra,
                };
                if let Some(entry) = self.sessions.get(&session) {
                    if self.realms.name(entry.realm) != realm {
                        return Err(Error::Realm);
                    }
                    return resent(&mut self.stale, |stale| stale.sessions.remove(&session), "session");
                }
                let entry = Session {
                    realm: self.realms.acquire(realm),
                    registrations: HashSet::default(),
                };
                self.sessions.insert(session, entry);
                // Left and joined again during a sync: this is the live session.
                if let Some(stale) = &mut self.stale {
                    stale.sessions.remove(&session);
                }
                on(change);
            }
            Frame::SessionLeave { session } => {
                let entry = self.sessions.remove(&session).ok_or(Error::Unknown("session"))?;
                self.realms.release(entry.realm);
                leave(session, entry, &mut on);
            }
            Frame::Register {
                realm,
                registration,
                callee,
                claim,
                procedure,
                matching,
                invoke,
            } => {
                let realm = strings.resolve(realm)?;
                let procedure = strings.resolve(procedure)?;
                let entry = self.sessions.get_mut(&callee).ok_or(Error::Unknown("callee"))?;
                if self.realms.name(entry.realm) != realm {
                    return Err(Error::Realm);
                }
                if entry.registrations.contains(&registration) {
                    return resent(
                        &mut self.stale,
                        |stale| stale.registrations.remove(&(registration, callee)),
                        "registration",
                    );
                }
                entry.registrations.insert(registration);
                if let Some(stale) = &mut self.stale {
                    stale.registrations.remove(&(registration, callee));
                }
                on(Change::Registered {
                    realm,
                    registration,
                    callee,
                    claim,
                    procedure,
                    matching,
                    invoke,
                });
            }
            Frame::Unregister { registration, callee } => {
                let entry = self.sessions.get_mut(&callee).ok_or(Error::Unknown("callee"))?;
                if !entry.registrations.remove(&registration) {
                    return Err(Error::Unknown("registration"));
                }
                on(Change::Unregistered { registration, callee });
            }
            Frame::Subscribe {
                realm,
                subscription,
                topic,
                matching,
            } => {
                let change = Change::Subscribed {
                    realm: strings.resolve(realm)?,
                    subscription,
                    topic: strings.resolve(topic)?,
                    matching,
                };
                if self.subscriptions.contains(&subscription) {
                    return resent(
                        &mut self.stale,
                        |stale| stale.subscriptions.remove(&subscription),
                        "subscription",
                    );
                }
                self.subscriptions.insert(subscription);
                if let Some(stale) = &mut self.stale {
                    stale.subscriptions.remove(&subscription);
                }
                on(change);
            }
            Frame::Unsubscribe { subscription } => {
                if !self.subscriptions.remove(&subscription) {
                    return Err(Error::Unknown("subscription"));
                }
                on(Change::Unsubscribed { subscription });
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// For a new connection to the same incarnation of the peer: forget its string handles and any
    /// sync it did not finish. Its sessions and subscriptions stay until the next sync ends.
    pub fn reconnected(&mut self) {
        self.strings.clear();
        self.stale = None;
    }

    /// The peer is gone: report every session as left and every subscription as removed, and
    /// start empty.
    pub fn clear(&mut self, mut on: impl FnMut(Change<'_>)) {
        for (session, entry) in self.sessions.drain() {
            leave(session, entry, &mut on);
        }
        for subscription in self.subscriptions.drain() {
            on(Change::Unsubscribed { subscription });
        }
        self.strings.clear();
        self.realms = Realms::default();
        self.stale = None;
    }
}

fn leave(session: u64, entry: Session, on: &mut impl FnMut(Change<'_>)) {
    for registration in entry.registrations {
        on(Change::Unregistered {
            registration,
            callee: session,
        });
    }
    on(Change::Left { session });
}

/// The realms of the peer's live sessions, named by slot. A slot is freed when its last session
/// leaves and reused by the next new realm, so the list never outgrows the realms in use at once.
/// Realms are few, so a linear search beats hashing.
#[derive(Debug, Default)]
struct Realms {
    slots: Vec<Realm>,
}

#[derive(Debug)]
struct Realm {
    name: Box<str>,
    /// 0 for a free slot.
    sessions: u32,
}

impl Realms {
    fn acquire(&mut self, name: &str) -> u32 {
        let slot = match self
            .slots
            .iter()
            .position(|realm| realm.sessions > 0 && *realm.name == *name)
        {
            Some(slot) => slot,
            None => match self.slots.iter().position(|realm| realm.sessions == 0) {
                Some(slot) => {
                    self.slots[slot].name = name.into();
                    slot
                }
                None => {
                    self.slots.push(Realm {
                        name: name.into(),
                        sessions: 0,
                    });
                    self.slots.len() - 1
                }
            },
        };
        self.slots[slot].sessions += 1;
        slot as u32
    }

    fn release(&mut self, slot: u32) {
        let realm = &mut self.slots[slot as usize];
        realm.sessions -= 1;
        if realm.sessions == 0 {
            realm.name = Box::default();
        }
    }

    fn name(&self, slot: u32) -> &str {
        &self.slots[slot as usize].name
    }

    #[cfg(test)]
    fn live(&self) -> usize {
        self.slots.iter().filter(|realm| realm.sessions > 0).count()
    }
}

/// An entry that is already known is fine only when a sync sends it again for the first time.
fn resent(
    stale: &mut Option<Stale>,
    unmark: impl FnOnce(&mut Stale) -> bool,
    what: &'static str,
) -> Result<bool, Error> {
    if let Some(stale) = stale
        && unmark(stale)
    {
        Ok(true)
    } else {
        Err(Error::Duplicate(what))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Sid;

    fn join(session: u64, realm: &str) -> Frame<'_> {
        Frame::SessionJoin {
            session,
            realm: Sid::Inline(realm),
            authid: Sid::Inline("alice"),
            authrole: Sid::Inline("user"),
            authmethod: Sid::Inline("ticket"),
            authprovider: None,
            pubkey: None,
            authextra: None,
        }
    }

    #[test]
    fn realms_of_departed_sessions_are_freed() {
        let mut state = PeerState::new();
        let names: Vec<String> = (0..1000).map(|n| format!("realm{n}")).collect();
        for (n, name) in names.iter().enumerate() {
            let session = n as u64 + 1;
            state.apply(&join(session, name), |_| {}).unwrap();
            state.apply(&Frame::SessionLeave { session }, |_| {}).unwrap();
        }
        assert_eq!(state.realms.live(), 0);
        assert_eq!(state.realms.slots.len(), 1, "the freed slot is reused");

        // Realms removed by a sync are freed too.
        state.apply(&join(1, "a"), |_| {}).unwrap();
        state.apply(&join(2, "b"), |_| {}).unwrap();
        state.reconnected();
        state.apply(&Frame::SyncStart, |_| {}).unwrap();
        state.apply(&join(1, "a"), |_| {}).unwrap();
        state.apply(&Frame::SyncEnd, |_| {}).unwrap();
        assert_eq!(state.realms.live(), 1);
        assert_eq!(state.realms.name(state.sessions[&1].realm), "a");
    }
}
