//! Claims this node sends: a register waits for the URI's owner to grant a registration ID.
//!
//! `T` is whatever the router needs to answer the register, such as the session and its WAMP
//! request ID. When the owner is this node, the claim is decided at once without a frame. When
//! membership changes, [`Claims::reroute`] sends open claims again to their new owner, or decides
//! them here when that is now this node.
use crate::members::Members;
use crate::registry::{Decision, Registry};
use crate::wire::{Invoke, Match};
use foldhash::{HashMap, HashMapExt};
use std::time::Instant;

#[derive(Debug)]
pub struct Claims<T> {
    next: u64,
    open: HashMap<u64, Open<T>>,
}

#[derive(Debug)]
struct Open<T> {
    owner: u16,
    realm: Box<str>,
    procedure: Box<str>,
    matching: Match,
    invoke: Invoke,
    context: T,
}

/// What [`Claims::claim`] did.
#[derive(Debug, PartialEq, Eq)]
pub enum Step<T> {
    /// Send `Frame::Claim { request, .. }` to `node`.
    Send { node: u16, request: u64 },
    /// This node owns the URI and decided at once.
    Done { context: T, decision: Decision },
}

/// What [`Claims::reroute`] asks for.
#[derive(Debug, PartialEq, Eq)]
pub enum Reroute<'a, T> {
    /// Send the claim again to its new owner.
    Send {
        node: u16,
        request: u64,
        realm: &'a str,
        procedure: &'a str,
        matching: Match,
        invoke: Invoke,
    },
    /// This node is the new owner and decided.
    Done { context: T, decision: Decision },
}

impl<T> Default for Claims<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Claims<T> {
    pub fn new() -> Self {
        Claims {
            next: 0,
            open: HashMap::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn claim(
        &mut self,
        members: &Members,
        registry: &mut Registry,
        realm: &str,
        procedure: &str,
        matching: Match,
        invoke: Invoke,
        context: T,
        now: Instant,
    ) -> Step<T> {
        let owner = members.owner(realm, procedure);
        self.next += 1;
        let request = self.next;
        if owner == members.local() {
            let decision = registry.decide(owner, request, realm, procedure, matching, invoke, now);
            return Step::Done { context, decision };
        }
        self.open.insert(
            request,
            Open {
                owner,
                realm: realm.into(),
                procedure: procedure.into(),
                matching,
                invoke,
                context,
            },
        );
        Step::Send { node: owner, request }
    }

    /// The answer to a claim sent to `from`. An answer from a node the claim no longer waits on,
    /// such as an old owner after a reroute, returns `None`; that owner's grant expires.
    pub fn answered(&mut self, from: u16, request: u64) -> Option<T> {
        if self.open.get(&request)?.owner != from {
            return None;
        }
        self.open.remove(&request).map(|open| open.context)
    }

    /// Call after every membership change.
    pub fn reroute(
        &mut self,
        members: &Members,
        registry: &mut Registry,
        now: Instant,
        mut on: impl FnMut(Reroute<'_, T>),
    ) {
        let local = members.local();
        let mut decided = Vec::new();
        for (&request, open) in &mut self.open {
            let owner = members.owner(&open.realm, &open.procedure);
            if owner == open.owner {
                continue;
            }
            if owner == local {
                decided.push(request);
                continue;
            }
            open.owner = owner;
            on(Reroute::Send {
                node: owner,
                request,
                realm: &open.realm,
                procedure: &open.procedure,
                matching: open.matching,
                invoke: open.invoke,
            });
        }
        for request in decided {
            if let Some(open) = self.open.remove(&request) {
                let decision = registry.decide(
                    local,
                    request,
                    &open.realm,
                    &open.procedure,
                    open.matching,
                    open.invoke,
                    now,
                );
                on(Reroute::Done {
                    context: open.context,
                    decision,
                });
            }
        }
    }

    pub fn len(&self) -> usize {
        self.open.len()
    }

    pub fn is_empty(&self) -> bool {
        self.open.is_empty()
    }
}
