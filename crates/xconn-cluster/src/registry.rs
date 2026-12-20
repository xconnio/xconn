//! Every registration in the cluster, keyed by `(realm, procedure, match)`, and the owner's answer
//! to a [`Frame::Claim`](crate::wire::Frame::Claim).
//!
//! Every node keeps the full registry: the router reports its own registrations and the ones its
//! peers send. When this node owns a URI (see [`crate::members`]) it decides claims for it from
//! the registry. A granted claim reserves the URI until the claimant's `Register` arrives, or for
//! [`GRANT_TTL`], so two claims in quick succession cannot both get a new registration. A grant is
//! known by the claimant's node and claim request number, so a claim sent again gets the same
//! answer.
//!
//! Only registrations with callees take part in conflicts. After a network split heals, two nodes
//! may each have granted a registration for the same URI. The registry then keeps the lowest
//! registration ID and reports the others for revoking, also for any callee they get later; the
//! node that hosts those callees revokes them. A revoked registration never answers calls or takes
//! new claims, even after the winner is gone. The same happens in one short window without a
//! split: grants live only on the owner that made them, so when ownership moves between a grant
//! and the claimant's `Register` reaching the new owner (one link round trip), the new owner may
//! grant a second registration.
use crate::members::splitmix64;
use crate::wire::{Invoke, MAX_ID, MAX_NODE, Match};
use foldhash::{HashMap, HashMapExt};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a granted claim waits for the claimant's `Register`.
pub const GRANT_TTL: Duration = Duration::from_secs(10);

/// The error a claim is denied with. The local dealer uses the same one for every conflict.
pub const PROCEDURE_ALREADY_EXISTS: &str = "wamp.error.procedure_already_exists";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Grant(u64),
    Deny(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The registration ID already names another URI. The peer's state cannot be trusted; close
    /// its link so it resyncs.
    Collision,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Collision => f.write_str("registration ID already names another URI"),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Debug)]
pub struct Registry {
    node: u16,
    /// Registration IDs this node assigns are `counter << 10 | node`.
    counter: u64,
    /// Numbers grants in the order they were made.
    seq: u64,
    /// Each key is allocated once and shared with `ids`.
    slots: HashMap<Arc<[u8]>, Slot>,
    ids: HashMap<u64, Arc<[u8]>>,
    /// Unused grants by number. Deadlines grow with the number, so the first expires first.
    grants: BTreeMap<u64, Grant>,
    key: Vec<u8>,
}

#[derive(Debug, Default)]
struct Slot {
    /// Registrations with callees. The lowest one not revoked answers calls.
    active: Vec<Active>,
    /// Grants not used yet.
    pending: Vec<Pending>,
}

#[derive(Debug)]
struct Active {
    id: u64,
    invoke: Invoke,
    callees: u32,
    /// Lost a conflict; its callees are being removed.
    revoked: bool,
}

#[derive(Debug)]
struct Pending {
    id: u64,
    invoke: Invoke,
    node: u16,
    request: u64,
    seq: u64,
}

#[derive(Debug)]
struct Grant {
    deadline: Instant,
    id: u64,
}

impl Registry {
    /// `incarnation` picks where this run starts counting registration IDs, so a restarted node
    /// is unlikely to reissue an ID that a peer still holds but has not synced back yet.
    pub fn new(node: u16, incarnation: u64) -> Self {
        assert!((1..=MAX_NODE).contains(&node), "node ID out of range");
        Registry {
            node,
            // Leaves 2^42 IDs before the counter wraps.
            counter: splitmix64(incarnation) % (1 << 42),
            seq: 0,
            slots: HashMap::new(),
            ids: HashMap::new(),
            grants: BTreeMap::new(),
            key: Vec::new(),
        }
    }

    /// Decide claim `request` from node `from` (this node's own claims included). The rules match
    /// the local dealer: a `single` registration, or one with another invoke policy, denies the
    /// claim; otherwise it joins the existing registration. The same claim asked again gets the
    /// same grant. The registering node checks itself that the callee does not already hold the
    /// registration.
    #[allow(clippy::too_many_arguments)]
    pub fn decide(
        &mut self,
        from: u16,
        request: u64,
        realm: &str,
        procedure: &str,
        matching: Match,
        invoke: Invoke,
        now: Instant,
    ) -> Decision {
        make_key(&mut self.key, realm, procedure, matching);
        // The registration a new claim is judged against: the live winner, or else the lowest
        // granted ID, which would win once registered.
        let holder = match self.slots.get(self.key.as_slice()) {
            Some(slot) => {
                if let Some(grant) = slot
                    .pending
                    .iter()
                    .find(|p| p.node == from && p.request == request && p.invoke == invoke)
                {
                    return Decision::Grant(grant.id);
                }
                match winner(&slot.active) {
                    Some(active) => Some((active.id, active.invoke)),
                    None => slot.pending.iter().min_by_key(|p| p.id).map(|p| (p.id, p.invoke)),
                }
            }
            None => None,
        };
        let id = match holder {
            Some((_, held)) if held == Invoke::Single || held != invoke => {
                return Decision::Deny(PROCEDURE_ALREADY_EXISTS);
            }
            Some((id, _)) => id,
            None => self.next_id(),
        };
        let key = match self.slots.get_key_value(self.key.as_slice()) {
            Some((key, _)) => key.clone(),
            None => self.key.as_slice().into(),
        };
        self.ids.entry(id).or_insert_with(|| key.clone());
        self.seq += 1;
        self.slots.entry(key).or_default().pending.push(Pending {
            id,
            invoke,
            node: from,
            request,
            seq: self.seq,
        });
        self.grants.insert(
            self.seq,
            Grant {
                deadline: now + GRANT_TTL,
                id,
            },
        );
        Decision::Grant(id)
    }

    /// Record one callee of a registration, from this node or a peer. `claim` is the request of
    /// the claim it uses, from the `Register` frame, and releases exactly that grant; 0 releases
    /// none. Calls `revoke` with the ID
    /// of each registration that loses a conflict on the URI because of this callee: this
    /// registration when a lower one already has callees, or the others when this one is new and
    /// lowest.
    #[allow(clippy::too_many_arguments)]
    pub fn registered(
        &mut self,
        node: u16,
        claim: u64,
        registration: u64,
        realm: &str,
        procedure: &str,
        matching: Match,
        invoke: Invoke,
        mut revoke: impl FnMut(u64),
    ) -> Result<(), Error> {
        make_key(&mut self.key, realm, procedure, matching);
        let key = match self.ids.get(&registration) {
            Some(key) if **key != *self.key => return Err(Error::Collision),
            Some(key) => key.clone(),
            None => {
                let key = match self.slots.get_key_value(self.key.as_slice()) {
                    Some((key, _)) => key.clone(),
                    None => self.key.as_slice().into(),
                };
                self.ids.insert(registration, key.clone());
                key
            }
        };
        let slot = self.slots.entry(key).or_default();

        if claim != 0
            && let Some(at) = slot
                .pending
                .iter()
                .position(|p| p.node == node && p.request == claim && p.id == registration)
        {
            let used = slot.pending.swap_remove(at);
            self.grants.remove(&used.seq);
        }

        let new = match slot.active.iter_mut().find(|r| r.id == registration) {
            Some(existing) => {
                existing.callees += 1;
                if existing.revoked {
                    revoke(registration);
                    return Ok(());
                }
                false
            }
            None => {
                slot.active.push(Active {
                    id: registration,
                    invoke,
                    callees: 1,
                    revoked: false,
                });
                true
            }
        };
        let lowest = winner(&slot.active).map(|r| r.id);
        if lowest != Some(registration) {
            if let Some(entry) = slot.active.iter_mut().find(|r| r.id == registration) {
                entry.revoked = true;
            }
            revoke(registration);
        } else if new {
            for loser in slot.active.iter_mut().filter(|r| r.id != registration && !r.revoked) {
                loser.revoked = true;
                revoke(loser.id);
            }
        }
        Ok(())
    }

    /// Remove one callee of a registration. Unknown IDs are ignored.
    pub fn unregistered(&mut self, registration: u64) {
        let Some(key) = self.ids.get(&registration).cloned() else {
            return;
        };
        let Some(slot) = self.slots.get_mut(&key) else {
            return;
        };
        if let Some(at) = slot.active.iter().position(|r| r.id == registration) {
            let entry = &mut slot.active[at];
            entry.callees -= 1;
            if entry.callees == 0 {
                slot.active.swap_remove(at);
            }
        }
        self.forget(&key, registration);
    }

    /// Drop grants whose claimant never registered.
    pub fn expire(&mut self, now: Instant) {
        while let Some(entry) = self.grants.first_entry() {
            if entry.get().deadline > now {
                break;
            }
            let (seq, grant) = entry.remove_entry();
            let Some(key) = self.ids.get(&grant.id).cloned() else {
                continue;
            };
            if let Some(slot) = self.slots.get_mut(&key) {
                slot.pending.retain(|p| p.seq != seq);
            }
            self.forget(&key, grant.id);
        }
    }

    /// Drop the unused grants of a node that left the cluster. It forgets its claims when it
    /// restarts, so they must not answer a new claim that reuses a request number.
    pub fn node_gone(&mut self, node: u16) {
        let mut dropped = Vec::new();
        for slot in self.slots.values_mut() {
            slot.pending.retain(|p| {
                let keep = p.node != node;
                if !keep {
                    dropped.push((p.seq, p.id));
                }
                keep
            });
        }
        for (seq, id) in dropped {
            self.grants.remove(&seq);
            if let Some(key) = self.ids.get(&id).cloned() {
                self.forget(&key, id);
            }
        }
    }

    /// When [`Registry::expire`] next has work.
    pub fn deadline(&self) -> Option<Instant> {
        self.grants.first_key_value().map(|(_, grant)| grant.deadline)
    }

    /// The registration that answers calls to `(realm, procedure, match)`.
    pub fn lookup(&mut self, realm: &str, procedure: &str, matching: Match) -> Option<u64> {
        make_key(&mut self.key, realm, procedure, matching);
        self.slots
            .get(self.key.as_slice())
            .and_then(|slot| winner(&slot.active))
            .map(|r| r.id)
    }

    /// Drop `id` once nothing in its slot uses it, and the slot once it is empty.
    fn forget(&mut self, key: &Arc<[u8]>, id: u64) {
        let Some(slot) = self.slots.get(key) else {
            return;
        };
        if !slot.active.iter().any(|r| r.id == id) && !slot.pending.iter().any(|p| p.id == id) {
            self.ids.remove(&id);
        }
        if slot.active.is_empty() && slot.pending.is_empty() {
            self.slots.remove(key);
        }
    }

    /// Allocate a node-qualified ID for a local registration without a claim.
    pub fn next_id(&mut self) -> u64 {
        loop {
            self.counter += 1;
            let mut id = self.counter << 10 | u64::from(self.node);
            if id > MAX_ID {
                self.counter = 1;
                id = 1 << 10 | u64::from(self.node);
            }
            // A restarted node may count into IDs still in use; skip them.
            if !self.ids.contains_key(&id) {
                return id;
            }
        }
    }
}

fn winner(active: &[Active]) -> Option<&Active> {
    active.iter().filter(|r| !r.revoked).min_by_key(|r| r.id)
}

/// `match`, the realm's length, the realm, then the procedure. The length prefix keeps
/// `("a.b", "c")` and `("a", "b.c")` apart without assuming any byte is absent from URIs.
fn make_key(key: &mut Vec<u8>, realm: &str, procedure: &str, matching: Match) {
    key.clear();
    key.push(matching as u8);
    key.extend_from_slice(&(realm.len() as u32).to_le_bytes());
    key.extend_from_slice(realm.as_bytes());
    key.extend_from_slice(procedure.as_bytes());
}
