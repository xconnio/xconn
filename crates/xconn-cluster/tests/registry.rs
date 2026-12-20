use std::time::{Duration, Instant};
use xconn_cluster::members::Members;
use xconn_cluster::registry::{Decision, Error as RegistryError, GRANT_TTL, PROCEDURE_ALREADY_EXISTS, Registry};
use xconn_cluster::wire::{Invoke, MAX_ID, Match};

fn members(local: u16, live: &[u16]) -> Members {
    let mut members = Members::new(local);
    for &node in live {
        members.add(node);
    }
    members
}

fn uri(n: usize) -> String {
    format!("com.example.proc{n}")
}

#[test]
fn every_node_computes_the_same_owner() {
    let nodes = [1, 4, 9, 300, 1023];
    let views: Vec<Members> = nodes.iter().map(|&local| members(local, &nodes)).collect();
    for n in 0..500 {
        let owner = views[0].owner("realm1", &uri(n));
        assert!(views.iter().all(|view| view.owner("realm1", &uri(n)) == owner));
    }
}

#[test]
fn the_owner_hash_is_fixed() {
    // Part of the protocol: nodes on different versions must agree.
    let view = members(1, &[1, 2, 3, 4, 5]);
    let owners: Vec<u16> = (0..8).map(|n| view.owner("realm1", &uri(n))).collect();
    assert_eq!(owners, OWNERS);
    assert_ne!(view.owner("a.b", "c"), 0);
}

// Computed separately from the documented hash: FNV-1a 64 over `realm 0xff procedure`, then
// SplitMix64 of that XOR the node ID; the highest score wins.
const OWNERS: [u16; 8] = [1, 3, 3, 4, 5, 5, 2, 1];

#[test]
fn only_the_lost_nodes_uris_move() {
    let mut view = members(1, &[1, 2, 3, 4, 5]);
    let before: Vec<u16> = (0..5000).map(|n| view.owner("realm1", &uri(n))).collect();
    for node in 1..=5 {
        let share = before.iter().filter(|&&owner| owner == node).count();
        assert!((700..1300).contains(&share), "node {node} owns {share} of 5000");
    }
    assert!(view.remove(3));
    for (n, &owner) in before.iter().enumerate() {
        let now = view.owner("realm1", &uri(n));
        if owner == 3 {
            assert_ne!(now, 3);
        } else {
            assert_eq!(now, owner, "uri {n} moved");
        }
    }
}

#[test]
fn membership_changes() {
    let mut view = Members::new(2);
    assert!(view.add(5));
    assert!(!view.add(5));
    assert!(view.add(1));
    assert_eq!(view.live(), &[1, 2, 5]);
    assert!(!view.remove(2), "the local node stays");
    assert!(view.remove(5));
    assert!(!view.remove(5));
    assert!(!view.contains(5));
    assert_eq!(view.owner("realm1", "x"), view.owner("realm1", "x"));
}

const P: &str = "p";
const R: &str = "realm1";
const EXACT: Match = Match::Exact;
const DENY: Decision = Decision::Deny(PROCEDURE_ALREADY_EXISTS);

fn grant(registry: &mut Registry, from: u16, request: u64, invoke: Invoke, now: Instant) -> u64 {
    match registry.decide(from, request, R, P, EXACT, invoke, now) {
        Decision::Grant(id) => id,
        deny => panic!("claim {from}/{request} was denied: {deny:?}"),
    }
}

/// Register one callee without a claim and return what it revoked.
fn register(registry: &mut Registry, node: u16, id: u64, invoke: Invoke) -> Vec<u64> {
    claimed(registry, node, 0, id, invoke)
}

/// Register one callee using claim `claim` and return what it revoked.
fn claimed(registry: &mut Registry, node: u16, claim: u64, id: u64, invoke: Invoke) -> Vec<u64> {
    let mut revoked = Vec::new();
    registry
        .registered(node, claim, id, R, P, EXACT, invoke, |id| revoked.push(id))
        .unwrap();
    revoked
}

#[test]
fn a_single_registration_denies_later_claims_even_before_it_registers() {
    let now = Instant::now();
    let mut registry = Registry::new(3, 0);
    let id = grant(&mut registry, 1, 1, Invoke::Single, now);
    assert_eq!(id & 0x3ff, 3, "the owner's node ID is in the low bits");
    assert!(id <= MAX_ID);
    assert_eq!(registry.decide(2, 1, R, P, EXACT, Invoke::Single, now), DENY);
    // Another session on the claimant's node is a different claim.
    assert_eq!(registry.decide(1, 2, R, P, EXACT, Invoke::Single, now), DENY);
    assert_eq!(registry.lookup(R, P, EXACT), None, "no callee yet");
    assert!(claimed(&mut registry, 1, 1, id, Invoke::Single).is_empty());
    assert_eq!(registry.decide(2, 2, R, P, EXACT, Invoke::RoundRobin, now), DENY);
    assert_eq!(registry.lookup(R, P, EXACT), Some(id));
}

#[test]
fn shared_registrations_join_with_the_same_invoke_policy() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let first = grant(&mut registry, 1, 1, Invoke::RoundRobin, now);
    assert_eq!(grant(&mut registry, 2, 1, Invoke::RoundRobin, now), first);
    assert_eq!(registry.decide(2, 2, R, P, EXACT, Invoke::Random, now), DENY);
}

#[test]
fn uris_are_keyed_by_realm_procedure_and_match() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let mut ids = Vec::new();
    for (realm, procedure, matching) in [
        ("a.b", "c", Match::Exact),
        ("a", "b.c", Match::Exact),
        ("a.b", "c", Match::Prefix),
        ("a.b", "c", Match::Wildcard),
    ] {
        let Decision::Grant(id) = registry.decide(1, 1, realm, procedure, matching, Invoke::Single, now) else {
            panic!("{realm} {procedure} {matching:?} was denied");
        };
        ids.push(id);
    }
    ids.dedup();
    assert_eq!(ids.len(), 4);
}

#[test]
fn the_last_callee_leaving_frees_the_uri() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let id = grant(&mut registry, 2, 1, Invoke::First, now);
    claimed(&mut registry, 2, 1, id, Invoke::First);
    assert_eq!(grant(&mut registry, 3, 1, Invoke::First, now), id);
    claimed(&mut registry, 3, 1, id, Invoke::First);
    registry.unregistered(id);
    assert_eq!(registry.lookup(R, P, EXACT), Some(id));
    registry.unregistered(id);
    assert_eq!(registry.lookup(R, P, EXACT), None);
    registry.unregistered(id);
    assert_ne!(grant(&mut registry, 2, 2, Invoke::Single, now), id);
    assert_eq!(registry.deadline(), Some(now + GRANT_TTL), "used grants left the queue");
}

#[test]
fn an_unused_grant_expires() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    grant(&mut registry, 2, 1, Invoke::Single, now);
    assert_eq!(registry.deadline(), Some(now + GRANT_TTL));
    registry.expire(now + GRANT_TTL - Duration::from_millis(1));
    assert_eq!(registry.decide(3, 1, R, P, EXACT, Invoke::Single, now), DENY);
    registry.expire(now + GRANT_TTL);
    assert_eq!(registry.deadline(), None);
    let next = grant(&mut registry, 3, 1, Invoke::Single, now);

    // A grant that was used stays after its deadline.
    claimed(&mut registry, 3, 1, next, Invoke::Single);
    registry.expire(now + 2 * GRANT_TTL);
    assert_eq!(registry.lookup(R, P, EXACT), Some(next));
}

#[test]
fn a_split_keeps_the_lowest_registration_id() {
    let mut registry = Registry::new(1, 0);
    let (low, high) = (1 << 10 | 2, 7 << 10 | 1);
    assert!(register(&mut registry, 1, high, Invoke::Single).is_empty());
    assert_eq!(register(&mut registry, 2, low, Invoke::Single), [high]);
    assert_eq!(registry.lookup(R, P, EXACT), Some(low));
    // Another callee for the loser is revoked too.
    assert_eq!(register(&mut registry, 3, high, Invoke::Single), [high]);

    // The loser's callees unregister; the winner stays.
    registry.unregistered(high);
    registry.unregistered(high);
    assert_eq!(registry.lookup(R, P, EXACT), Some(low));
    registry.unregistered(low);
    assert_eq!(registry.lookup(R, P, EXACT), None);
}

#[test]
fn an_unused_grant_cannot_revoke_a_live_registration() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let unused = grant(&mut registry, 2, 1, Invoke::Single, now);
    // A registration from another owner, with a higher ID, has a callee.
    let live = unused + (1 << 20);
    assert!(register(&mut registry, 3, live, Invoke::Single).is_empty());
    assert_eq!(registry.lookup(R, P, EXACT), Some(live));
    registry.expire(now + GRANT_TTL);
    assert_eq!(registry.lookup(R, P, EXACT), Some(live));
}

#[test]
fn a_late_register_for_a_losing_grant_is_revoked() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let late = grant(&mut registry, 2, 1, Invoke::Single, now);
    // A lower registration from another owner gets a callee first.
    let low = 1 << 10 | 9;
    assert!(low < late);
    assert!(register(&mut registry, 3, low, Invoke::Single).is_empty());
    // Then the delayed Register for the grant arrives.
    assert_eq!(register(&mut registry, 2, late, Invoke::Single), [late]);
    assert_eq!(registry.lookup(R, P, EXACT), Some(low));
}

#[test]
fn a_registration_id_cannot_move_to_another_uri() {
    let mut registry = Registry::new(1, 0);
    let id = 5 << 10 | 2;
    register(&mut registry, 2, id, Invoke::Single);
    assert_eq!(
        registry.registered(2, 0, id, R, "q", EXACT, Invoke::Single, |_| panic!()),
        Err(RegistryError::Collision)
    );
    assert_eq!(registry.lookup(R, "q", EXACT), None);
    assert_eq!(registry.lookup(R, P, EXACT), Some(id));

    // A granted ID collides too.
    let now = Instant::now();
    let Decision::Grant(granted) = registry.decide(1, 1, R, "r", EXACT, Invoke::Single, now) else {
        panic!();
    };
    assert_eq!(
        registry.registered(2, 0, granted, R, "s", EXACT, Invoke::Single, |_| panic!()),
        Err(RegistryError::Collision)
    );
}

#[test]
fn a_restarted_owner_does_not_reuse_ids() {
    let now = Instant::now();
    let first = |incarnation| grant(&mut Registry::new(4, incarnation), 4, 1, Invoke::Single, now);
    // Each run starts counting somewhere else, so IDs a peer has not synced back yet are safe.
    assert_ne!(first(1), first(2));
    for id in [first(1), first(2)] {
        assert_eq!(id & 0x3ff, 4);
        assert!(id <= MAX_ID);
    }

    // IDs the registry already knows are skipped.
    let mut registry = Registry::new(4, 1);
    registry
        .registered(4, 0, first(1), R, "old", EXACT, Invoke::Single, |_| panic!())
        .unwrap();
    assert_ne!(grant(&mut registry, 4, 1, Invoke::Single, now), first(1));
}

#[test]
fn a_claim_asked_again_gets_the_same_grant_once() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let id = grant(&mut registry, 2, 7, Invoke::Single, now);
    // The answer was lost and the claim came back after a reroute.
    assert_eq!(grant(&mut registry, 2, 7, Invoke::Single, now), id);
    assert_eq!(registry.decide(3, 7, R, P, EXACT, Invoke::Single, now), DENY);
    // The retry added no second grant: once the only callee leaves, the URI is free.
    claimed(&mut registry, 2, 7, id, Invoke::Single);
    registry.unregistered(id);
    assert_eq!(registry.lookup(R, P, EXACT), None);
    assert_eq!(registry.deadline(), None);
    assert_ne!(grant(&mut registry, 3, 1, Invoke::Single, now), id);
}

#[test]
fn an_expiring_grant_leaves_a_newer_one_from_the_same_node() {
    let t0 = Instant::now();
    let mut registry = Registry::new(1, 0);
    let id = grant(&mut registry, 2, 1, Invoke::RoundRobin, t0);
    claimed(&mut registry, 2, 1, id, Invoke::RoundRobin);
    // A second grant to the same node, then the first callee leaves.
    let t9 = t0 + Duration::from_secs(9);
    assert_eq!(grant(&mut registry, 2, 2, Invoke::RoundRobin, t9), id);
    registry.unregistered(id);
    // The first grant's deadline passes; the second one still reserves the URI.
    registry.expire(t0 + GRANT_TTL);
    assert_eq!(registry.decide(3, 1, R, P, EXACT, Invoke::Random, t9), DENY);
    registry.expire(t9 + GRANT_TTL);
    assert_ne!(grant(&mut registry, 3, 2, Invoke::Random, t9), id);
}

#[test]
fn without_a_live_registration_claims_follow_the_lowest_grant() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let high = grant(&mut registry, 2, 1, Invoke::Single, now);
    // A lower registration from another owner gets a callee; a round-robin claim joins it.
    let low = 1 << 10 | 9;
    assert!(low < high);
    assert!(register(&mut registry, 3, low, Invoke::RoundRobin).is_empty());
    assert_eq!(grant(&mut registry, 4, 1, Invoke::RoundRobin, now), low);
    registry.unregistered(low);
    // Both are now only granted; the lower one, which would win, decides every time.
    for request in 2..10 {
        assert_eq!(grant(&mut registry, 5, request, Invoke::RoundRobin, now), low);
        assert_eq!(registry.decide(6, request, R, P, EXACT, Invoke::Single, now), DENY);
    }
}

#[test]
fn a_reused_request_number_with_another_policy_is_a_new_claim() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let old = grant(&mut registry, 2, 1, Invoke::Single, now);
    // Node 2 restarted and counts claims from 1 again.
    assert_eq!(registry.decide(2, 1, R, P, EXACT, Invoke::RoundRobin, now), DENY);
    // Once node 2 has left, its old grants no longer reserve anything.
    registry.node_gone(2);
    assert_eq!(registry.deadline(), None);
    let new = grant(&mut registry, 2, 1, Invoke::RoundRobin, now);
    assert_ne!(new, old);
}

#[test]
fn a_revoked_registration_never_takes_over() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let (low, high) = (1 << 10 | 2, 7 << 10 | 3);
    register(&mut registry, 3, high, Invoke::RoundRobin);
    assert_eq!(register(&mut registry, 2, low, Invoke::RoundRobin), [high]);
    // The winner leaves before the loser's host has removed it.
    registry.unregistered(low);
    assert_eq!(registry.lookup(R, P, EXACT), None);
    let next = grant(&mut registry, 4, 1, Invoke::RoundRobin, now);
    assert_ne!(next, high);
    // The new registration is not judged against the revoked one.
    assert!(register(&mut registry, 4, next, Invoke::RoundRobin).is_empty());
    assert_eq!(registry.lookup(R, P, EXACT), Some(next));
    registry.unregistered(high);
    assert_eq!(registry.lookup(R, P, EXACT), Some(next));
}

#[test]
fn a_register_releases_only_its_own_grant() {
    let t0 = Instant::now();
    let mut registry = Registry::new(1, 0);
    // Claim 1 is granted and abandoned; claim 2 gets the same registration later.
    let id = grant(&mut registry, 2, 1, Invoke::RoundRobin, t0);
    let t9 = t0 + Duration::from_secs(9);
    assert_eq!(grant(&mut registry, 2, 2, Invoke::RoundRobin, t9), id);
    // Claim 2 registers and its callee leaves again.
    claimed(&mut registry, 2, 2, id, Invoke::RoundRobin);
    registry.unregistered(id);
    // Claim 1's grant expires on time and frees the URI.
    registry.expire(t0 + GRANT_TTL);
    assert_eq!(registry.deadline(), None);
    assert_ne!(grant(&mut registry, 3, 1, Invoke::Single, t9), id);
}

#[test]
fn a_register_without_a_claim_releases_no_grant() {
    let now = Instant::now();
    let mut registry = Registry::new(1, 0);
    let id = grant(&mut registry, 2, 1, Invoke::RoundRobin, now);
    // Sent in a sync, so it names no claim; the grant stays until it is used or expires.
    register(&mut registry, 2, id, Invoke::RoundRobin);
    assert_eq!(registry.deadline(), Some(now + GRANT_TTL));
    claimed(&mut registry, 2, 1, id, Invoke::RoundRobin);
    assert_eq!(registry.deadline(), None);
}
