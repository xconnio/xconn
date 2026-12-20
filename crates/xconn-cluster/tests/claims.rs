use std::time::Instant;
use xconn_cluster::calls::Calls;
use xconn_cluster::claims::{Claims, Reroute, Step};
use xconn_cluster::members::Members;
use xconn_cluster::registry::{Decision, Registry};
use xconn_cluster::wire::{Invoke, Match};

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

/// A procedure that `owner` owns in `members`.
fn owned_by(members: &Members, owner: u16) -> String {
    (0..)
        .map(uri)
        .find(|procedure| members.owner("realm1", procedure) == owner)
        .unwrap()
}

#[test]
fn a_claim_for_a_local_uri_is_decided_at_once() {
    let now = Instant::now();
    let view = members(1, &[1, 2]);
    let mut registry = Registry::new(1, 0);
    let mut claims = Claims::new();
    let procedure = owned_by(&view, 1);
    let step = claims.claim(
        &view,
        &mut registry,
        "realm1",
        &procedure,
        Match::Exact,
        Invoke::Single,
        "ctx",
        now,
    );
    let Step::Done {
        context: "ctx",
        decision: Decision::Grant(_),
    } = step
    else {
        panic!("{step:?}");
    };
    assert!(claims.is_empty());
}

#[test]
fn a_remote_claim_takes_only_its_owners_answer() {
    let now = Instant::now();
    let view = members(1, &[1, 2, 3]);
    let mut registry = Registry::new(1, 0);
    let mut claims = Claims::new();
    let procedure = owned_by(&view, 2);
    let step = claims.claim(
        &view,
        &mut registry,
        "realm1",
        &procedure,
        Match::Exact,
        Invoke::Single,
        7,
        now,
    );
    let Step::Send { node: 2, request } = step else {
        panic!("{step:?}");
    };
    assert_eq!(claims.answered(3, request), None);
    assert_eq!(claims.answered(2, request + 1), None);
    assert_eq!(claims.answered(2, request), Some(7));
    assert_eq!(claims.answered(2, request), None);
}

#[test]
fn claims_follow_their_owner() {
    let now = Instant::now();
    let mut view = members(1, &[1, 2, 3]);
    let mut registry = Registry::new(1, 0);
    let mut claims = Claims::new();

    // Owned by 2 now, and by 3 once 2 is gone.
    let to_three = (0..)
        .map(uri)
        .find(|p| view.owner("realm1", p) == 2 && members(1, &[1, 3]).owner("realm1", p) == 3)
        .unwrap();
    // Owned by 2 now, and by this node once 2 is gone.
    let to_local = (0..)
        .map(uri)
        .find(|p| view.owner("realm1", p) == 2 && members(1, &[1, 3]).owner("realm1", p) == 1)
        .unwrap();
    // Owned by 3, and untouched by 2 leaving.
    let stays = owned_by(&view, 3);

    let send = |claims: &mut Claims<&'static str>, registry: &mut Registry, p: &str, ctx| match claims.claim(
        &view,
        registry,
        "realm1",
        p,
        Match::Exact,
        Invoke::Single,
        ctx,
        now,
    ) {
        Step::Send { request, .. } => request,
        step => panic!("{step:?}"),
    };
    let moved = send(&mut claims, &mut registry, &to_three, "three");
    let _local = send(&mut claims, &mut registry, &to_local, "local");
    let _stays = send(&mut claims, &mut registry, &stays, "stays");

    view.remove(2);
    let mut sent = Vec::new();
    let mut done = Vec::new();
    claims.reroute(&view, &mut registry, now, |step| match step {
        Reroute::Send {
            node,
            request,
            realm,
            procedure,
            ..
        } => sent.push((node, request, realm.to_owned(), procedure.to_owned())),
        Reroute::Done { context, decision } => done.push((context, decision)),
    });
    assert_eq!(sent, [(3, moved, "realm1".to_owned(), to_three.clone())]);
    assert!(matches!(done.as_slice(), [("local", Decision::Grant(_))]), "{done:?}");
    assert_eq!(claims.len(), 2);

    // The old owner's late answer is ignored; the new owner's counts.
    assert_eq!(claims.answered(2, moved), None);
    assert_eq!(claims.answered(3, moved), Some("three"));

    // A node joining takes over some URIs too.
    view.add(9);
    let mut moved_to_nine = 0;
    claims.reroute(&view, &mut registry, now, |step| {
        if let Reroute::Send { node: 9, .. } = step {
            moved_to_nine += 1;
        }
    });
    assert!(moved_to_nine <= 1);
}

#[test]
fn link_calls_map_answers_back() {
    let mut calls = Calls::new();
    let a = calls.start(("session1", 10));
    let b = calls.start(("session2", 11));
    assert_ne!(a, b);
    assert_eq!(calls.progress(a), Some(&("session1", 10)));
    assert_eq!(calls.finish(a), Some(("session1", 10)));
    assert_eq!(calls.finish(a), None, "a late answer finds nothing");
    assert_eq!(calls.progress(a), None);
    let c = calls.start(("session3", 12));
    assert!(c > b, "numbers are never reused");
    let mut failed: Vec<_> = calls.drain().collect();
    failed.sort();
    assert_eq!(failed, [("session2", 11), ("session3", 12)]);
    assert!(calls.is_empty());
}
