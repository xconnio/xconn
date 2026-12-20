use xconn_cluster::intern::{self, ENTRY_COST, Interner, MAX_INTERNED, MAX_TABLE_BYTES, Strings};
use xconn_cluster::peer::{Change, Error, PeerState};
use xconn_cluster::wire::{self, DEFAULT_MAX_FRAME, Frame, Invoke, Match, Sid};

/// Decode every frame in `bytes`.
fn frames(bytes: &[u8]) -> Vec<Frame<'_>> {
    let mut at = 0;
    let mut out = Vec::new();
    while at < bytes.len() {
        let (frame, used) = wire::decode(&bytes[at..], DEFAULT_MAX_FRAME).unwrap().unwrap();
        out.push(frame);
        at += used;
    }
    out
}

#[test]
fn interner_defines_each_string_once_in_order() {
    let mut interner = Interner::new();
    let mut out = Vec::new();
    assert_eq!(interner.sid("realm1", &mut out), Sid::Handle(1));
    assert_eq!(interner.sid("com.example.add", &mut out), Sid::Handle(2));
    let defined = out.len();
    assert_eq!(interner.sid("realm1", &mut out), Sid::Handle(1));
    assert_eq!(out.len(), defined, "a known string defines nothing");
    assert_eq!(
        frames(&out),
        [
            Frame::Define { id: 1, value: "realm1" },
            Frame::Define {
                id: 2,
                value: "com.example.add"
            },
        ]
    );

    interner.clear();
    out.clear();
    assert_eq!(interner.sid("com.example.add", &mut out), Sid::Handle(1));
}

#[test]
fn interner_sends_long_strings_and_overflow_inline() {
    let mut interner = Interner::new();
    let mut out = Vec::new();
    let long = "x".repeat(MAX_INTERNED + 1);
    assert_eq!(interner.sid(&long, &mut out), Sid::Inline(&long));
    assert!(out.is_empty());

    let names: Vec<String> = (0..MAX_TABLE_BYTES / (MAX_INTERNED + ENTRY_COST) + 1)
        .map(|n| format!("{n:0>255}"))
        .collect();
    let fit = MAX_TABLE_BYTES / (MAX_INTERNED + ENTRY_COST);
    for (n, name) in names.iter().enumerate() {
        let sid = interner.sid(name, &mut out);
        if n < fit {
            assert_eq!(sid, Sid::Handle(n as u64 + 1));
        } else {
            assert_eq!(sid, Sid::Inline(name.as_str()));
        }
    }
    // Known strings still use their handles once the table is full.
    assert_eq!(interner.sid(&names[0], &mut out), Sid::Handle(1));

    // The peer's table accepts exactly what the interner defined.
    let mut strings = Strings::new();
    for frame in frames(&out) {
        let Frame::Define { id, value } = frame else { panic!() };
        strings.define(id, value).unwrap();
    }
    assert_eq!(strings.resolve(Sid::Handle(fit as u64)), Ok(names[fit - 1].as_str()));
}

#[test]
fn strings_resolve_and_refuse_bad_definitions() {
    let mut strings = Strings::new();
    assert_eq!(strings.define(2, "a"), Err(intern::Error::OutOfOrder(2)));
    strings.define(1, "realm1").unwrap();
    assert_eq!(strings.define(1, "again"), Err(intern::Error::OutOfOrder(1)));
    strings.define(2, "").unwrap();
    assert_eq!(strings.resolve(Sid::Handle(1)), Ok("realm1"));
    assert_eq!(strings.resolve(Sid::Handle(2)), Ok(""));
    assert_eq!(strings.resolve(Sid::Inline("inline")), Ok("inline"));
    assert_eq!(strings.resolve(Sid::Handle(3)), Err(intern::Error::UnknownHandle(3)));
    assert_eq!(strings.resolve(Sid::Handle(0)), Err(intern::Error::UnknownHandle(0)));
    assert_eq!(
        strings.define(3, &"x".repeat(MAX_INTERNED + 1)),
        Err(intern::Error::Full)
    );
    strings.clear();
    assert_eq!(strings.resolve(Sid::Handle(1)), Err(intern::Error::UnknownHandle(1)));
}

#[test]
fn strings_refuse_a_peer_that_defines_too_much() {
    let mut strings = Strings::new();
    let mut id = 0;
    let result = loop {
        id += 1;
        if let Err(err) = strings.define(id, "") {
            break err;
        }
    };
    assert_eq!(result, intern::Error::Full);
    assert_eq!(id as usize, MAX_TABLE_BYTES / ENTRY_COST + 1);
}

fn join(session: u64) -> Frame<'static> {
    Frame::SessionJoin {
        session,
        realm: Sid::Inline("realm1"),
        authid: Sid::Inline("alice"),
        authrole: Sid::Inline("user"),
        authmethod: Sid::Inline("ticket"),
        authprovider: None,
        pubkey: None,
        authextra: None,
    }
}

fn register(registration: u64, callee: u64) -> Frame<'static> {
    Frame::Register {
        realm: Sid::Inline("realm1"),
        registration,
        callee,
        claim: 0,
        procedure: Sid::Inline("com.example.add"),
        matching: Match::Exact,
        invoke: Invoke::RoundRobin,
    }
}

fn subscribe(subscription: u64) -> Frame<'static> {
    Frame::Subscribe {
        realm: Sid::Inline("realm1"),
        subscription,
        topic: Sid::Inline("com.example.topic"),
        matching: Match::Prefix,
    }
}

/// Apply `frames` and describe the changes, in order.
fn apply(state: &mut PeerState, frames: &[Frame<'_>]) -> Vec<String> {
    let mut changes = Vec::new();
    for frame in frames {
        state
            .apply(frame, |change| changes.push(format!("{change:?}")))
            .unwrap();
    }
    changes
}

fn left(session: u64) -> String {
    format!("{:?}", Change::Left { session })
}

fn unregistered(registration: u64, callee: u64) -> String {
    format!("{:?}", Change::Unregistered { registration, callee })
}

fn unsubscribed(subscription: u64) -> String {
    format!("{:?}", Change::Unsubscribed { subscription })
}

#[test]
fn state_frames_become_changes() {
    let mut state = PeerState::new();
    let mut changes = Vec::new();
    let frames = [
        Frame::Define { id: 1, value: "realm1" },
        Frame::Define { id: 2, value: "carol" },
        Frame::SessionJoin {
            session: 5,
            realm: Sid::Handle(1),
            authid: Sid::Handle(2),
            authrole: Sid::Inline("admin"),
            authmethod: Sid::Inline("cryptosign"),
            authprovider: Some(Sid::Inline("static")),
            pubkey: Some("ab12"),
            authextra: Some(&[0x80]),
        },
        Frame::Register {
            realm: Sid::Inline("realm1"),
            registration: 70,
            callee: 5,
            claim: 3,
            procedure: Sid::Inline("com.example.add"),
            matching: Match::Exact,
            invoke: Invoke::RoundRobin,
        },
        subscribe(9),
        Frame::Unregister {
            registration: 70,
            callee: 5,
        },
        Frame::Unsubscribe { subscription: 9 },
        Frame::SessionLeave { session: 5 },
    ];
    for frame in &frames {
        assert!(
            state
                .apply(frame, |change| changes.push(format!("{change:?}")))
                .unwrap()
        );
    }
    let expected = [
        Change::Joined {
            session: 5,
            realm: "realm1",
            authid: "carol",
            authrole: "admin",
            authmethod: "cryptosign",
            authprovider: Some("static"),
            pubkey: Some("ab12"),
            authextra: Some(&[0x80]),
        },
        Change::Registered {
            realm: "realm1",
            registration: 70,
            callee: 5,
            claim: 3,
            procedure: "com.example.add",
            matching: Match::Exact,
            invoke: Invoke::RoundRobin,
        },
        Change::Subscribed {
            realm: "realm1",
            subscription: 9,
            topic: "com.example.topic",
            matching: Match::Prefix,
        },
        Change::Unregistered {
            registration: 70,
            callee: 5,
        },
        Change::Unsubscribed { subscription: 9 },
        Change::Left { session: 5 },
    ];
    assert_eq!(changes, expected.map(|change| format!("{change:?}")));
    assert!(!state.has_session(5));
}

#[test]
fn other_frames_are_not_state() {
    let mut state = PeerState::new();
    let frame = Frame::Ping { token: 1 };
    assert_eq!(state.apply(&frame, |_| panic!("no change")), Ok(false));
}

#[test]
fn leaving_takes_the_session_registrations_with_it() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), register(10, 1), register(11, 1)]);
    let mut changes = apply(&mut state, &[Frame::SessionLeave { session: 1 }]);
    // Each registration is reported before the session itself.
    assert_eq!(changes.pop(), Some(left(1)));
    changes.sort();
    assert_eq!(changes, [unregistered(10, 1), unregistered(11, 1)]);
    let unregister = Frame::Unregister {
        registration: 10,
        callee: 1,
    };
    assert_eq!(state.apply(&unregister, |_| {}), Err(Error::Unknown("callee")));
}

#[test]
fn duplicates_and_unknowns_are_refused() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), register(10, 1), subscribe(9)]);
    let refused = [
        (join(1), Error::Duplicate("session")),
        (register(10, 1), Error::Duplicate("registration")),
        (subscribe(9), Error::Duplicate("subscription")),
        (Frame::SessionLeave { session: 2 }, Error::Unknown("session")),
        (register(10, 2), Error::Unknown("callee")),
        (
            Frame::Unregister {
                registration: 11,
                callee: 1,
            },
            Error::Unknown("registration"),
        ),
        (Frame::Unsubscribe { subscription: 8 }, Error::Unknown("subscription")),
        (Frame::SyncEnd, Error::Sync),
    ];
    for (frame, err) in refused {
        assert_eq!(state.apply(&frame, |_| panic!("no change")), Err(err), "{frame:?}");
    }
    apply(&mut state, &[Frame::SyncStart]);
    assert_eq!(state.apply(&Frame::SyncStart, |_| {}), Err(Error::Sync));
}

#[test]
fn unknown_handles_change_nothing() {
    let mut state = PeerState::new();
    let frame = Frame::SessionJoin {
        session: 1,
        realm: Sid::Handle(1),
        authid: Sid::Inline("alice"),
        authrole: Sid::Inline("user"),
        authmethod: Sid::Inline("ticket"),
        authprovider: None,
        pubkey: None,
        authextra: None,
    };
    assert_eq!(
        state.apply(&frame, |_| panic!("no change")),
        Err(Error::Strings(intern::Error::UnknownHandle(1)))
    );
    assert!(!state.has_session(1));
}

#[test]
fn sync_reports_only_what_changed() {
    let mut state = PeerState::new();
    apply(
        &mut state,
        &[
            join(1),
            join(2),
            register(10, 1),
            register(11, 1),
            subscribe(8),
            subscribe(9),
        ],
    );

    // Reconnect: session 2, registration 11 and subscription 9 are gone; session 3 is new.
    state.reconnected();
    let during = apply(
        &mut state,
        &[Frame::SyncStart, join(1), register(10, 1), subscribe(8), join(3)],
    );
    assert_eq!(during.len(), 1, "only the new session changes before SyncEnd");
    assert!(during[0].starts_with("Joined { session: 3"));
    assert!(state.has_session(2), "stale entries stay until SyncEnd");

    let end = apply(&mut state, &[Frame::SyncEnd]);
    assert_eq!(end, [left(2), unregistered(11, 1), unsubscribed(9)]);
    assert!(state.has_session(1) && state.has_session(3) && !state.has_session(2));

    // After the sync, sending a known entry again is a duplicate.
    assert_eq!(state.apply(&join(1), |_| {}), Err(Error::Duplicate("session")));
}

#[test]
fn deltas_during_a_sync_are_not_reported_twice() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), join(2), register(10, 2)]);
    let changes = apply(
        &mut state,
        &[
            Frame::SyncStart,
            // A stale session leaves before the sync reaches it.
            Frame::SessionLeave { session: 2 },
            join(1),
            Frame::SyncEnd,
        ],
    );
    assert_eq!(changes, [unregistered(10, 2), left(2)]);
}

#[test]
fn a_session_sent_twice_in_one_sync_is_a_duplicate() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), Frame::SyncStart, join(1)]);
    assert_eq!(state.apply(&join(1), |_| {}), Err(Error::Duplicate("session")));
}

#[test]
fn reconnecting_forgets_handles_and_unfinished_syncs() {
    let mut state = PeerState::new();
    apply(
        &mut state,
        &[Frame::Define { id: 1, value: "realm1" }, join(1), Frame::SyncStart],
    );
    state.reconnected();
    assert_eq!(
        state.strings().resolve(Sid::Handle(1)),
        Err(intern::Error::UnknownHandle(1))
    );
    // The unfinished sync is dropped, so a new one may start; the session is still there.
    assert_eq!(apply(&mut state, &[Frame::SyncStart]), Vec::<String>::new());
    assert!(state.has_session(1));
}

#[test]
fn clearing_reports_everything_gone() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), join(2), register(10, 1), subscribe(9)]);
    let mut changes = Vec::new();
    state.clear(|change| changes.push(format!("{change:?}")));
    let at = |change: &String| changes.iter().position(|c| c == change).unwrap();
    assert!(at(&unregistered(10, 1)) < at(&left(1)));
    changes.sort();
    assert_eq!(changes, [left(1), left(2), unregistered(10, 1), unsubscribed(9)]);
    assert!(!state.has_session(1));
    assert_eq!(apply(&mut state, &[join(1)]).len(), 1);
}

#[test]
fn registration_must_be_in_the_callee_realm() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1)]);
    let other_realm = Frame::Register {
        realm: Sid::Inline("realm2"),
        registration: 10,
        callee: 1,
        claim: 0,
        procedure: Sid::Inline("com.example.add"),
        matching: Match::Exact,
        invoke: Invoke::Single,
    };
    assert_eq!(state.apply(&other_realm, |_| panic!("no change")), Err(Error::Realm));
}

#[test]
fn removed_and_added_again_during_a_sync_stays() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), join(2), register(10, 2), subscribe(9)]);
    let changes = apply(
        &mut state,
        &[
            Frame::SyncStart,
            Frame::SessionLeave { session: 1 },
            join(1),
            Frame::Unregister {
                registration: 10,
                callee: 2,
            },
            join(2),
            register(10, 2),
            Frame::Unsubscribe { subscription: 9 },
            subscribe(9),
            Frame::SyncEnd,
        ],
    );
    // Each removal and re-add is reported once, and SyncEnd removes nothing.
    assert_eq!(changes.len(), 6, "{changes:#?}");
    assert!(state.has_session(1) && state.has_session(2));
    let unregister = Frame::Unregister {
        registration: 10,
        callee: 2,
    };
    assert_eq!(apply(&mut state, &[unregister]), [unregistered(10, 2)]);
    assert_eq!(
        apply(&mut state, &[Frame::Unsubscribe { subscription: 9 }]),
        [unsubscribed(9)]
    );
}

#[test]
fn entries_sent_again_still_need_known_handles() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), Frame::SyncStart]);
    let frame = Frame::SessionJoin {
        session: 1,
        realm: Sid::Handle(99),
        authid: Sid::Inline("alice"),
        authrole: Sid::Inline("user"),
        authmethod: Sid::Inline("ticket"),
        authprovider: None,
        pubkey: None,
        authextra: None,
    };
    assert_eq!(
        state.apply(&frame, |_| {}),
        Err(Error::Strings(intern::Error::UnknownHandle(99)))
    );
}

#[test]
fn many_registrations_sync_in_linear_time() {
    const COUNT: u64 = 50_000;
    let mut state = PeerState::new();
    apply(&mut state, &[join(1)]);
    let registrations: Vec<_> = (1..=COUNT).map(|r| register(r, 1)).collect();
    apply(&mut state, &registrations);
    // Send all but the last again: only that one is removed.
    let mut sync = vec![Frame::SyncStart, join(1)];
    sync.extend_from_slice(&registrations[..COUNT as usize - 1]);
    sync.push(Frame::SyncEnd);
    assert_eq!(apply(&mut state, &sync), [unregistered(COUNT, 1)]);
}

#[test]
fn a_session_sent_again_in_another_realm_is_refused() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1)]);
    state.reconnected();
    apply(&mut state, &[Frame::SyncStart]);
    let moved = Frame::SessionJoin {
        session: 1,
        realm: Sid::Inline("realm2"),
        authid: Sid::Inline("alice"),
        authrole: Sid::Inline("user"),
        authmethod: Sid::Inline("ticket"),
        authprovider: None,
        pubkey: None,
        authextra: None,
    };
    assert_eq!(state.apply(&moved, |_| panic!("no change")), Err(Error::Realm));
}

#[test]
fn a_stale_session_removed_at_sync_end_reports_its_registrations() {
    let mut state = PeerState::new();
    apply(&mut state, &[join(1), join(2), register(10, 2)]);
    state.reconnected();
    let changes = apply(&mut state, &[Frame::SyncStart, join(1), Frame::SyncEnd]);
    assert_eq!(changes, [unregistered(10, 2), left(2)]);
}
