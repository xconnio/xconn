#![cfg(all(feature = "router", feature = "json"))]

use serde_json::{Value as Json, json};
use std::{collections::HashMap, sync::Arc, time::Duration};
use wampproto::{
    broker::{Broker, EventHistory, HistoryRule},
    dealer::ConcurrentDealer,
    messages::{cancel::Cancel, message::Message, publish::Publish, types::Value},
    serializers::{codec::Codec, serializer::Serializer},
    types::SessionDetails,
};

fn msg(wire: Json) -> Box<dyn Message> {
    Codec::Json.deserialize(serde_json::to_vec(&wire).unwrap()).unwrap()
}

fn publish(wire: Json) -> Publish {
    *msg(wire).into_any().downcast::<Publish>().unwrap()
}

fn wire(m: &dyn Message) -> Json {
    serde_json::to_value(m.marshal().unwrap()).unwrap()
}

fn session(id: i64) -> SessionDetails {
    SessionDetails::new(id, "realm".into(), format!("user{id}"), "user".into(), false)
}

/// Routes a message as the router does: registrations need exclusive access.
fn handle(
    d: &mut ConcurrentDealer,
    id: i64,
    m: Box<dyn Message>,
) -> Result<Option<wampproto::routing::RoutedMessage>, wampproto::messages::types::Error> {
    if matches!(m.message_type(), Value::Int(64 | 66)) {
        d.registration(id, m).map(Some)
    } else {
        d.receive_message(id, m)
    }
}

fn route(d: &mut ConcurrentDealer, id: i64, input: Json) -> wampproto::routing::RoutedMessage {
    handle(d, id, msg(input)).unwrap().unwrap()
}

#[test]
fn broker_and_dealer_share_session_details_until_removal() {
    let mut broker = Broker::new();
    let mut dealer = ConcurrentDealer::new(false);
    let details = Arc::new(session(1));
    broker.add_shared_session(details.clone()).unwrap();
    dealer.add_shared_session(details.clone()).unwrap();
    assert_eq!(Arc::strong_count(&details), 3);

    broker.remove_session(1).unwrap();
    assert_eq!(Arc::strong_count(&details), 2);
    dealer.remove_session(1).unwrap();
    assert_eq!(Arc::strong_count(&details), 1);
}

#[test]
fn broker_preserves_recipient_snapshots_across_membership_changes() {
    let mut broker = Broker::new();
    for id in 1..=4 {
        broker.add_session(session(id)).unwrap();
    }
    let subscribe = msg(json!([32, 1, {}, "topic"]));
    for id in [3, 1, 2] {
        broker.receive_message(id, subscribe.as_ref()).unwrap();
    }
    let send = |broker: &mut Broker, id| {
        let mut publication = broker
            .receive_publish(id, publish(json!([16, 2, {}, "topic"])))
            .unwrap();
        publication.events.pop().unwrap().recipients
    };
    let snapshot = send(&mut broker, 2);
    // A duplicate subscribe must preserve the existing snapshot.
    broker.receive_message(2, subscribe.as_ref()).unwrap();
    let all = send(&mut broker, 4);
    assert!(std::ptr::eq(
        all.iter().next().unwrap(),
        snapshot.iter().next().unwrap()
    ));
    assert!(send(&mut broker, 3).iter().copied().eq([1, 2]));

    let id = broker.subscriptions().next().unwrap().id;
    broker.receive_message(4, subscribe.as_ref()).unwrap();
    assert!(send(&mut broker, 2).iter().copied().eq([1, 3, 4]));
    broker.remove_session(1).unwrap();
    assert!(send(&mut broker, 2).iter().copied().eq([3, 4]));
    broker.receive_message(3, msg(json!([34, 3, id])).as_ref()).unwrap();
    assert!(send(&mut broker, 2).iter().copied().eq([4]));

    let mut iter = (&snapshot).into_iter();
    assert_eq!(iter.len(), 2);
    assert_eq!(iter.next(), Some(&1));
    assert_eq!(iter.len(), 1);
    assert_eq!(iter.next(), Some(&3));
    assert_eq!(iter.len(), 0);
    assert_eq!(iter.next(), None);
    assert!(all.iter().copied().eq([1, 2, 3]));
}

#[test]
fn broker_shared_pattern_fanout_cleanup_and_acknowledgement() {
    let mut b = Broker::new();
    for id in 1..=3 {
        b.add_session(session(id)).unwrap();
    }
    assert!(b.add_session(session(1)).is_err());
    let exact = b
        .receive_message(1, msg(json!([32, 1, {}, "foo.bar"])).as_ref())
        .unwrap();
    let exact_id = wire(exact.message.as_ref())[2].as_i64().unwrap();
    let prefix = b
        .receive_message(2, msg(json!([32,2,{"match":"prefix"},"foo."])).as_ref())
        .unwrap();
    let prefix_id = wire(prefix.message.as_ref())[2].as_i64().unwrap();
    let shared = b
        .receive_message(3, msg(json!([32,3,{"match":"prefix"},"foo."])).as_ref())
        .unwrap();
    assert_eq!(wire(shared.message.as_ref())[2], prefix_id);
    b.receive_message(3, msg(json!([32,4,{"match":"wildcard"},"foo."])).as_ref())
        .unwrap();
    let publish = || publish(json!([16,5,{"acknowledge":true,"exclude_me":true},"foo.bar",["payload"],{"x":42}]));
    let result = b.receive_publish(1, publish()).unwrap();
    assert_eq!(result.events.len(), 2);
    assert!(result.events.iter().all(|e| e.recipients.iter().all(|id| *id != 1)));
    assert_eq!(wire(result.ack.as_ref().unwrap().message.as_ref())[1], 5);
    for e in &result.events {
        assert_eq!(wire(e.event.as_ref())[4], json!(["payload"]));
        assert_eq!(wire(e.event.as_ref())[5], json!({"x":42}));
    }
    assert_eq!(b.remove_session(2).unwrap(), [(prefix_id, 1)]);
    let result = b.receive_publish(1, publish()).unwrap();
    assert_eq!(result.events.len(), 2);
    assert!(result.events.iter().all(|e| e.recipients.iter().copied().eq([3])));
    let denied = b.receive_message(1, msg(json!([34, 6, prefix_id])).as_ref()).unwrap();
    assert_eq!(wire(denied.message.as_ref())[0], 8);
    b.remove_session(3).unwrap();
    assert!(b.receive_publish(1, publish()).unwrap().events.is_empty());
    assert!(b.has_subscription("foo.bar"));
    b.receive_message(1, msg(json!([34, 7, exact_id])).as_ref()).unwrap();
    assert!(!b.has_subscription("foo.bar"));
    assert!(
        b.receive_message(1, msg(json!([6, {}, "wamp.close.normal"])).as_ref())
            .is_err()
    );
}

#[test]
fn broker_distinguishes_policies_and_discloses_publisher() {
    let mut b = Broker::new();
    b.add_session(session(1)).unwrap();
    for (i, policy) in ["exact", "prefix", "wildcard"].iter().enumerate() {
        b.receive_message(1, msg(json!([32,i+1,{"match":policy},"foo.bar"])).as_ref())
            .unwrap();
    }
    assert_eq!(b.subscriptions().count(), 3);
    b.auto_disclose_publisher(true);
    let p = || publish(json!([16, 10, {"exclude_me": false}, "foo.bar"]));
    let result = b.receive_publish(1, p()).unwrap();
    assert_eq!(result.events.len(), 3);
    for e in result.events {
        let v = wire(e.event.as_ref());
        assert_eq!(v[3]["publisher"], 1);
        assert_eq!(v[3]["publisher_authid"], "user1");
        assert_eq!(v[3]["topic"], "foo.bar");
    }
    b.remove_session(1).unwrap();
    assert_eq!(b.subscriptions().count(), 0);
    assert!(b.receive_publish(1, p()).is_err());
}

#[test]
fn broker_lists_each_matching_subscriber_once() {
    let mut b = Broker::new();
    for id in 1..=3 {
        b.add_session(session(id)).unwrap();
    }
    for (id, policy, topic) in [
        (1, "exact", "foo.bar"),
        (1, "prefix", "foo."),
        (2, "wildcard", "foo..baz"),
        (3, "wildcard", ".bar"),
    ] {
        b.receive_message(id, msg(json!([32,1,{"match":policy},topic])).as_ref())
            .unwrap();
    }
    assert_eq!(b.subscribers("foo.bar").into_iter().collect::<Vec<_>>(), [1, 3]);
    assert_eq!(b.subscribers("foo.x.baz").into_iter().collect::<Vec<_>>(), [1, 2]);
    assert!(b.has_subscriber("foo.bar", 1));
    b.remove_session(1).unwrap();
    assert_eq!(b.subscribers("foo.bar").into_iter().collect::<Vec<_>>(), [3]);
    assert!(b.subscribers("other").is_empty());
    assert!(b.has_subscriber("foo.bar", 2));
    assert!(!b.has_subscriber("foo.bar", 3));
    assert!(!b.has_subscriber("other", 3));
}

#[test]
fn broker_indexes_exact_topics_and_keeps_delivery_order() {
    let mut b = Broker::new();
    for id in 1..=3 {
        b.add_session(session(id)).unwrap();
    }
    let subscribe = |b: &mut Broker, session: i64, policy: &str, topic: &str| {
        let reply = b
            .receive_message(session, msg(json!([32, 1, {"match": policy}, topic])).as_ref())
            .unwrap();
        wire(reply.message.as_ref())[2].as_i64().unwrap()
    };
    for i in 0..100 {
        subscribe(&mut b, 3, "exact", &format!("other.{i}"));
    }
    let wildcard = subscribe(&mut b, 1, "wildcard", "foo.");
    let exact = subscribe(&mut b, 1, "exact", "foo.bar");
    let prefix = subscribe(&mut b, 2, "prefix", "foo.");
    assert_eq!(subscribe(&mut b, 2, "exact", "foo.bar"), exact);
    assert_eq!(subscribe(&mut b, 2, "wildcard", "foo."), wildcard);
    let prefix_bar = subscribe(&mut b, 2, "prefix", "foo.bar");
    assert_ne!(prefix_bar, exact);
    let suffix = subscribe(&mut b, 2, "wildcard", ".bar");
    let partial = subscribe(&mut b, 2, "prefix", "foo.b");
    let all = subscribe(&mut b, 2, "prefix", "");
    assert!(b.has_subscription(""));
    assert!(!b.has_subscription("foo.baz"));
    assert!(b.has_subscriber("unrelated", 3));

    let delivered = |b: &mut Broker| {
        b.receive_publish(3, publish(json!([16, 1, {}, "foo.bar"])))
            .unwrap()
            .events
            .iter()
            .map(|e| {
                (
                    wire(e.event.as_ref())[1].as_i64().unwrap(),
                    e.recipients.iter().copied().collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        delivered(&mut b),
        [
            (wildcard, vec![1, 2]),
            (exact, vec![1, 2]),
            (prefix, vec![2]),
            (prefix_bar, vec![2]),
            (suffix, vec![2]),
            (partial, vec![2]),
            (all, vec![2])
        ]
    );

    // Unsubscribing the last subscriber and session cleanup both leave the exact index.
    b.receive_message(1, msg(json!([34, 2, exact])).as_ref()).unwrap();
    b.remove_session(2).unwrap();
    assert_eq!(delivered(&mut b), [(wildcard, vec![1])]);
    assert!(!b.has_subscription(""));
    assert!(!b.has_subscriber("unrelated", 3));
    assert!(!b.has_subscription("foo.bar"));
    assert!(b.has_subscription("foo."));
    assert!(b.has_subscription("other.99"));
    let renewed = subscribe(&mut b, 1, "exact", "foo.bar");
    assert!(renewed > exact);
    assert_eq!(delivered(&mut b), [(wildcard, vec![1]), (renewed, vec![1])]);
    b.remove_session(3).unwrap();
    assert!(!b.has_subscription("other.0"));
    assert_eq!(b.subscriptions().count(), 2);
}

#[test]
fn broker_keeps_bounded_event_history_per_topic() {
    let mut b = Broker::new();
    b.set_event_history(EventHistory::new().rule(HistoryRule::prefix("foo.").max_samples(2)));
    assert!(b.has_event_history());
    b.add_session(session(1)).unwrap();
    b.add_session(SessionDetails::new(
        2,
        "realm".into(),
        "alice".into(),
        "guest".into(),
        false,
    ))
    .unwrap();
    let sub = |b: &mut Broker, session, options: Json, topic| {
        let routed = b
            .receive_message(session, msg(json!([32, 1, options, topic])).as_ref())
            .unwrap();
        wire(routed.message.as_ref())[2].as_i64().unwrap()
    };
    let exact = sub(&mut b, 1, json!({}), "foo.a");
    let prefix = sub(&mut b, 2, json!({"match": "prefix"}), "foo.");
    let bar = sub(&mut b, 1, json!({}), "bar");
    let events = |b: &Broker, session, subscription, filters: Json| {
        let Value::Dict(filters) = serde_json::from_value::<Value>(filters).unwrap() else {
            unreachable!()
        };
        b.events(session, subscription, &filters)
            .map(|events| serde_json::to_value(events).unwrap())
    };

    for (i, (options, topic)) in [
        (json!({}), "foo.a"),
        (json!({"disclose_me": true}), "foo.b"),
        (json!({"exclude": [2]}), "foo.a"),
        (json!({"eligible_authrole": ["user"]}), "foo.a"),
        (json!({}), "foo.b"),
        (json!({}), "bar"),
        (json!({}), "foo.a"),
    ]
    .into_iter()
    .enumerate()
    {
        b.receive_publish(1, publish(json!([16, 10, options, topic, [i]])))
            .unwrap();
    }

    // Each topic keeps its last two events, `exclude` was not stored and `bar` has no rule.
    let all = events(&b, 1, prefix, json!({})).unwrap();
    assert_eq!(all.as_array().unwrap().len(), 4);
    assert_eq!(
        all.as_array()
            .unwrap()
            .iter()
            .map(|e| e["args"][0].clone())
            .collect::<Vec<_>>(),
        [json!(1), json!(3), json!(4), json!(6)]
    );
    assert_eq!(all[0]["details"]["topic"], "foo.b");
    assert_eq!(all[0]["subscription"], prefix);
    assert_eq!(all[0]["details"]["publisher_authid"], "user1");
    assert!(all[1]["details"].get("publisher").is_none());
    assert!(all[0]["timestamp"].as_str().unwrap().ends_with('Z'));
    assert_eq!(events(&b, 1, bar, json!({})).unwrap(), json!([]));
    // An exact subscription sees only its topic, and authid and authrole lists apply to the reader.
    let exact_events = events(&b, 1, exact, json!({})).unwrap();
    assert_eq!(exact_events.as_array().unwrap().len(), 2);
    assert_eq!(exact_events[0]["details"], json!({}));
    assert_eq!(events(&b, 1, exact, json!({"topic":"foo.b"})).unwrap(), json!([]));
    assert_eq!(events(&b, 2, prefix, json!({})).unwrap().as_array().unwrap().len(), 3);

    let publication = |e: &Json| e["publication"].as_i64().unwrap();
    let (first, last) = (publication(&all[0]), publication(&all[3]));
    let newest = events(&b, 1, prefix, json!({"reverse": true, "limit": 1})).unwrap();
    assert_eq!(publication(&newest[0]), last);
    let after = events(&b, 1, prefix, json!({"after_publication": first, "topic": "foo.a"})).unwrap();
    assert_eq!(after.as_array().unwrap().len(), 2);
    assert_eq!(
        events(
            &b,
            1,
            prefix,
            json!({"until_publication": first, "from_time": all[0]["timestamp"], "until_time": all[0]["timestamp"]})
        )
        .unwrap()
        .as_array()
        .unwrap()
        .len(),
        1
    );
    assert_eq!(
        events(&b, 1, prefix, json!({"before_time": "2000-01-01T00:00:00Z"})).unwrap(),
        json!([])
    );

    for filters in [
        json!({"limit": 0}),
        json!({"reverse": 1}),
        json!({"after_time": "yesterday"}),
        json!({"from_publication": "1"}),
    ] {
        assert_eq!(events(&b, 1, prefix, filters), Err("wamp.error.invalid_argument"));
    }
    assert_eq!(events(&b, 1, 999, json!({})), Err("wamp.error.no_such_subscription"));

    // A topic is read without a subscription, with the same filters and identity lists.
    let by_topic = |session, topic, filters: Json| {
        let Value::Dict(filters) = serde_json::from_value::<Value>(filters).unwrap() else {
            unreachable!()
        };
        b.topic_events(session, topic, &filters)
            .map(|events| serde_json::to_value(events).unwrap())
    };
    let foo_a = by_topic(1, "foo.a", json!({"reverse": true})).unwrap();
    assert_eq!(foo_a.as_array().unwrap().len(), 2);
    assert_eq!(foo_a[0]["args"][0], 6);
    assert!(foo_a[0].get("subscription").is_none());
    assert_eq!(by_topic(2, "foo.a", json!({})).unwrap().as_array().unwrap().len(), 1);
    assert_eq!(by_topic(2, "foo.a", json!({"limit":1})).unwrap()[0]["args"][0], 6);
    assert_eq!(by_topic(1, "foo.b", json!({})).unwrap()[0]["publisher_authid"], "user1");
    assert_eq!(by_topic(1, "foo.", json!({})).unwrap(), json!([]));
    assert_eq!(
        by_topic(1, "foo.a", json!({"limit": 0})),
        Err("wamp.error.invalid_argument")
    );
}

#[test]
fn broker_event_history_expires_after_max_age() {
    let mut b = Broker::new();
    b.set_event_history(
        EventHistory::new()
            .rule(HistoryRule::exact("short").max_age(Duration::from_millis(50)))
            .rule(HistoryRule::exact("long").max_age(Duration::MAX)),
    );
    b.add_session(session(1)).unwrap();
    let mut subscriptions = Vec::new();
    for topic in ["short", "long"] {
        let routed = b.receive_message(1, msg(json!([32, 1, {}, topic])).as_ref()).unwrap();
        subscriptions.push(wire(routed.message.as_ref())[2].as_i64().unwrap());
        b.receive_publish(1, publish(json!([16, 10, {}, topic]))).unwrap();
    }
    std::thread::sleep(Duration::from_millis(100));
    let count = |subscription| b.events(1, subscription, &HashMap::new()).unwrap().len();
    assert_eq!(count(subscriptions[0]), 0);
    assert_eq!(count(subscriptions[1]), 1);
}

#[test]
fn broker_event_history_drops_the_oldest_events_of_the_realm_past_max_bytes() {
    let mut b = Broker::new();
    b.set_event_history(EventHistory::new().rule(HistoryRule::prefix("t.")).max_bytes(4096));
    b.add_session(session(1)).unwrap();
    let routed = b
        .receive_message(1, msg(json!([32, 1, {"match": "prefix"}, "t."])).as_ref())
        .unwrap();
    let subscription = wire(routed.message.as_ref())[2].as_i64().unwrap();
    let stored = |b: &Broker| {
        b.events(1, subscription, &HashMap::new())
            .unwrap()
            .into_iter()
            .map(|e| {
                serde_json::to_value(e).unwrap()["details"]["topic"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };

    // One sample per topic is still unbounded across topics: the budget keeps the newest.
    let filler = "x".repeat(100);
    for i in 0..1000 {
        b.receive_publish(1, publish(json!([16, 10, {}, format!("t.{i}"), [filler]])))
            .unwrap();
    }
    let topics = stored(&b);
    assert!(!topics.is_empty() && topics.len() < 1000);
    assert_eq!(topics.last().unwrap(), "t.999");
    let first = 1000 - topics.len();
    assert_eq!(topics, (first..1000).map(|i| format!("t.{i}")).collect::<Vec<_>>());
    let bytes = b.event_history_bytes();
    assert!(bytes <= 4096);

    // Decoded values can occupy considerably more space than their wire encoding.
    let mut decoded = publish(json!([16, 10, {}, "t.decoded"]));
    decoded.payload =
        wampproto::messages::payload::Payload::new(Some(vec![Value::Null; 4096 / size_of::<Value>() + 1]), None);
    b.receive_publish(1, decoded).unwrap();
    assert_eq!(stored(&b), topics);

    // An event larger than the budget is not kept and drops nothing.
    b.receive_publish(1, publish(json!([16, 10, {}, "t.big", ["x".repeat(8192)]])))
        .unwrap();
    assert_eq!(stored(&b), topics);
    assert_eq!(b.event_history_bytes(), bytes);
}

#[test]
fn event_history_rejects_rules_that_keep_nothing() {
    assert!(!EventHistory::new().is_enabled());
    assert!(EventHistory::new().rule(HistoryRule::exact("a")).validate().is_ok());
    assert!(
        EventHistory::new()
            .rule(HistoryRule::exact("a").max_samples(0))
            .validate()
            .is_err()
    );
    assert!(
        EventHistory::new()
            .rule(HistoryRule::exact("a").max_age(Duration::ZERO))
            .validate()
            .is_err()
    );
    assert!(
        EventHistory::new()
            .rule(HistoryRule::exact("a"))
            .max_bytes(0)
            .validate()
            .is_err()
    );
}

#[test]
fn concurrent_calls_with_the_same_request_id_reach_their_own_callers() {
    let mut dealer = ConcurrentDealer::new(false);
    for id in 1..=34 {
        dealer.add_session(session(id)).unwrap();
    }
    for id in [33, 34] {
        dealer
            .registration(id, msg(json!([64,1,{"invoke":"roundrobin"},"echo"])))
            .unwrap();
    }
    let calls = std::thread::scope(|scope| {
        let dealer = &dealer;
        let handles: Vec<_> = (1..=32)
            .map(|caller| {
                scope.spawn(move || {
                    let out = dealer
                        .receive_message(caller, msg(json!([48, 1, {}, "echo"])))
                        .unwrap()
                        .unwrap();
                    (caller, out.recipient, wire(out.message.as_ref())[1].as_i64().unwrap())
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(calls.iter().filter(|(_, callee, _)| *callee == 33).count(), 16);
    for (caller, callee, invocation) in calls.into_iter().rev() {
        let reply = dealer
            .receive_message(callee, msg(json!([70, invocation, {}])))
            .unwrap()
            .unwrap();
        assert_eq!(reply.recipient, caller);
        assert!(!dealer.has_call(caller, 1));
    }
}

#[test]
fn callee_disconnect_cleans_up_all_shards_without_replying_twice() {
    let mut dealer = ConcurrentDealer::new(false);
    for id in 1..=33 {
        dealer.add_session(session(id)).unwrap();
    }
    dealer.registration(33, msg(json!([64, 1, {}, "echo"]))).unwrap();
    for caller in 1..=32 {
        dealer
            .receive_message(caller, msg(json!([48, 1, {}, "echo"])))
            .unwrap()
            .unwrap();
    }
    let out = dealer.receive_timeout(2, 1).unwrap();
    assert_eq!(wire(out[0].message.as_ref())[2]["reason"], "wamp.error.timeout");
    assert_eq!(wire(out[1].message.as_ref())[4], "wamp.error.timeout");
    let (messages, left) = dealer.remove_session(33).unwrap();
    let mut recipients: Vec<_> = messages.into_iter().map(|out| out.recipient).collect();
    recipients.sort();
    assert!(recipients.into_iter().eq((1..=32).filter(|&id| id != 2)));
    assert_eq!(dealer.pending_invocations(), 0);
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1, 0);
    for caller in 1..=32 {
        assert!(!dealer.has_call(caller, 1));
    }
}

#[test]
fn has_callee_follows_registrations_of_any_match_policy() {
    let mut dealer = ConcurrentDealer::new(false);
    for (id, policy, procedure) in [(1, "exact", "a.b"), (2, "prefix", "foo."), (3, "wildcard", "bar..baz")] {
        dealer.add_session(session(id)).unwrap();
        dealer
            .registration(id, msg(json!([64,1,{"match":policy},procedure])))
            .unwrap();
    }
    for procedure in ["a.b", "foo.bar", "bar.x.baz"] {
        assert!(dealer.has_callee(procedure), "{procedure}");
    }
    assert!(!dealer.has_callee("a.b.c"));
    dealer.remove_session(2).unwrap();
    assert!(!dealer.has_callee("foo.bar"));
}

fn dealer() -> ConcurrentDealer {
    dealer_with(false)
}

fn dealer_with(disclose: bool) -> ConcurrentDealer {
    let mut d = ConcurrentDealer::new(disclose);
    for id in 1..=3 {
        d.add_session(session(id)).unwrap();
    }
    route(&mut d, 2, json!([64, 1, {}, "add"]));
    d
}

#[test]
fn dealer_replies_are_correlated_and_authenticated() {
    let mut d = dealer();
    let invocation = route(&mut d, 1, json!([48,7,{"receive_progress":true},"add",[1,2]]));
    let inv = wire(invocation.message.as_ref())[1].as_i64().unwrap();
    assert_eq!(invocation.recipient, 2);
    assert!(d.receive_message(3, msg(json!([70, inv, {}, ["spoof"]]))).is_err());
    assert_eq!(d.pending_invocations(), 1);
    let progress = route(&mut d, 2, json!([70,inv,{"progress":true},[3]]));
    assert_eq!(progress.recipient, 1);
    assert_eq!(wire(progress.message.as_ref()), json!([50,7,{"progress":true},[3]]));
    assert_eq!(d.pending_invocations(), 1);
    let done = route(&mut d, 2, json!([70, inv, {}, [3]]));
    assert_eq!(wire(done.message.as_ref()), json!([50, 7, {}, [3]]));
    assert_eq!(d.pending_invocations(), 0);
    assert!(d.receive_message(2, msg(json!([70, inv, {}]))).unwrap().is_none());
    let invocation = route(&mut d, 1, json!([48, 8, {}, "add"]));
    let inv = wire(invocation.message.as_ref())[1].as_i64().unwrap();
    let error = route(&mut d, 2, json!([8,68,inv,{"detail":true},"app.error",["bad"],{"x":1}]));
    assert_eq!(
        wire(error.message.as_ref()),
        json!([8,48,8,{"detail":true},"app.error",["bad"],{"x":1}])
    );
}

#[test]
fn dealer_shared_selection_progressive_identity_and_unregister_cleanup() {
    let mut d = ConcurrentDealer::new(false);
    for id in 1..=3 {
        d.add_session(session(id)).unwrap();
    }
    let reg = route(&mut d, 2, json!([64,1,{"invoke":"roundrobin"},"add"]));
    let reg_id = wire(reg.message.as_ref())[2].as_i64().unwrap();
    route(&mut d, 3, json!([64,2,{"invoke":"roundrobin"},"add"]));
    let first = route(&mut d, 1, json!([48,5,{"progress":true},"add",[1]]));
    let inv = wire(first.message.as_ref())[1].as_i64().unwrap();
    assert_eq!(first.recipient, 2);
    let mismatch = route(&mut d, 1, json!([48,5,{"progress":true},"other"]));
    assert_eq!(wire(mismatch.message.as_ref())[4], "wamp.error.invalid_argument");
    for progress in [true, true, false] {
        let part = route(&mut d, 1, json!([48,5,{"progress":progress},"add",[2]]));
        assert_eq!(part.recipient, 2);
        assert_eq!(wire(part.message.as_ref())[1], inv);
    }
    route(&mut d, 2, json!([70, inv, {}, [3]]));
    let next = route(&mut d, 1, json!([48, 6, {}, "add"]));
    assert_eq!(next.recipient, 3);
    route(&mut d, 3, json!([66, 10, reg_id]));
    assert!(d.has_callee("add"));
    let next = route(&mut d, 1, json!([48, 11, {}, "add"]));
    assert_eq!(next.recipient, 2);
    d.remove_session(3).unwrap();
    assert_eq!(d.registrations().next().unwrap().callees, vec![2]);
}

#[test]
fn dealer_cancel_modes_and_late_responses() {
    for mode in ["skip", "killnowait", "kill"] {
        let mut d = dealer();
        let invocation = route(&mut d, 1, json!([48,7,{"receive_progress":true},"add"]));
        let inv = wire(invocation.message.as_ref())[1].as_i64().unwrap();
        let cancel = msg(json!([49,7,{"mode":mode}]));
        let out = d
            .receive_cancel(1, cancel.as_any().downcast_ref::<Cancel>().unwrap())
            .unwrap();
        assert_eq!(out.len(), if mode == "killnowait" { 2 } else { 1 });
        if mode == "kill" {
            assert_eq!(out[0].recipient, 2);
            let result = route(&mut d, 2, json!([70, inv, {}, [3]]));
            assert_eq!(wire(result.message.as_ref())[4], "wamp.error.canceled");
        } else {
            // The call ends with the caller's error, so late replies are discarded.
            assert_eq!(d.pending_invocations(), 0);
            assert!(
                d.receive_message(2, msg(json!([70,inv,{"progress":true},[2]])))
                    .unwrap()
                    .is_none()
            );
            assert!(d.receive_message(2, msg(json!([70, inv, {}, [3]]))).unwrap().is_none());
        }
        assert_eq!(d.pending_invocations(), 0);
    }
}

#[test]
fn timeout_ends_a_call_canceled_with_kill() {
    let mut d = dealer();
    let invocation = route(&mut d, 1, json!([48, 7, {}, "add"]));
    let inv = wire(invocation.message.as_ref())[1].as_i64().unwrap();
    let cancel = msg(json!([49, 7, {"mode": "kill"}]));
    d.receive_cancel(1, cancel.as_any().downcast_ref::<Cancel>().unwrap())
        .unwrap();

    let out = d.receive_timeout(1, 7).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].recipient, 1);
    assert_eq!(wire(out[0].message.as_ref())[4], "wamp.error.timeout");
    assert!(!d.has_call(1, 7));
    // A callee that never replies leaves nothing behind.
    assert_eq!(d.pending_invocations(), 0);
    assert!(d.receive_message(2, msg(json!([70, inv, {}, [3]]))).unwrap().is_none());
    assert!(d.receive_timeout(1, 7).unwrap().is_empty());
}

#[test]
fn dealer_passes_forward_for_only_from_internal_callers() {
    let mut d = dealer();
    let internal = session(4).with_authentication("internal".into(), HashMap::new(), HashMap::new(), String::new());
    d.add_session(internal).unwrap();
    let forward_for = json!([{"session": 9, "authid": "machine-1", "authrole": "resource"}]);
    let inv = route(&mut d, 4, json!([48, 1, {"forward_for": forward_for}, "add"]));
    assert_eq!(wire(inv.message.as_ref())[3]["forward_for"], forward_for);
    route(&mut d, 2, json!([70, wire(inv.message.as_ref())[1], {}]));

    let inv = route(&mut d, 1, json!([48, 2, {"forward_for": forward_for}, "add"]));
    assert!(wire(inv.message.as_ref())[3].get("forward_for").is_none());
}

#[test]
fn dealer_matching_errors_disclosure_and_disconnect_cleanup() {
    let mut d = dealer_with(true);
    let missing = route(&mut d, 1, json!([48, 1, {}, "absent"]));
    assert_eq!(wire(missing.message.as_ref())[4], "wamp.error.no_such_procedure");
    for policy in ["prefix", "wildcard"] {
        let pattern = if policy == "prefix" { "foo." } else { "bar..test" };
        route(&mut d, 2, json!([64,2,{"match":policy},pattern]));
        let uri = if policy == "prefix" {
            "foo.method"
        } else {
            "bar.alpha.test"
        };
        let result = route(&mut d, 1, json!([48, 3, {}, uri]));
        let inv = wire(result.message.as_ref())[1].as_i64().unwrap();
        assert_eq!(wire(result.message.as_ref())[3]["procedure"], uri);
        route(&mut d, 2, json!([70, inv, {}]));
    }
    let inv = route(&mut d, 1, json!([48, 4, {}, "add"]));
    assert_eq!(wire(inv.message.as_ref())[3]["caller_authid"], "user1");
    assert!(wire(inv.message.as_ref())[3].get("caller_pubkey").is_none());

    let key = Value::Str("ab".repeat(32));
    let signed = session(4).with_authentication(
        "cryptosign".into(),
        HashMap::from([("pubkey".into(), key)]),
        HashMap::new(),
        String::new(),
    );
    d.add_session(signed).unwrap();
    let inv = route(&mut d, 4, json!([48, 6, {}, "add"]));
    assert_eq!(wire(inv.message.as_ref())[3]["caller_pubkey"], "ab".repeat(32));
    route(&mut d, 2, json!([70, wire(inv.message.as_ref())[1], {}]));
    let (lost, _) = d.remove_session(2).unwrap();
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].recipient, 1);
    assert_eq!(d.pending_invocations(), 0);
    assert!(!d.has_callee("add"));
    assert!(d.remove_session(2).is_err());
    assert!(d.receive_message(2, msg(json!([48, 5, {}, "add"]))).is_err());
}

#[test]
fn calls_fall_back_to_a_pattern_once_the_exact_registration_ends() {
    let mut d = dealer();
    route(&mut d, 3, json!([64, 1, {"match": "prefix"}, "foo."]));
    let callee = |d: &mut ConcurrentDealer, request: i64| {
        let invocation = route(d, 1, json!([48, request, {}, "foo.bar"]));
        let reply = wire(invocation.message.as_ref())[1].clone();
        route(d, invocation.recipient, json!([70, reply, {}]));
        invocation.recipient
    };

    let registered = route(&mut d, 2, json!([64, 2, {}, "foo.bar"]));
    let registration = wire(registered.message.as_ref())[2].clone();
    assert_eq!(callee(&mut d, 1), 2);
    route(&mut d, 2, json!([66, 3, registration]));
    assert_eq!(callee(&mut d, 2), 3);

    route(&mut d, 2, json!([64, 4, {}, "foo.bar"]));
    assert_eq!(callee(&mut d, 3), 2);
    d.remove_session(2).unwrap();
    assert_eq!(callee(&mut d, 4), 3);
}

#[test]
fn wildcards_match_only_empty_pattern_components() {
    use wampproto::routing::wildcard_match;
    assert!(wildcard_match("foo..method", "foo.bar.method"));
    assert!(!wildcard_match("foo..method", "foo.bar.baz.method"));
    assert!(!wildcard_match("foo..method", "foo.bar.method.extra"));
    assert!(!wildcard_match("foo..method", "foo.bar"));
    assert!(!wildcard_match("foo..method", "foo..method"));
    assert!(wildcard_match("foo..method", "foo.β/γ.method"));
    for literal in ["*", "?", "[a-z]", r"\"] {
        assert!(wildcard_match(literal, literal));
        assert!(!wildcard_match(literal, "a"));
    }
}

#[test]
fn outputs_match_independently_generated_go_router_transcripts() {
    let cases: Json = serde_json::from_str(include_str!("fixtures/router-reference.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let mut b = Broker::new();
        let mut d = ConcurrentDealer::new(true);
        b.auto_disclose_publisher(true);
        for id in 1..=3 {
            b.add_session(session(id)).unwrap();
            d.add_session(session(id)).unwrap();
        }
        // Invocation IDs are the router's choice: map the reference router's IDs to ours.
        let mut invocations: HashMap<i64, Json> = HashMap::new();
        for step in case["steps"].as_array().unwrap() {
            let session = step["session"].as_i64().unwrap();
            let mut input = step["wire"].clone();
            if input[0] == 70 {
                input[1] = invocations[&input[1].as_i64().unwrap()].clone();
            }
            let message = msg(input);
            if case["engine"] == "dealer" {
                let result = handle(&mut d, session, message).unwrap().unwrap();
                let mut sent = wire(result.message.as_ref());
                let expected = &step["deliveries"][0]["wire"];
                if sent[0] == 68 {
                    invocations.insert(expected[1].as_i64().unwrap(), json!(sent[1]));
                    sent[1] = expected[1].clone();
                }
                assert_eq!(json!([{"recipient":result.recipient,"wire":sent}]), step["deliveries"]);
            } else if step["operation"] == "publish" {
                let result = b
                    .receive_publish(session, *message.into_any().downcast::<Publish>().unwrap())
                    .unwrap();
                let deliveries: Vec<_> = result
                    .ack
                    .iter()
                    .map(|r| json!({"recipient":r.recipient,"wire":wire(r.message.as_ref())}))
                    .collect();
                let events: Vec<_> = result
                    .events
                    .iter()
                    .map(
                        |e| json!({"recipients":e.recipients.iter().collect::<Vec<_>>(),"wire":wire(e.event.as_ref())}),
                    )
                    .collect();
                assert_eq!(json!(deliveries), step["deliveries"]);
                assert_eq!(json!(events), step["events"]);
            } else {
                let result = b.receive_message(session, message.as_ref()).unwrap();
                assert_eq!(
                    json!([{"recipient":result.recipient,"wire":wire(result.message.as_ref())}]),
                    step["deliveries"]
                );
            }
        }
    }
}

#[test]
fn caller_disconnect_and_invalid_replies_do_not_leak_pending_calls() {
    let mut d = dealer();
    let r = route(&mut d, 1, json!([48, 1, {}, "add"]));
    let inv = wire(r.message.as_ref())[1].as_i64().unwrap();
    assert!(d.receive_message(2, msg(json!([70,inv,{"progress":true}]))).is_err());
    assert_eq!(d.pending_invocations(), 1);
    let (out, _) = d.remove_session(1).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].recipient, 2);
    assert_eq!(
        wire(out[0].message.as_ref()),
        json!([69,inv,{"mode":"killnowait","reason":"wamp.error.canceled"}])
    );
    assert_eq!(d.pending_invocations(), 0);
}

#[test]
fn dealer_random_policy_always_routes_to_an_attached_registrant() {
    let mut d = ConcurrentDealer::new(false);
    for id in 1..=4 {
        d.add_session(session(id)).unwrap();
    }
    for id in [2, 3, 4] {
        route(&mut d, id, json!([64,id,{"invoke":"random"},"add"]));
    }
    let mut seen = [false; 3];
    for request in 10..138 {
        let out = route(&mut d, 1, json!([48, request, {}, "add"]));
        assert!((2..=4).contains(&out.recipient));
        seen[(out.recipient - 2) as usize] = true;
        let inv = wire(out.message.as_ref())[1].as_i64().unwrap();
        route(&mut d, out.recipient, json!([70, inv, {}]));
    }
    assert_eq!(seen, [true; 3]);

    let reg_id = d.registrations().next().unwrap().id;
    for id in [3, 4] {
        let out = route(&mut d, id, json!([66, 5, reg_id]));
        assert_eq!(wire(out.message.as_ref()), json!([67, 5]));
    }
    for request in 138..142 {
        let out = route(&mut d, 1, json!([48, request, {}, "add"]));
        assert_eq!(out.recipient, 2);
        let inv = wire(out.message.as_ref())[1].as_i64().unwrap();
        route(&mut d, 2, json!([70, inv, {}]));
    }
    assert_eq!(d.pending_invocations(), 0);
    let out = route(&mut d, 1, json!([66, 142, 999]));
    assert_eq!(wire(out.message.as_ref())[4], "wamp.error.no_such_registration");
}

#[test]
fn late_canceled_result_cannot_erase_a_new_call_reusing_the_request_id() {
    for mode in ["skip", "killnowait"] {
        let mut d = dealer();
        let old = route(&mut d, 1, json!([48, 7, {}, "add"]));
        let old_inv = wire(old.message.as_ref())[1].as_i64().unwrap();
        let cancel = msg(json!([49,7,{"mode":mode}]));
        d.receive_cancel(1, cancel.as_any().downcast_ref::<Cancel>().unwrap())
            .unwrap();
        let new = route(&mut d, 1, json!([48, 7, {}, "add"]));
        assert_eq!(wire(new.message.as_ref())[0], 68);
        let new_inv = wire(new.message.as_ref())[1].as_i64().unwrap();
        assert_ne!(old_inv, new_inv);
        assert!(
            d.receive_message(2, msg(json!([70, old_inv, {}, ["old"]])))
                .unwrap()
                .is_none()
        );
        let cancel = msg(json!([49,7,{"mode":"kill"}]));
        let out = d
            .receive_cancel(1, cancel.as_any().downcast_ref::<Cancel>().unwrap())
            .unwrap();
        assert_eq!(wire(out[0].message.as_ref())[1], new_inv);
        let result = route(&mut d, 2, json!([70, new_inv, {}, ["new"]]));
        assert_eq!(wire(result.message.as_ref())[4], "wamp.error.canceled");
        assert_eq!(d.pending_invocations(), 0);
    }
}

#[test]
fn dealer_discards_late_replies_after_caller_disconnect() {
    let mut d = dealer();
    let invocation = route(&mut d, 1, json!([48, 71, {}, "add"]));
    let id = wire(invocation.message.as_ref())[1].as_i64().unwrap();
    let (interrupts, _) = d.remove_session(1).unwrap();
    assert_eq!(interrupts.len(), 1);
    assert_eq!(
        wire(interrupts[0].message.as_ref()),
        json!([69, id, {"mode":"killnowait", "reason":"wamp.error.canceled"}])
    );
    for reply in [json!([70, id, {}, [42]]), json!([8, 68, id, {}, "wamp.error.canceled"])] {
        assert!(d.receive_message(2, msg(reply)).unwrap().is_none());
    }
    assert_eq!(d.pending_invocations(), 0);
    let invocation = route(&mut d, 3, json!([48, 72, {}, "add"]));
    let id = wire(invocation.message.as_ref())[1].as_i64().unwrap();
    assert_eq!(route(&mut d, 2, json!([70, id, {}, [43]])).recipient, 3);
}

#[test]
fn publisher_is_excluded_unless_explicitly_included() {
    let mut broker = Broker::new();
    for id in 1..=2 {
        broker.add_session(session(id)).unwrap();
        broker
            .receive_message(id, msg(json!([32, id, {}, "topic"])).as_ref())
            .unwrap();
    }
    let mut send = |options| {
        let mut publication = broker
            .receive_publish(1, publish(json!([16, 10, options, "topic"])))
            .unwrap();
        publication.events.pop().unwrap().recipients
    };
    let excluded = send(json!({}));
    assert!(excluded.iter().copied().eq([2]));
    assert!(send(json!({"exclude_me": true})).iter().copied().eq([2]));

    let included = send(json!({"exclude_me": false}));
    let mut ids = Vec::new();
    for &id in &included {
        ids.push(id);
    }
    assert_eq!(ids, [1, 2]);
    // Session 2 must still refer to the same cached ID in both deliveries.
    assert!(std::ptr::eq(
        excluded.iter().next().unwrap(),
        included.iter().nth(1).unwrap()
    ));
}

#[test]
fn publisher_identity_filters_intersect_and_exclusions_win() {
    let mut broker = Broker::new();
    for (id, authid, role) in [(1, "publisher", "admin"), (2, "alice", "user"), (3, "bob", "guest")] {
        broker
            .add_session(SessionDetails::new(
                id,
                "realm".into(),
                authid.into(),
                role.into(),
                false,
            ))
            .unwrap();
        broker
            .receive_message(id, msg(json!([32, id, {}, "topic"])).as_ref())
            .unwrap();
    }
    for (filters, expected) in [
        (json!({"exclude_authid": ["alice"]}), vec![3]),
        (json!({}), vec![2, 3]),
        (json!({"exclude_authid": ["alice"]}), vec![3]),
        (json!({"exclude": [3]}), vec![2]),
        (json!({}), vec![2, 3]),
        (json!({"eligible_authid": ["alice"]}), vec![2]),
        (json!({"exclude_authrole": ["guest"]}), vec![2]),
        (json!({"eligible_authrole": ["guest"]}), vec![3]),
        (json!({"eligible_authid": []}), vec![]),
        (json!({"eligible_authrole": ["user", "guest"], "exclude": [2]}), vec![3]),
        (
            json!({"eligible": [2,3], "eligible_authid": ["alice"], "eligible_authrole": ["guest"]}),
            vec![],
        ),
        (
            json!({"eligible_authid": ["alice"], "exclude_authrole": ["user"]}),
            vec![],
        ),
    ] {
        let message = msg(json!([16, 10, filters, "topic"]));
        let publication = broker
            .receive_publish(1, *message.into_any().downcast::<Publish>().unwrap())
            .unwrap();
        let recipients: Vec<_> = publication
            .events
            .iter()
            .flat_map(|event| event.recipients.iter().copied())
            .collect();
        assert_eq!(recipients, expected);
    }
}

#[test]
fn cancellation_errors_are_correlated_to_call() {
    let dealer = dealer();
    for options in [json!({}), json!({"mode": "invalid"})] {
        let message = msg(json!([49, 99, options]));
        let replies = dealer
            .receive_cancel(1, message.as_any().downcast_ref::<Cancel>().unwrap())
            .unwrap();
        assert_eq!(
            wire(replies[0].message.as_ref()),
            json!([8, 48, 99, {}, "wamp.error.invalid_argument"])
        );
    }
}

#[test]
fn completed_progressive_calls_discard_late_inputs_without_retaining_call_records() {
    for completion in ["yield", "error", "departure", "cancel"] {
        let mut dealer = dealer();
        let first = route(&mut dealer, 1, json!([48,7,{"progress":true},"add",[1]]));
        let invocation = wire(first.message.as_ref())[1].as_i64().unwrap();
        match completion {
            "yield" => {
                route(&mut dealer, 2, json!([70, invocation, {}, ["done"]]));
            }
            "error" => {
                route(&mut dealer, 2, json!([8, 68, invocation, {}, "app.failed"]));
            }
            "departure" => {
                dealer.remove_session(2).unwrap();
            }
            "cancel" => {
                let message = msg(json!([49,7,{"mode":"killnowait"}]));
                dealer
                    .receive_cancel(1, message.as_any().downcast_ref::<Cancel>().unwrap())
                    .unwrap();
                dealer.receive_message(2, msg(json!([70, invocation, {}]))).unwrap();
            }
            _ => unreachable!(),
        }
        for progress in [true, false, true] {
            assert!(
                dealer
                    .receive_message(1, msg(json!([48,7,{"progress":progress},"add",[2]])))
                    .unwrap()
                    .is_none(),
                "{completion}"
            );
        }
        assert_eq!(dealer.pending_invocations(), 0);
        if completion == "departure" {
            dealer.add_session(session(2)).unwrap();
            route(&mut dealer, 2, json!([64, 1, {}, "add"]));
        }
        let next = route(&mut dealer, 1, json!([48, 8, {}, "add"]));
        assert_eq!(next.recipient, 2);
        dealer.remove_session(1).unwrap();
        dealer.add_session(session(1)).unwrap();
        assert_eq!(route(&mut dealer, 1, json!([48, 1, {}, "add"])).recipient, 2);
    }
}

#[test]
fn progressive_completion_does_not_expire_after_many_new_calls() {
    let mut dealer = dealer();
    let first = route(&mut dealer, 1, json!([48,1,{"progress":true},"add"]));
    let invocation = wire(first.message.as_ref())[1].as_i64().unwrap();
    route(&mut dealer, 2, json!([70, invocation, {}]));
    for request in 2..5000 {
        let next = route(&mut dealer, 1, json!([48, request, {}, "add"]));
        let invocation = wire(next.message.as_ref())[1].as_i64().unwrap();
        route(&mut dealer, 2, json!([70, invocation, {}]));
    }
    assert!(
        dealer
            .receive_message(1, msg(json!([48, 1, {}, "add"])))
            .unwrap()
            .is_none()
    );
    assert_eq!(dealer.pending_invocations(), 0);
}

#[test]
fn disconnect_after_unsubscribe_leaves_only_current_memberships() {
    let mut broker = Broker::new();
    broker.add_session(session(1)).unwrap();
    for topic in ["old", "current", "current"] {
        let reply = broker.receive_message(1, &*msg(json!([32, 1, {}, topic]))).unwrap();
        if topic == "old" {
            let id = wire(&*reply.message)[2].clone();
            broker.receive_message(1, &*msg(json!([34, 2, id]))).unwrap();
        }
    }
    let current = broker.subscriptions().next().unwrap().id;
    assert_eq!(broker.remove_session(1).unwrap(), [(current, 0)]);
    assert!(!broker.has_subscription("current"));
}

#[test]
fn disconnect_cleans_both_call_roles_and_preserves_unrelated_round_robin() {
    let mut dealer = ConcurrentDealer::new(false);
    for id in 1..=4 {
        dealer.add_session(session(id)).unwrap();
    }
    for id in [2, 3] {
        dealer
            .registration(id, msg(json!([64,1,{"invoke":"roundrobin"},"echo"])))
            .unwrap();
    }
    let old = dealer.registration(1, msg(json!([64, 1, {}, "old"]))).unwrap();
    dealer
        .registration(1, msg(json!([66, 2, wire(&*old.message)[2]])))
        .unwrap();
    dealer.registration(1, msg(json!([64, 3, {}, "own"]))).unwrap();
    let call = |dealer: &ConcurrentDealer, caller, request, procedure: &str| {
        dealer
            .receive_message(caller, msg(json!([48, request, {}, procedure])))
            .unwrap()
            .unwrap()
            .recipient
    };
    assert_eq!(call(&dealer, 1, 4, "echo"), 2);
    assert_eq!(call(&dealer, 1, 5, "own"), 1);
    assert_eq!(call(&dealer, 4, 1, "own"), 1);
    let (messages, left) = dealer.remove_session(1).unwrap();
    assert_eq!(left.len(), 1);
    let mut recipients: Vec<_> = messages.iter().map(|m| m.recipient).collect();
    recipients.sort();
    assert_eq!(recipients, [2, 4]);
    assert_eq!(dealer.pending_invocations(), 0);
    assert_eq!(call(&dealer, 4, 2, "echo"), 3);
    assert!(dealer.remove_session(2).unwrap().0.is_empty());
    assert!(dealer.has_call(4, 2));
    assert_eq!(dealer.remove_session(3).unwrap().0.len(), 1);
}

#[test]
fn out_of_order_replies_and_cancellation_keep_remaining_calls_indexed() {
    let mut dealer = ConcurrentDealer::new(false);
    for id in 1..=2 {
        dealer.add_session(session(id)).unwrap();
    }
    dealer.registration(2, msg(json!([64, 1, {}, "echo"]))).unwrap();
    let call = |request| {
        let out = dealer
            .receive_message(1, msg(json!([48, request, {}, "echo"])))
            .unwrap()
            .unwrap();
        wire(&*out.message)[1].as_i64().unwrap()
    };
    let first = call(1);
    call(2);
    let third = call(3);
    dealer.receive_message(2, msg(json!([70, first, {}]))).unwrap().unwrap();
    call(4);
    assert!(dealer.abandon_call(1, 3).unwrap().is_some());
    assert!(
        dealer
            .receive_message(2, msg(json!([70, third, {}])))
            .unwrap()
            .is_none()
    );
    assert!(dealer.has_call(1, 2));
    assert!(dealer.has_call(1, 4));
    assert_eq!(dealer.remove_session(1).unwrap().0.len(), 2);
    assert_eq!(dealer.pending_invocations(), 0);
    assert!(dealer.remove_session(2).unwrap().0.is_empty());
}

#[test]
fn dealer_prefix_precedence_and_shared_cleanup() {
    let mut d = dealer();
    let mut register = |session, uri: &str, options: Json| {
        let reply = route(&mut d, session, json!([64, 1, options, uri]));
        wire(reply.message.as_ref())[2].as_i64().unwrap()
    };
    let wildcard = register(1, "rpc.", json!({"match":"wildcard"}));
    let short = register(1, "rpc.", json!({"match":"prefix"}));
    let shared = json!({"match":"prefix","invoke":"roundrobin"});
    let long = register(2, "rpc.a", shared.clone());
    assert_eq!(register(3, "rpc.a", shared), long);
    let exact = register(1, "rpc.abc", json!({}));
    let call = |d: &mut ConcurrentDealer, request| {
        let reply = route(d, 1, json!([48, request, {}, "rpc.abc"]));
        let invocation = wire(reply.message.as_ref());
        (reply.recipient, invocation[2].as_i64().unwrap())
    };
    assert_eq!(call(&mut d, 1), (1, exact));
    route(&mut d, 1, json!([66, 2, exact]));
    assert_eq!(call(&mut d, 2), (2, long));
    assert_eq!(call(&mut d, 3), (3, long));
    route(&mut d, 2, json!([66, 3, long]));
    assert_eq!(call(&mut d, 4), (3, long));
    d.remove_session(3).unwrap();
    assert_eq!(call(&mut d, 5), (1, short));
    route(&mut d, 1, json!([66, 4, short]));
    assert_eq!(call(&mut d, 6), (1, wildcard));
}

#[test]
fn dealer_wildcards_follow_registration_order_and_prune_only_unused_branches() {
    use wampproto::routing::wildcard_match;

    let mut d = ConcurrentDealer::new(false);
    for id in 1..=3 {
        d.add_session(session(id)).unwrap();
    }
    let mut register = |session, pattern: &str| {
        let request = msg(json!([64, 1, {"match":"wildcard","invoke":"first"}, pattern]));
        let reply = d.registration(session, request).unwrap();
        wire(reply.message.as_ref())[2].as_i64().unwrap()
    };
    let mut patterns = Vec::new();
    for pattern in ["a..c", ".b.c", "a.", "a..", "a..c.", "..c", "*.b.", "a.b.c"] {
        patterns.push((register(1, pattern), pattern));
    }
    assert_eq!(register(2, "a..c"), patterns[0].0);
    let check = |d: &ConcurrentDealer, patterns: &[(i64, &str)]| {
        for uri in [
            "a.b.c", "a.β.c", "a.b", "a.b.c.d", "a..c", "*.b.d", "x.b.c", "a", "a.b.d",
        ] {
            let expected = patterns.iter().find(|(_, p)| wildcard_match(p, uri)).map(|&(id, _)| id);
            assert_eq!(d.has_callee(uri), expected.is_some(), "{uri}");
            let out = d.receive_message(3, msg(json!([48, 1, {}, uri]))).unwrap().unwrap();
            if let Some(id) = expected {
                assert_eq!(wire(out.message.as_ref())[2], id, "{uri}");
                d.abandon_call(3, 1).unwrap();
            } else {
                assert_eq!(wire(out.message.as_ref())[4], "wamp.error.no_such_procedure");
            }
        }
    };
    check(&d, &patterns);
    d.registration(1, msg(json!([66, 2, patterns[0].0]))).unwrap();
    check(&d, &patterns);
    d.remove_session(2).unwrap();
    check(&d, &patterns[1..]);
    for (i, &(id, _)) in patterns.iter().enumerate().skip(1) {
        d.registration(1, msg(json!([66, 3, id]))).unwrap();
        check(&d, &patterns[i + 1..]);
    }
}
