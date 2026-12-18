#![cfg(feature = "router")]
//! Guards that decide who may subscribe to a topic.
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use wampproto::messages::{
    call::Call, cancel::Cancel, error::Error as ProtocolError, message::Message, payload::Payload as MessagePayload,
    subscribe::Subscribe, yield_::Yield,
};
use xconn_core::{
    Codec, Error, Payload, Result as RpcResult, Serializer, SubscriptionGuardRequest, Value,
    router::{Action, EventHistory, HistoryRule, Permission, RealmConfig, Router},
    session::Session,
};

const DENIED: &str = "wamp.error.authorization_failed";
const OVERLAP: &str = "io.xconn.error.guard_overlap";
const ORDERS: &str = "com.example.orders.";
const ORDER: &str = "com.example.orders.123";
const PROCEDURE: &str = "io.xconn.guard.subscription.";

/// A backend that guards `guarded`, and customers that may do anything else.
fn router(guarded: Vec<Permission>) -> Router {
    let mut backend = vec![Permission::all()];
    backend.extend(guarded.into_iter().map(|p| p.allow([Action::Guard])));
    let router = Router::new();
    router
        .add_realm(
            "realm",
            RealmConfig {
                roles: HashMap::from([
                    ("backend".into(), backend),
                    ("customer".into(), vec![Permission::all()]),
                ]),
                event_history: EventHistory::new().rule(HistoryRule::prefix("com.")),
                ..Default::default()
            },
        )
        .unwrap();
    router
}

fn orders() -> Router {
    router(vec![Permission::prefix(ORDERS)])
}

async fn connect(router: &Router, authid: &str, role: &str) -> Session {
    router
        .connect_internal("realm", authid, role, Box::new(Codec::Cbor))
        .await
        .unwrap()
}

/// The error of a subscription, if it was rejected.
async fn subscribe(session: &Session, topic: &str, policy: &str) -> Option<String> {
    session
        .subscribe(topic, |_| async {})
        .option("match", policy)
        .await
        .unwrap()
        .error
        .map(|error| error.uri)
}

async fn guard_error(session: &Session, uri: &str, policy: &str) -> Option<String> {
    let guard = session.guard_subscription(uri, |_| async { true });
    let result = match policy {
        "prefix" => guard.prefix().await,
        "wildcard" => guard.wildcard().await,
        _ => guard.await,
    };
    result.err().and_then(|e: Error| e.application).map(|e| e.uri)
}

async fn has_subscriber(session: &Session, topic: &str) -> bool {
    session.probe(topic).subscribers().await.unwrap()
}

async fn received(events: &mut mpsc::UnboundedReceiver<i64>) -> i64 {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("no event")
        .unwrap()
}

/// Declares a guard of `ORDERS` whose replies are raw RPC results.
async fn raw_guard<F, Fut>(session: &Session, handler: F) -> i64
where
    F: Fn(xconn_core::Invocation) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = RpcResult> + Send + 'static,
{
    let response = session
        .register(&format!("{PROCEDURE}{ORDERS}"), handler)
        .option("match", "prefix")
        .await
        .unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);
    response.registration_id
}

#[tokio::test]
async fn only_the_approved_customer_receives_events() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let publisher = connect(&router, "publisher", "backend").await;
    let (alice, bob) = (
        connect(&router, "alice", "customer").await,
        connect(&router, "bob", "customer").await,
    );
    let (requests, mut asked) = mpsc::unbounded_channel::<SubscriptionGuardRequest>();
    let guard = backend
        .guard_subscription(ORDERS, move |request| {
            let allowed = request.authid == "alice" && request.topic == ORDER;
            requests.send(request).unwrap();
            async move { allowed }
        })
        .prefix()
        .await
        .unwrap();

    assert_eq!(subscribe(&bob, ORDER, "exact").await.as_deref(), Some(DENIED));
    let request = asked.recv().await.unwrap();
    assert_eq!(
        (
            request.topic.as_str(),
            request.authid.as_str(),
            request.authrole.as_str()
        ),
        (ORDER, "bob", "customer")
    );
    assert_eq!(request.session_id, bob.details().id());
    assert!(!has_subscriber(&publisher, ORDER).await);

    let (sender, mut events) = mpsc::unbounded_channel();
    let response = alice
        .subscribe(ORDER, move |event| {
            let _ = sender.send(event.arg_int(0).unwrap());
            async {}
        })
        .await
        .unwrap();
    assert!(response.error.is_none());
    // Approval is for one topic, not for what the guard covers.
    assert!(subscribe(&alice, "com.example.orders.124", "exact").await.is_some());
    publisher.publish(ORDER).arg(1).await.unwrap();
    assert_eq!(received(&mut events).await, 1);

    // Approved subscriptions outlive the guard. New ones need another.
    guard.remove().await.unwrap();
    assert!(subscribe(&alice, ORDER, "exact").await.is_some());
    publisher.publish(ORDER).arg(2).await.unwrap();
    assert_eq!(received(&mut events).await, 2);

    backend
        .guard_subscription(ORDERS, |_| async { true })
        .prefix()
        .await
        .unwrap();
    backend.leave().await.unwrap();
    assert!(subscribe(&bob, ORDER, "exact").await.is_some());
    publisher.publish(ORDER).arg(3).await.unwrap();
    assert_eq!(received(&mut events).await, 3);

    assert_eq!(guard_error(&publisher, ORDERS, "prefix").await, None);
    assert_eq!(subscribe(&bob, ORDER, "exact").await, None);
}

#[tokio::test]
async fn a_guard_grant_applies_before_the_guard_connects() {
    let router = orders();
    router.set_authorizer("realm", Arc::new(|_, _| true)).unwrap();
    for role in ["customer", "backend"] {
        let session = connect(&router, role, role).await;
        assert_eq!(subscribe(&session, ORDER, "exact").await.as_deref(), Some(DENIED));
        assert_eq!(subscribe(&session, "com.", "prefix").await.as_deref(), Some(DENIED));
        assert_eq!(subscribe(&session, "com.other", "exact").await, None);
    }
}

#[tokio::test]
async fn realms_without_a_grant_need_no_guard() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let session = connect(&router, "a", "trusted").await;
    assert_eq!(subscribe(&session, ORDER, "exact").await, None);
    assert_eq!(subscribe(&session, "", "prefix").await, None);
    assert_eq!(guard_error(&session, ORDER, "exact").await.as_deref(), Some(DENIED));
}

#[tokio::test]
async fn a_guard_cannot_grant_what_the_role_lacks() {
    let router = orders();
    router.add_role("realm", "guest".into(), vec![]).unwrap();
    let backend = connect(&router, "backend", "backend").await;
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    backend
        .guard_subscription(ORDERS, move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            async { true }
        })
        .prefix()
        .await
        .unwrap();
    let guest = connect(&router, "guest", "guest").await;
    assert_eq!(subscribe(&guest, ORDER, "exact").await.as_deref(), Some(DENIED));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn declarations_must_be_covered_and_must_not_overlap() {
    let router = router(vec![
        Permission::prefix(ORDERS),
        Permission::wildcard("com.shops..updates"),
    ]);
    router.set_authorizer("realm", Arc::new(|_, _| true)).unwrap();
    let a = connect(&router, "a", "backend").await;
    let b = connect(&router, "b", "backend").await;
    let customer = connect(&router, "c", "customer").await;

    for (uri, policy) in [
        ("com.example.", "prefix"),
        ("com.shops.", "prefix"),
        ("com.other", "exact"),
    ] {
        assert_eq!(guard_error(&a, uri, policy).await.as_deref(), Some(DENIED), "{uri}");
    }
    assert_eq!(guard_error(&customer, ORDER, "exact").await.as_deref(), Some(DENIED));

    assert_eq!(guard_error(&a, ORDER, "exact").await, None);
    for (uri, policy) in [(ORDER, "exact"), (ORDERS, "prefix"), (ORDERS, "wildcard")] {
        assert_eq!(guard_error(&b, uri, policy).await.as_deref(), Some(OVERLAP), "{uri}");
    }
    assert_eq!(guard_error(&b, "com.shops..updates", "wildcard").await, None);
    assert_eq!(guard_error(&b, "com.example.orders.124", "exact").await, None);

    // Only the router calls a guard.
    let call = a.call(&format!("{PROCEDURE}{ORDER}")).await.unwrap();
    assert_eq!(call.error.unwrap().uri, DENIED);
}

#[tokio::test]
async fn patterns_that_could_match_a_guarded_topic_are_refused() {
    let router = router(vec![Permission::wildcard("com.orders..updates")]);
    let backend = connect(&router, "backend", "backend").await;
    let customer = connect(&router, "c", "customer").await;
    for online in [false, true] {
        if online {
            assert_eq!(guard_error(&backend, "com.orders..updates", "wildcard").await, None);
        }
        for (uri, policy) in [("com.orders.", "prefix"), ("com...updates", "wildcard"), ("", "prefix")] {
            assert_eq!(
                subscribe(&customer, uri, policy).await.as_deref(),
                Some(DENIED),
                "{uri}"
            );
        }
        assert_eq!(subscribe(&customer, "com.orders..status", "wildcard").await, None);
        assert_eq!(subscribe(&customer, "com.orders.1.status", "exact").await, None);
    }
    assert_eq!(subscribe(&customer, "com.orders.1.updates", "exact").await, None);
}

#[tokio::test]
async fn only_an_explicit_true_approves() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let customer = connect(&router, "c", "customer").await;
    raw_guard(&backend, |invocation| async move {
        let args = |args| RpcResult {
            args: Some(args),
            ..Default::default()
        };
        let Some(Value::Str(topic)) = invocation.kwargs.get("topic") else {
            panic!("no topic");
        };
        match topic.strip_prefix(ORDERS).unwrap() {
            "true" => args(vec![true.into()]),
            "false" => args(vec![false.into()]),
            "integer" => args(vec![1.into()]),
            "string" => args(vec!["true".into()]),
            "two" => args(vec![true.into(), true.into()]),
            "empty" => RpcResult::default(),
            "kwargs" => RpcResult {
                kwargs: Some(HashMap::from([("extra".into(), true.into())])),
                ..args(vec![true.into()])
            },
            _ => RpcResult::error("com.example.error.database"),
        }
    })
    .await;
    for reply in ["false", "integer", "string", "two", "empty", "kwargs", "error"] {
        let topic = format!("{ORDERS}{reply}");
        assert_eq!(
            subscribe(&customer, &topic, "exact").await.as_deref(),
            Some(DENIED),
            "{reply}"
        );
        assert!(!has_subscriber(&backend, &topic).await, "{reply}");
    }
    assert_eq!(subscribe(&customer, &format!("{ORDERS}true"), "exact").await, None);
}

#[tokio::test]
async fn a_slow_guard_times_out_without_delaying_others() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let slow = connect(&router, "slow", "customer").await;
    let other = connect(&router, "other", "customer").await;
    backend
        .guard_subscription(ORDERS, |request| async move {
            if request.authid == "slow" {
                tokio::time::sleep(Duration::from_secs(6)).await;
            }
            true
        })
        .prefix()
        .await
        .unwrap();
    other
        .register("echo", |_| async { RpcResult::default() })
        .await
        .unwrap();

    let started = Instant::now();
    let pending = {
        let slow = slow.clone();
        tokio::spawn(async move { subscribe(&slow, ORDER, "exact").await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The waiting session, and others, still have their messages handled.
    assert!(slow.call("echo").await.unwrap().error.is_none());
    assert_eq!(subscribe(&other, "com.example.orders.124", "exact").await, None);
    assert!(started.elapsed() < Duration::from_secs(3));

    assert_eq!(pending.await.unwrap().as_deref(), Some(DENIED));
    // The late reply changes nothing.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!has_subscriber(&backend, ORDER).await);
    assert!(backend.connected());
}

#[tokio::test]
async fn pending_requests_end_with_the_guard_or_the_subscriber() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let customer = connect(&router, "c", "customer").await;
    let (sender, mut asked) = mpsc::unbounded_channel();
    let (ended, mut interrupted) = mpsc::unbounded_channel();
    backend
        .register_context(
            format!("{PROCEDURE}{ORDERS}"),
            HashMap::from([("match".into(), "prefix".into())]),
            move |context| {
                sender.send(()).unwrap();
                let (ended, waiting) = (ended.clone(), context.clone());
                tokio::spawn(async move {
                    waiting.cancelled().await;
                    let _ = ended.send(());
                });
                std::future::pending()
            },
        )
        .await
        .unwrap();

    let leaving = connect(&router, "leaving", "customer").await;
    leaving
        .send(&Subscribe {
            request_id: 1,
            options: HashMap::new(),
            topic: ORDER.into(),
        })
        .await
        .unwrap();
    asked.recv().await.unwrap();
    leaving.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), interrupted.recv())
        .await
        .expect("the guard was not interrupted");

    let started = Instant::now();
    let pending = tokio::spawn(async move { subscribe(&customer, ORDER, "exact").await });
    asked.recv().await.unwrap();
    backend.close().await.unwrap();
    assert_eq!(pending.await.unwrap().as_deref(), Some(DENIED));
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn one_session_cannot_queue_unlimited_requests() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let (sender, mut asked) = mpsc::unbounded_channel();
    backend
        .guard_subscription(ORDERS, move |request| {
            let _ = sender.send(request.authid);
            std::future::pending()
        })
        .prefix()
        .await
        .unwrap();
    let greedy = connect(&router, "greedy", "customer").await;
    for request_id in 1..=300 {
        greedy
            .send(&Subscribe {
                request_id,
                options: HashMap::new(),
                topic: ORDER.into(),
            })
            .await
            .unwrap();
    }
    greedy.call("wait.until.handled").await.unwrap();
    let other = connect(&router, "other", "customer").await;
    tokio::spawn(async move { subscribe(&other, ORDER, "exact").await });
    let mut requests = 0;
    while asked.recv().await.unwrap() == "greedy" {
        requests += 1;
    }
    assert_eq!(requests, 256);
}

#[tokio::test]
async fn stored_events_need_approval_too() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let (alice, bob) = (
        connect(&router, "alice", "customer").await,
        connect(&router, "bob", "customer").await,
    );
    backend.publish(ORDER).arg(1).option("acknowledge", true).await.unwrap();
    assert!(alice.history(ORDER).await.is_err());
    backend
        .guard_subscription(ORDERS, |request| async move { request.authid == "alice" })
        .prefix()
        .await
        .unwrap();
    assert_eq!(alice.history(ORDER).await.unwrap().len(), 1);
    assert_eq!(
        bob.history(ORDER).await.unwrap_err().application.unwrap().uri,
        "wamp.error.not_authorized"
    );

    let subscription = alice.subscribe(ORDER, |_| async {}).await.unwrap().subscription_id;
    for (session, allowed) in [(&alice, true), (&bob, false)] {
        let result = session
            .call("wamp.subscription.get_events")
            .arg(subscription)
            .await
            .unwrap();
        assert_eq!(result.error.is_none(), allowed);
    }
}

#[tokio::test]
async fn a_cancelled_history_read_gets_one_answer() {
    let router = orders();
    let backend = connect(&router, "backend", "backend").await;
    let (sender, mut asked) = mpsc::unbounded_channel();
    let (ended, mut interrupted) = mpsc::unbounded_channel();
    backend
        .register_context(
            format!("{PROCEDURE}{ORDERS}"),
            HashMap::from([("match".into(), "prefix".into())]),
            move |context| {
                sender.send(context.request_id).unwrap();
                let ended = ended.clone();
                async move {
                    context.cancelled().await;
                    ended.send(()).unwrap();
                    RpcResult::default()
                }
            },
        )
        .await
        .unwrap();
    let (customer, _) = router
        .connect_internal_peer("realm", "c", "customer", Box::new(Codec::Cbor), 16)
        .await
        .unwrap();
    let send = |message: &dyn Message| customer.write(Codec::Cbor.serialize(message).unwrap());
    let read = async || Codec::Cbor.deserialize(customer.read().await.unwrap()).unwrap();
    let call = |request_id, procedure: &str| Call {
        request_id,
        options: HashMap::new(),
        procedure: procedure.into(),
        payload: MessagePayload::new(Some(vec![ORDER.into()]), None),
    };

    send(&call(42, "io.xconn.history")).await.unwrap();
    let invocation = asked.recv().await.unwrap();
    send(&Cancel {
        request_id: 42,
        options: HashMap::new(),
    })
    .await
    .unwrap();
    let reply = read().await;
    let error = reply.as_any().downcast_ref::<ProtocolError>().unwrap();
    assert_eq!((error.request_id, error.uri.as_str()), (42, "wamp.error.canceled"));
    tokio::time::timeout(Duration::from_secs(2), async { interrupted.recv().await })
        .await
        .expect("the guard was not interrupted");

    // A late approval sends nothing, so the next message answers the next call.
    backend
        .send(&Yield {
            request_id: invocation,
            options: HashMap::new(),
            payload: MessagePayload::new(Some(vec![true.into()]), None),
        })
        .await
        .unwrap();
    assert!(backend.call("sync").await.unwrap().error.is_some());
    send(&call(43, "missing")).await.unwrap();
    let reply = read().await;
    assert_eq!(reply.as_any().downcast_ref::<ProtocolError>().unwrap().request_id, 43);
}

#[tokio::test]
async fn role_changes_update_the_requirement_and_revoke_guards() {
    let router = orders();
    let guard = || vec![Permission::prefix(ORDERS).allow([Action::Guard])];
    router.add_role("realm", "second".into(), guard()).unwrap();
    let backend = connect(&router, "backend", "backend").await;
    let second = connect(&router, "second", "second").await;
    let customer = connect(&router, "c", "customer").await;
    assert_eq!(guard_error(&backend, ORDERS, "prefix").await, None);
    assert_eq!(subscribe(&customer, ORDER, "exact").await, None);

    router.remove_role("realm", "backend").unwrap();
    assert_eq!(subscribe(&customer, ORDER, "exact").await.as_deref(), Some(DENIED));
    assert_eq!(guard_error(&second, ORDERS, "prefix").await, None);
    assert_eq!(subscribe(&customer, ORDER, "exact").await, None);

    router.remove_role("realm", "second").unwrap();
    assert_eq!(subscribe(&customer, ORDER, "exact").await, None);
}
