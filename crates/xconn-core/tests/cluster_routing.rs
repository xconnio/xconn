#![cfg(feature = "cluster")]
use std::time::Duration;
use wampproto::{dealer::InvocationPolicy, routing::MatchPolicy};
use xconn_core::{
    Codec, Result as RpcResult, Router, Session,
    cluster::{Cluster, ClusterConfig, ClusterPeer, NodeState},
};

fn config(node: u16) -> ClusterConfig {
    ClusterConfig::new(node, "test", vec![5; 32], "127.0.0.1:0".parse().unwrap())
}

async fn dial(two: &Cluster) -> (Router, Cluster) {
    let mut cfg = config(1);
    cfg.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
    Router::clustered(cfg).await.unwrap()
}

async fn connect(router: &Router, realm: &str, name: &str) -> Session {
    router
        .connect_internal(realm, name, "trusted", Box::new(Codec::Cbor))
        .await
        .unwrap()
}

async fn wait(router: &Router, node: u16, condition: impl Fn(&NodeState) -> bool) -> NodeState {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(state) = router.peer_state(node)
                && condition(&state)
            {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cluster state did not converge")
}

async fn register(session: &Session) -> i64 {
    let r = session
        .register("test.", |_| async { RpcResult::default() })
        .option("match", "prefix")
        .option("invoke", "roundrobin")
        .send()
        .await
        .unwrap();
    assert!(r.error.is_none());
    r.registration_id
}

async fn subscribe(session: &Session) -> i64 {
    let r = session
        .subscribe("event.", |_| async {})
        .option("match", "prefix")
        .send()
        .await
        .unwrap();
    assert!(r.error.is_none());
    r.subscription_id
}

#[tokio::test]
async fn snapshot_then_deltas_across_realms() {
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    second.add_realm("a", Default::default()).unwrap();
    second.add_realm("b", Default::default()).unwrap();
    let a = connect(&second, "a", "alice").await;
    let reg = register(&a).await;
    let sub = subscribe(&a).await;
    let (first, _one) = dial(&two).await;
    let state = wait(&first, 2, |_| true).await;
    assert_eq!(state.sessions.len(), 1);
    assert_eq!(state.sessions.values().next().unwrap().authid, "alice");
    let entry = state.registrations.values().next().unwrap();
    assert_eq!(entry.matching, MatchPolicy::Prefix);
    assert_eq!(entry.invoke, InvocationPolicy::RoundRobin);
    assert_eq!(state.subscriptions.len(), 1);
    let b = connect(&second, "b", "bob").await;
    register(&b).await;
    subscribe(&b).await;
    let shared = connect(&second, "a", "charlie").await;
    assert_eq!(register(&shared).await, reg);
    assert_eq!(subscribe(&shared).await, sub);
    let state = wait(&first, 2, |s| s.registrations.len() == 3 && s.subscriptions.len() == 2).await;
    assert_eq!(state.sessions.len(), 3);
    a.unsubscribe(sub).await.unwrap();
    a.unregister(reg).await.unwrap();
    let state = wait(&first, 2, |s| s.registrations.len() == 2).await;
    assert_eq!(state.subscriptions.len(), 2);
    shared.leave().await.unwrap();
    let state = wait(&first, 2, |s| s.sessions.len() == 2).await;
    assert_eq!(state.registrations.len(), 1);
    assert_eq!(state.subscriptions.len(), 1);
    assert_eq!(state.subscriptions.values().next().unwrap().realm, "b");
    two.shutdown().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while first.peer_state(2).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_replays_current_state() {
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    let (first, one) = dial(&two).await;
    first.add_realm("a", Default::default()).unwrap();
    let a = connect(&first, "a", "alice").await;
    let reg = register(&a).await;
    wait(&second, 1, |s| s.registrations.len() == 1).await;
    one.link(2).unwrap().close();
    a.unregister(reg).await.unwrap();
    subscribe(&a).await;
    wait(&second, 1, |s| s.registrations.is_empty() && s.subscriptions.len() == 1).await;
}

#[tokio::test]
async fn an_entry_too_large_to_replicate_does_not_break_the_link() {
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    second.add_realm("a", Default::default()).unwrap();
    let a = connect(&second, "a", "alice").await;
    // Larger than the 64 KiB every peer accepts: kept local, never sent.
    let huge = format!("event.{}", "x".repeat(70 * 1024));
    let r = a.subscribe(&huge, |_| async {}).send().await.unwrap();
    assert!(r.error.is_none());
    // Node 1 accepts only the smallest frames allowed.
    let mut cfg = config(1);
    cfg.max_frame = 64 * 1024;
    cfg.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
    let (first, _one) = Router::clustered(cfg).await.unwrap();
    wait(&first, 2, |state| state.sessions.len() == 1).await;
    // The link stays up and later changes still arrive.
    subscribe(&a).await;
    let state = wait(&first, 2, |state| state.subscriptions.len() == 1).await;
    assert_eq!(state.subscriptions.values().next().unwrap().topic, "event.");
}

use std::{collections::HashMap, sync::Arc};
use xconn_core::{StreamOptions, Value};
async fn routers() -> (Router, Cluster, Router, Cluster) {
    let (b, two) = Router::clustered(config(2)).await.unwrap();
    let (a, one) = dial(&two).await;
    for router in [&a, &b] {
        router.add_realm("realm", Default::default()).unwrap();
    }
    wait(&a, 2, |_| true).await;
    wait(&b, 1, |_| true).await;
    (a, one, b, two)
}

async fn bounded(future: impl Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(6), future).await.unwrap();
}

#[tokio::test]
async fn owner_serializes_competing_registrations() {
    bounded(async {
        let (a, _one, b, _two) = routers().await;
        let first = connect(&a, "realm", "alice").await;
        let second = connect(&b, "realm", "bob").await;
        let left = first.register("same", |_| async { RpcResult::arg("a") }).send();
        let right = second.register("same", |_| async { RpcResult::arg("b") }).send();
        let (left, right) = tokio::join!(left, right);
        let (left, right) = (left.unwrap(), right.unwrap());
        assert_ne!(left.error.is_some(), right.error.is_some());
        let (winner, caller, node, expected) = if left.error.is_none() {
            (&b, &second, 1, "a")
        } else {
            (&a, &first, 2, "b")
        };
        wait(winner, node, |s| !s.registrations.is_empty()).await;
        let result = caller.call("same").send().await.unwrap();
        assert_eq!(result.args.unwrap(), vec![Value::Str(expected.into())]);
    })
    .await;
}

#[tokio::test]
async fn link_loss_fails_open_calls() {
    bounded(async {
        let (a, one, b, _two) = routers().await;
        let caller = connect(&a, "realm", "alice").await;
        let callee = connect(&b, "realm", "bob").await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        callee
            .register_context("pending", HashMap::new(), move |ctx| {
                let tx = tx.clone();
                async move {
                    tx.send(1).unwrap();
                    ctx.cancelled().await;
                    tx.send(2).unwrap();
                    RpcResult::default()
                }
            })
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 1).await;
        let call = caller.call("pending").stream().await.unwrap();
        assert_eq!(rx.recv().await, Some(1));
        one.link(2).unwrap().close();
        assert!(call.receive().await.is_err());
        assert_eq!(rx.recv().await, Some(2));
    })
    .await;
}

#[tokio::test]
async fn remote_progressive_results_errors_and_cancel() {
    bounded(async {
        let (a, _one, b, _two) = routers().await;
        let callee = connect(&b, "realm", "bob").await;
        let caller = a
            .connect_internal("realm", "alice", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();

        callee
            .register_context("progress", HashMap::new(), |context| async move {
                context
                    .send_progress(vec![Value::Int(1)], HashMap::new())
                    .await
                    .unwrap();
                RpcResult::arg(2)
            })
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 1).await;
        let call = caller.call("progress").stream().await.unwrap();
        assert_eq!(
            call.receive().await.unwrap().unwrap().args.unwrap(),
            vec![Value::Int(1)]
        );
        assert_eq!(
            call.receive().await.unwrap().unwrap().args.unwrap(),
            vec![Value::Int(2)]
        );
        assert!(call.receive().await.unwrap().is_none());
        callee
            .register("error", |_| async { RpcResult::error("example.failed") })
            .send()
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 2).await;
        assert_eq!(
            caller.call("error").send().await.unwrap().error.unwrap().uri,
            "example.failed"
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        callee
            .register_context("wait", HashMap::new(), move |context| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(0);
                    context.cancelled().await;
                    let _ = tx.send(1);
                    RpcResult::arg(0)
                }
            })
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 3).await;
        let call = caller.call("wait").stream().await.unwrap();
        assert_eq!(rx.recv().await, Some(0));
        call.cancel();
        assert!(call.receive().await.is_err());
        assert_eq!(rx.recv().await, Some(1));
        caller.leave().await.unwrap();
        callee.leave().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn remote_progressive_inputs_keep_the_request_id() {
    bounded(async {
        let (a, _one, b, _two) = routers().await;
        let callee = connect(&b, "realm", "bob").await;
        let caller = a
            .connect_internal("realm", "alice", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();

        let total = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let sum = total.clone();
        let (seen, mut received) = tokio::sync::mpsc::unbounded_channel();
        callee
            .register_context("sum", HashMap::new(), move |context| {
                let total = sum.clone();
                let seen = seen.clone();
                async move {
                    if let Some(Value::Int(v)) = context.invocation.args.first() {
                        total.fetch_add(*v, std::sync::atomic::Ordering::SeqCst);
                    }
                    if context.invocation.details.get("progress") == Some(&Value::Bool(true)) {
                        let _ = seen.send(context.request_id);
                        RpcResult::no_result()
                    } else {
                        RpcResult::arg(total.load(std::sync::atomic::Ordering::SeqCst))
                    }
                }
            })
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 1).await;
        let call = caller
            .call("sum")
            .arg(1)
            .stream_with(StreamOptions {
                progressive_input: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let id = received.recv().await.unwrap();
        call.write(vec![Value::Int(2)], HashMap::new()).await.unwrap();
        assert_eq!(received.recv().await.unwrap(), id);
        call.end(vec![Value::Int(3)], HashMap::new()).await.unwrap();
        assert_eq!(
            call.receive().await.unwrap().unwrap().args.unwrap(),
            vec![Value::Int(6)]
        );
        caller.leave().await.unwrap();
        callee.leave().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn shared_registration_and_remote_timeout() {
    bounded(async {
        let (a, _one, b, _two) = routers().await;
        let caller = connect(&a, "realm", "alice").await;
        let callee = connect(&b, "realm", "bob").await;
        let r = register(&callee).await;
        wait(&a, 2, |s| s.registrations.len() == 1).await;
        assert_eq!(register(&caller).await, r);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        callee
            .register_context("slow", HashMap::new(), move |ctx| {
                let tx = tx.clone();
                async move {
                    ctx.cancelled().await;
                    tx.send(()).unwrap();
                    RpcResult::default()
                }
            })
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 2).await;
        let reply = caller.call("slow").option("timeout", 100).send().await.unwrap();
        assert_eq!(reply.error.unwrap().uri, "wamp.error.canceled");
        assert_eq!(rx.recv().await, Some(()));
    })
    .await;
}

#[tokio::test]
async fn an_unrequested_progressive_result_does_not_close_the_link() {
    use wampproto::messages::{
        invocation::Invocation, message::Message, payload::Payload, register::Register, yield_::Yield,
    };
    use xconn_core::Serializer;
    bounded(async {
        let (a, one, b, _two) = routers().await;
        let caller = connect(&a, "realm", "alice").await;
        // A raw callee that answers with progress the caller did not ask for.
        let (peer, _) = b
            .connect_internal_peer("realm", "raw", "trusted", Box::new(Codec::Cbor), 16)
            .await
            .unwrap();
        let send = |message: &dyn Message| peer.write(Codec::Cbor.serialize(message).unwrap());
        send(&Register {
            request_id: 1,
            options: HashMap::new(),
            procedure: "chatty".into(),
        })
        .await
        .unwrap();
        peer.read().await.unwrap();
        let callee = connect(&b, "realm", "bob").await;
        callee
            .register("plain", |_| async { RpcResult::arg(3) })
            .send()
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 2).await;
        let incarnation = one.link(2).unwrap().peer().incarnation;
        let call = tokio::spawn(async move { caller.call("chatty").send().await.map(|_| caller) });
        let invocation = Codec::Cbor.deserialize(peer.read().await.unwrap()).unwrap();
        let request_id = invocation.as_any().downcast_ref::<Invocation>().unwrap().request_id;
        let _ = send(&Yield {
            request_id,
            options: HashMap::from([("progress".into(), Value::Bool(true))]),
            payload: Payload::default(),
        })
        .await;
        drop(peer);
        let caller = match call.await.unwrap() {
            Ok(caller) => caller,
            Err(_) => connect(&a, "realm", "alice2").await,
        };
        // The link that carries every other call stays up.
        let result = caller.call("plain").send().await.unwrap();
        assert_eq!(result.args.unwrap(), vec![Value::Int(3)]);
        let link = one.link(2).expect("the link closed");
        assert_eq!(link.peer().incarnation, incarnation);
        assert!(!link.is_closed());
    })
    .await;
}

#[tokio::test]
async fn a_registration_too_large_to_replicate_is_refused() {
    bounded(async {
        let (a, _one, _b, _two) = routers().await;
        let session = connect(&a, "realm", "alice").await;
        let huge = format!("big.{}", "x".repeat(70 * 1024));
        let r = session
            .register(&huge, |_| async { RpcResult::default() })
            .send()
            .await
            .unwrap();
        assert!(r.error.is_some());
        // The session stays usable.
        let r = session
            .register("small", |_| async { RpcResult::default() })
            .send()
            .await
            .unwrap();
        assert!(r.error.is_none());
    })
    .await;
}

#[tokio::test]
async fn a_burst_of_calls_fails_only_the_calls_that_do_not_fit() {
    bounded(async {
        let small = |node| {
            let mut cfg = config(node);
            cfg.max_queued_bytes = 64 * 1024;
            cfg
        };
        let (b, two) = Router::clustered(small(2)).await.unwrap();
        let mut first = small(1);
        first.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
        let (a, one) = Router::clustered(first).await.unwrap();
        for router in [&a, &b] {
            router.add_realm("realm", Default::default()).unwrap();
        }
        let callee = connect(&b, "realm", "bob").await;
        callee
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        wait(&a, 2, |s| s.registrations.len() == 1).await;
        let incarnation = one.link(2).unwrap().peer().incarnation;
        let caller = connect(&a, "realm", "alice").await;
        // 256 calls of 16 KiB at once: far more than the 64 KiB link queue holds.
        let payload = Value::Str("x".repeat(16 * 1024));
        let calls = (0..256).map(|_| caller.call("echo").arg(payload.clone()).send());
        let replies = futures_util::future::join_all(calls).await;
        let mut ok = 0;
        for reply in replies {
            match reply.unwrap().error {
                None => ok += 1,
                Some(error) => assert_eq!(error.uri, "wamp.error.unavailable"),
            }
        }
        assert!(ok > 0, "no call went through");
        let link = one.link(2).expect("the link closed");
        assert_eq!(link.peer().incarnation, incarnation);
        assert!(!link.is_closed());
    })
    .await;
}

async fn listen(
    session: &Session,
    topic: &str,
    policy: &str,
) -> (i64, tokio::sync::mpsc::UnboundedReceiver<xconn_core::Event>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let sub = session
        .subscribe(topic, move |event| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(event);
            }
        })
        .option("match", policy)
        .send()
        .await
        .unwrap();
    assert!(sub.error.is_none());
    (sub.subscription_id, rx)
}

#[tokio::test]
async fn remote_events_match_once_per_subscription_and_preserve_disclosure() {
    bounded(async {
        let (a, _one, b, _two) = routers().await;
        let publisher = connect(&a, "realm", "alice").await;
        let subscriber = b
            .connect_internal("realm", "bob", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let (_, mut exact) = listen(&subscriber, "events.update", "exact").await;
        let (_, mut pattern) = listen(&subscriber, "events.", "wildcard").await;
        let (_, mut prefix) = listen(&subscriber, "events.", "prefix").await;
        b.add_realm("other", Default::default()).unwrap();
        let other = connect(&b, "other", "charlie").await;
        let (_, mut unrelated) = listen(&other, "events.update", "exact").await;
        wait(&a, 2, |s| s.subscriptions.len() == 4).await;
        for i in [1, 2] {
            publisher
                .publish("events.update")
                .option("acknowledge", true)
                .option("disclose_me", i == 1)
                .arg(i)
                .send()
                .await
                .unwrap();
            for rx in [&mut exact, &mut pattern, &mut prefix] {
                let event = rx.recv().await.unwrap();
                assert_eq!(event.args, [Value::Int(i)]);
                assert_eq!(
                    event.details.get("publisher_authid"),
                    (i == 1).then_some(&Value::Str("alice".into()))
                );
            }
        }
        assert!(unrelated.try_recv().is_err());
    })
    .await;
}

#[tokio::test]
async fn remote_filters_select_sessions_and_identities() {
    bounded(async {
        let (a, _one, b, _two) = routers().await;
        let publisher = connect(&a, "realm", "alice").await;
        let bob = connect(&b, "realm", "bob").await;
        let eve = connect(&b, "realm", "eve").await;
        let (_, mut selected) = listen(&bob, "news", "exact").await;
        let (_, mut others) = listen(&eve, "news", "exact").await;
        wait(&a, 2, |s| s.sessions.len() == 2 && s.subscriptions.len() == 1).await;
        for (i, (key, values)) in [
            ("eligible", vec![Value::Int(bob.details().id())]),
            ("exclude", vec![Value::Int(eve.details().id())]),
            ("eligible_authid", vec![Value::Str("bob".into())]),
            ("exclude_authid", vec![Value::Str("eve".into())]),
        ]
        .into_iter()
        .enumerate()
        {
            publisher
                .publish("news")
                .option(key, Value::List(values))
                .arg(i as i64)
                .send()
                .await
                .unwrap();
            assert_eq!(selected.recv().await.unwrap().args, [Value::Int(i as i64)]);
        }
        for (key, values) in [
            ("eligible", vec![]),
            ("eligible_authrole", vec![Value::Str("guest".into())]),
            ("exclude_authrole", vec![Value::Str("trusted".into())]),
        ] {
            publisher
                .publish("news")
                .option(key, Value::List(values))
                .arg(9)
                .send()
                .await
                .unwrap();
        }
        publisher.publish("news").arg(10).send().await.unwrap();
        for rx in [&mut selected, &mut others] {
            assert_eq!(rx.recv().await.unwrap().args, [Value::Int(10)]);
        }
    })
    .await;
}

#[tokio::test]
async fn an_event_too_large_for_a_peer_does_not_close_the_link() {
    bounded(async {
        let (b, two) = Router::clustered(config(2)).await.unwrap();
        // Node 1 accepts only the smallest frames allowed.
        let mut cfg = config(1);
        cfg.max_frame = 64 * 1024;
        cfg.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
        let (a, one) = Router::clustered(cfg).await.unwrap();
        for router in [&a, &b] {
            router.add_realm("realm", Default::default()).unwrap();
        }
        let subscriber = connect(&a, "realm", "alice").await;
        let publisher = connect(&b, "realm", "bob").await;
        let (_, mut events) = listen(&subscriber, "news", "exact").await;
        wait(&b, 1, |s| s.subscriptions.len() == 1).await;
        let incarnation = one.link(2).unwrap().peer().incarnation;
        let big = Value::Str("x".repeat(100 * 1024));
        publisher.publish("news").arg(big).send().await.unwrap();
        publisher.publish("news").arg(1).send().await.unwrap();
        let event = events.recv().await.unwrap();
        assert_eq!(event.args, vec![Value::Int(1)]);
        assert_eq!(one.link(2).unwrap().peer().incarnation, incarnation);
    })
    .await;
}

#[tokio::test]
async fn a_burst_of_events_does_not_close_the_link() {
    bounded(async {
        let small = |node| {
            let mut cfg = config(node);
            cfg.max_queued_bytes = 64 * 1024;
            cfg
        };
        let (b, two) = Router::clustered(small(2)).await.unwrap();
        let mut first = small(1);
        first.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
        let (a, one) = Router::clustered(first).await.unwrap();
        for router in [&a, &b] {
            router.add_realm("realm", Default::default()).unwrap();
        }
        let subscriber = connect(&a, "realm", "alice").await;
        let publisher = connect(&b, "realm", "bob").await;
        let (_, mut events) = listen(&subscriber, "news", "exact").await;
        wait(&b, 1, |s| s.subscriptions.len() == 1).await;
        let incarnation = one.link(2).unwrap().peer().incarnation;
        // Far more than the 64 KiB link queue holds; some events are dropped, the link stays.
        let payload = Value::Str("x".repeat(16 * 1024));
        for _ in 0..256 {
            publisher.publish("news").arg(payload.clone()).send().await.unwrap();
        }
        publisher.publish("news").arg(1).send().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while events.recv().await.unwrap().args != vec![Value::Int(1)] {}
        })
        .await
        .expect("the last event did not arrive");
        assert_eq!(one.link(2).unwrap().peer().incarnation, incarnation);
    })
    .await;
}
