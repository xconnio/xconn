#![cfg(feature = "async")]
//! Probing procedures for callees and topics for subscribers.
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec, Error, Result as RpcResult, Value,
    client::Client,
    requests::CallBuilder,
    router::{Action, EventHistory, HistoryRule, Permission, RealmConfig, Router},
    server::Server,
    session::Session,
};

fn realm(permissions: Vec<Permission>) -> RealmConfig {
    RealmConfig {
        roles: HashMap::from([("anonymous".into(), permissions)]),
        ..Default::default()
    }
}

async fn connect(router: &Router) -> Session {
    connect_to(router, "realm").await
}

async fn connect_to(router: &Router, realm: &str) -> Session {
    router
        .connect(
            realm,
            Box::new(Codec::Cbor),
            Box::new(AnonymousAuthenticator::default()),
        )
        .await
        .unwrap()
}

async fn register(session: &Session, uri: &str, options: &[(&str, &str)]) -> i64 {
    let mut request = session.register(uri, |_| async { RpcResult::default() });
    for (key, value) in options {
        request = request.option(key, *value);
    }
    let response = request.send().await.unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);
    response.registration_id
}

async fn subscribe(session: &Session, uri: &str, policy: &str) -> i64 {
    let response = session
        .subscribe(uri, |_| async {})
        .option("match", policy)
        .send()
        .await
        .unwrap();
    assert!(response.error.is_none(), "{:?}", response.error);
    response.subscription_id
}

fn uri<T>(result: Result<T, Error>) -> Option<String> {
    result.err().and_then(|e| e.application).map(|e| e.uri)
}

fn raw_watch<'a>(session: &'a Session, procedure: &str) -> CallBuilder<'a> {
    session
        .call("io.xconn.probe")
        .arg(procedure)
        .arg("callees")
        .kwarg("watch", true)
}

async fn next(updates: &mut mpsc::UnboundedReceiver<bool>) -> bool {
    tokio::time::timeout(Duration::from_secs(5), updates.recv())
        .await
        .expect("no update")
        .unwrap()
}

fn sender() -> (
    impl Fn(bool) -> std::future::Ready<()> + Send + Sync + 'static,
    mpsc::UnboundedReceiver<bool>,
) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let handler = move |available| {
        let _ = sender.send(available);
        std::future::ready(())
    };
    (handler, receiver)
}

#[tokio::test]
async fn probe_counts_the_sessions_routing_would_reach() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (a, b, c) = (connect(&router).await, connect(&router).await, connect(&router).await);

    assert!(!a.probe("com.foo.bar").callees().await.unwrap().exists());
    register(&b, "com.foo.", &[("match", "prefix")]).await;
    assert_eq!(a.probe("com.foo.bar").callees().await.unwrap().count, 1);
    // An exact registration takes over from the prefix, with its own callees.
    register(&b, "com.foo.bar", &[("invoke", "roundrobin")]).await;
    register(&c, "com.foo.bar", &[("invoke", "roundrobin")]).await;
    assert_eq!(a.probe("com.foo.bar").callees().await.unwrap().count, 2);
    assert_eq!(a.probe("com.foo.other").callees().await.unwrap().count, 1);

    // A session counts once however many of its subscriptions match, and never itself.
    subscribe(&a, "com.foo.bar", "exact").await;
    assert!(!a.probe("com.foo.bar").subscribers().await.unwrap().exists());
    subscribe(&b, "com.foo.bar", "exact").await;
    subscribe(&b, "com.foo", "prefix").await;
    subscribe(&c, "com..bar", "wildcard").await;
    assert_eq!(a.probe("com.foo.bar").subscribers().await.unwrap().count, 2);
    assert_eq!(a.probe("com.x.bar").subscribers().await.unwrap().count, 1);
}

#[tokio::test]
async fn probe_counts_the_router_as_the_callee_of_its_own_procedures() {
    const META: &str = "wamp.session.count";
    const EVENTS: &str = "wamp.subscription.get_events";
    const HISTORY: &str = "io.xconn.history";
    let router = Router::new();
    router.add_realm("plain", RealmConfig::default()).unwrap();
    let config = RealmConfig {
        meta_api: true,
        event_history: EventHistory::new().rule(HistoryRule::exact("com.a")),
        ..Default::default()
    };
    router.add_realm("realm", config).unwrap();

    let (plain, full) = (connect_to(&router, "plain").await, connect(&router).await);
    // Expected counts before and after two callees register for everything below `wamp.` and `io.xconn.`.
    let cases = [
        (&plain, "io.xconn.probe", 1, 1),
        (&plain, HISTORY, 0, 0),
        (&plain, EVENTS, 0, 2),
        (&plain, META, 0, 2),
        (&full, "io.xconn.probe", 1, 1),
        (&full, HISTORY, 1, 1),
        (&full, EVENTS, 1, 1),
        (&full, META, 1, 1),
        (&full, "wamp.session.other", 0, 2),
    ];
    for (session, uri, before, _) in cases {
        assert_eq!(session.probe(uri).callees().await.unwrap().count, before, "{uri}");
    }
    let mut callees = Vec::new();
    for realm in ["plain", "realm", "plain", "realm"] {
        let callee = connect_to(&router, realm).await;
        for uri in ["wamp.", "io.xconn."] {
            register(&callee, uri, &[("match", "prefix"), ("invoke", "roundrobin")]).await;
        }
        callees.push(callee);
    }
    for (session, uri, _, after) in cases {
        assert_eq!(session.probe(uri).callees().await.unwrap().count, after, "{uri}");
    }
}

#[tokio::test]
async fn watch_follows_callees_and_subscribers() {
    for network in [false, true] {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let watcher = if network {
            Client::new(Box::new(Codec::Json), Box::new(AnonymousAuthenticator::default()))
                .connect(&format!("rs://{}", server.local_addr), "realm")
                .await
                .unwrap()
        } else {
            connect(&router).await
        };
        let peer = connect(&router).await;

        let (handler, mut callee) = sender();
        let watch = watcher.probe("com.foo.bar").callees().watch(handler).await.unwrap();
        assert!(!next(&mut callee).await);
        let registration = register(&peer, "com.foo.bar", &[]).await;
        assert!(next(&mut callee).await);
        peer.unregister(registration).await.unwrap();
        assert!(!next(&mut callee).await);

        let (handler, mut subscribers) = sender();
        let _subscribers = watcher.probe("com.foo.bar").subscribers().watch(handler).await.unwrap();
        assert!(!next(&mut subscribers).await);
        // The watcher's own subscription and unrelated topics change nothing.
        subscribe(&watcher, "com.foo.bar", "exact").await;
        subscribe(&peer, "com.foo.baz", "exact").await;
        let subscription = subscribe(&peer, "com.foo.", "prefix").await;
        assert!(next(&mut subscribers).await);
        peer.unsubscribe(subscription).await.unwrap();
        assert!(!next(&mut subscribers).await);

        // Leaving removes both, without an explicit unregister or unsubscribe.
        register(&peer, "com.", &[("match", "prefix")]).await;
        subscribe(&peer, "com..bar", "wildcard").await;
        assert!(next(&mut callee).await);
        assert!(next(&mut subscribers).await);
        peer.close().await.unwrap();
        assert!(!next(&mut callee).await);
        assert!(!next(&mut subscribers).await);

        // A dropped watch delivers nothing more, and releases its handler.
        drop(watch);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), callee.recv())
                .await
                .unwrap(),
            None
        );
        watcher.close().await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), subscribers.recv())
                .await
                .unwrap(),
            None,
            "the watch ends with its session"
        );
    }
}

#[tokio::test]
async fn a_slow_watch_handler_skips_changes_that_were_undone() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (watcher, peer) = (connect(&router).await, connect(&router).await);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let (sender, mut updates) = mpsc::unbounded_channel();
    let _watch = {
        let gate = gate.clone();
        watcher
            .probe("com.a")
            .subscribers()
            .watch(move |available| {
                let (gate, sender) = (gate.clone(), sender.clone());
                async move {
                    let _ = sender.send(available);
                    gate.acquire().await.unwrap().forget();
                }
            })
            .await
            .unwrap()
    };
    assert!(!next(&mut updates).await);
    // More changes than a call buffers, while the handler is busy.
    for _ in 0..100 {
        let id = subscribe(&peer, "com.a", "exact").await;
        peer.unsubscribe(id).await.unwrap();
    }
    subscribe(&peer, "com.a", "exact").await;
    // The watch's updates arrive before this later reply.
    assert_eq!(watcher.probe("com.a").subscribers().await.unwrap().count, 1);
    gate.add_permits(10);
    assert!(next(&mut updates).await);
    assert!(updates.try_recv().is_err());
}

/// Only the first match to appear and the last to leave are sent.
#[tokio::test]
async fn a_watch_reports_only_changes_in_availability() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (watcher, a, b) = (connect(&router).await, connect(&router).await, connect(&router).await);
    let (handler, mut callees) = sender();
    let _callees = watcher.probe("com.a").callees().watch(handler).await.unwrap();
    let (handler, mut subscribers) = sender();
    let _subscribers = watcher.probe("com.a").subscribers().watch(handler).await.unwrap();
    assert!(!next(&mut callees).await && !next(&mut subscribers).await);

    let shared = [("invoke", "roundrobin")];
    let registrations = [
        register(&a, "com.a", &shared).await,
        register(&b, "com.a", &shared).await,
        register(&b, "com.", &[("match", "prefix")]).await,
    ];
    subscribe(&watcher, "com.a", "exact").await;
    let subscriptions = [
        subscribe(&a, "com.a", "exact").await,
        subscribe(&b, "com.a", "exact").await,
        subscribe(&b, "com.", "prefix").await,
    ];
    assert!(next(&mut callees).await && next(&mut subscribers).await);
    // Leave one match of each.
    a.unregister(registrations[0]).await.unwrap();
    b.unregister(registrations[1]).await.unwrap();
    a.unsubscribe(subscriptions[0]).await.unwrap();
    b.unsubscribe(subscriptions[1]).await.unwrap();
    // Updates would arrive before this later reply.
    assert!(watcher.probe("com.a").callees().await.unwrap().exists());
    assert!(callees.try_recv().is_err() && subscribers.try_recv().is_err());

    b.close().await.unwrap();
    assert!(!next(&mut callees).await && !next(&mut subscribers).await);
}

#[tokio::test]
async fn a_watch_follows_procedures_the_router_answers() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (watcher, peer) = (connect(&router).await, connect(&router).await);
    let mut watches = Vec::new();
    for (procedure, available) in [
        ("io.xconn.probe", true),
        ("io.xconn.history", false),
        ("wamp.session.count", false),
        ("wamp.session.list", false),
    ] {
        let (handler, mut updates) = sender();
        let watch = watcher.probe(procedure).callees().watch(handler).await.unwrap();
        assert_eq!(next(&mut updates).await, available, "{procedure}");
        watches.push((watch, updates));
    }

    // The router answers only the last two with the meta API, and until then a callee can.
    let registration = register(&peer, "wamp.session.list", &[]).await;
    assert!(next(&mut watches[3].1).await);
    router.enable_meta_api("realm").unwrap();
    assert!(next(&mut watches[2].1).await);
    peer.unregister(registration).await.unwrap();
    register(&peer, "io.xconn.", &[("match", "prefix")]).await;
    peer.close().await.unwrap();

    // Updates would arrive before this later reply.
    assert!(watcher.probe("wamp.session.list").callees().await.unwrap().exists());
    assert!(watches.iter_mut().all(|(_, updates)| updates.try_recv().is_err()));
}

/// Whatever changes, each watch agrees with a probe by the same session.
#[tokio::test]
async fn watches_agree_with_probes_after_every_change() {
    const URIS: [&str; 4] = ["a", "a.b", "a.b.c", "b.b.c"];
    const PATTERNS: [(&str, &str); 8] = [
        ("a.b.c", "exact"),
        ("a.b", "exact"),
        ("", "prefix"),
        ("a", "prefix"),
        ("a.b", "prefix"),
        ("a.b.", "prefix"),
        ("a..c", "wildcard"),
        (".b.c", "wildcard"),
    ];
    const KINDS: [&str; 2] = ["callees", "subscribers"];
    let join = async |router: &Router| {
        let session = connect(router).await;
        let mut watches = Vec::new();
        for (uri, kind) in URIS.iter().flat_map(|uri| KINDS.map(|kind| (*uri, kind))) {
            let request = session.call("io.xconn.probe").arg(uri).arg(kind).kwarg("watch", true);
            watches.push((uri, kind, request.stream().await.unwrap(), None));
        }
        (session, watches)
    };
    let mut seed = 1u64;
    let mut random = |limit: usize| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) as usize % limit
    };

    let router = Router::new();
    let config = RealmConfig {
        meta_api: true,
        ..Default::default()
    };
    router.add_realm("realm", config).unwrap();
    let mut sessions = Vec::new();
    for _ in 0..4 {
        sessions.push((join(&router).await, HashMap::new()));
    }
    for step in 0..1_500 {
        let index = random(sessions.len());
        if random(25) == 0 {
            let ((session, _), _) = sessions.swap_remove(index);
            session.close().await.unwrap();
            let ((other, _), _) = &sessions[0];
            while other.call("wamp.session.count").await.unwrap().args != Some(vec![Value::Int(3)]) {}
            sessions.push((join(&router).await, HashMap::new()));
        } else {
            let ((session, _), routes) = &mut sessions[index];
            let route = (KINDS[random(2)], PATTERNS[random(PATTERNS.len())]);
            let (kind, (pattern, policy)) = route;
            // Often repeats a subscription that the session has.
            match (kind, routes.contains_key(&route) && random(4) > 0) {
                ("callees", true) => drop(session.unregister(routes.remove(&route).unwrap()).await.unwrap()),
                ("subscribers", true) => drop(session.unsubscribe(routes.remove(&route).unwrap()).await.unwrap()),
                ("callees", false) if !routes.contains_key(&route) => {
                    let options = [("match", policy), ("invoke", "roundrobin")];
                    routes.insert(route, register(session, pattern, &options).await);
                }
                ("subscribers", false) => drop(routes.insert(route, subscribe(session, pattern, policy).await)),
                _ => {}
            }
        }
        for ((session, watches), _) in &mut sessions {
            for (uri, kind, call, seen) in watches {
                let reply = session.call("io.xconn.probe").arg(*uri).arg(*kind).await.unwrap();
                let available = reply.args != Some(vec![Value::Int(0)]);
                // Updates arrive before the reply to a later call.
                while let Some(update) = tokio::select! {
                    biased;
                    update = call.receive() => Some(update),
                    () = std::future::ready(()) => None,
                } {
                    let update = update.unwrap().unwrap().args.unwrap() == [Value::Bool(true)];
                    assert_ne!(seen.replace(update), Some(update), "repeated an update");
                }
                assert_eq!(*seen, Some(available), "{kind} of {uri} at step {step}");
            }
        }
    }
}

#[tokio::test]
async fn a_watch_ends_when_its_call_times_out() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let session = connect(&router).await;
    let call = raw_watch(&session, "com.a")
        .option("timeout", 30)
        .stream()
        .await
        .unwrap();
    assert_eq!(
        call.receive().await.unwrap().unwrap().args,
        Some(vec![Value::Bool(false)])
    );
    let reply = tokio::time::timeout(Duration::from_secs(5), call.receive())
        .await
        .expect("no terminal reply");
    assert_eq!(uri(reply).as_deref(), Some("wamp.error.canceled"));

    // A change before the timeout is still sent.
    let call = raw_watch(&session, "com.b")
        .option("timeout", 500)
        .stream()
        .await
        .unwrap();
    assert_eq!(
        call.receive().await.unwrap().unwrap().args,
        Some(vec![Value::Bool(false)])
    );
    register(&session, "com.b", &[]).await;
    assert_eq!(
        call.receive().await.unwrap().unwrap().args,
        Some(vec![Value::Bool(true)])
    );
    assert_eq!(uri(call.receive().await).as_deref(), Some("wamp.error.canceled"));
}

#[tokio::test]
async fn probe_rejects_invalid_arguments() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let session = connect(&router).await;
    for args in [vec![], vec!["com.a".into()], vec!["com.a".into(), "other".into()]] {
        let reply = session.call("io.xconn.probe").args(args).await.unwrap();
        assert_eq!(reply.error.unwrap().uri, "wamp.error.invalid_argument");
    }
    // A watch sends progressive results, which this call does not accept.
    let reply = raw_watch(&session, "com.a").await.unwrap();
    assert_eq!(reply.error.unwrap().uri, "wamp.error.invalid_argument");
}

#[tokio::test]
async fn canceling_a_raw_watch_call_ends_it() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let session = connect(&router).await;
    let (peer, _) = router
        .connect_internal_peer("realm", "watcher", "trusted", Box::new(Codec::Json), 16)
        .await
        .unwrap();
    let request = async |message: &str| {
        peer.write(message.into()).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(5), peer.read()).await;
        String::from_utf8(reply.expect("no reply").unwrap()).unwrap()
    };
    let watch = r#"[48,1,{"receive_progress":true},"io.xconn.probe",["com.a","callees"],{"watch":true}]"#;
    assert_eq!(request(watch).await, r#"[50,1,{"progress":true},[false]]"#);
    assert_eq!(request("[49,1,{}]").await, r#"[8,48,1,{},"wamp.error.canceled"]"#);

    // An update would arrive before the reply to a later call.
    register(&session, "com.a", &[]).await;
    let probe = r#"[48,2,{},"io.xconn.probe",["com.a","callees"]]"#;
    assert_eq!(request(probe).await, "[50,2,{},[1]]");
}

#[tokio::test]
async fn probe_needs_its_own_permission() {
    let router = Router::new();
    let others = [Action::Call, Action::Register, Action::Publish, Action::Subscribe];
    router
        .add_realm(
            "realm",
            realm(vec![
                Permission::prefix("").allow(others),
                Permission::exact("com.a").allow([Action::Probe]),
            ]),
        )
        .unwrap();
    let session = connect(&router).await;
    let denied = Some("wamp.error.not_authorized".to_owned());

    assert_eq!(session.probe("com.a").callees().await.unwrap().count, 0);
    assert_eq!(uri(session.probe("com.b").callees().await), denied);
    let watch = session.probe("com.b").subscribers().watch(|_| async {}).await;
    assert_eq!(uri(watch), denied);

    // The authorizer sees the probed URI, not the router's procedure.
    router
        .set_authorizer(
            "realm",
            Arc::new(|_, request| request.action == Action::Probe && request.uri == "com.b"),
        )
        .unwrap();
    assert_eq!(session.probe("com.b").callees().await.unwrap().count, 0);
    assert_eq!(uri(session.probe("com.c").callees().await), denied);

    let reserved = session
        .register("io.xconn.probe", |_| async { RpcResult::default() })
        .send()
        .await
        .unwrap();
    assert_eq!(reserved.error.unwrap().uri, "wamp.error.authorization_failed");
}

#[tokio::test]
async fn wait_returns_once_someone_is_there() {
    let router = Router::new();
    router
        .add_realm(
            "realm",
            realm(vec![
                Permission::prefix("").allow([Action::Register, Action::Subscribe]),
                Permission::prefix("com.").allow([Action::Probe]),
            ]),
        )
        .unwrap();
    let (session, peer) = (connect(&router).await, connect(&router).await);
    let long = Duration::from_secs(5);

    let (found, ()) = tokio::join!(session.probe("com.a").callees().wait(long), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        register(&peer, "com.a", &[]).await;
    });
    found.unwrap();
    // Already there.
    session.probe("com.a").callees().wait(long).await.unwrap();

    let (found, ()) = tokio::join!(session.probe("com.a").subscribers().wait(long), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        subscribe(&peer, "com.", "prefix").await;
    });
    found.unwrap();

    let expired = session.probe("com.b").callees().wait(Duration::from_millis(50)).await;
    assert_eq!(expired.unwrap_err().message, "probe wait timed out");
    assert_eq!(
        uri(session.probe("org.a").callees().wait(long).await).as_deref(),
        Some("wamp.error.not_authorized")
    );

    // A lost session fails at once instead of waiting for the timeout.
    let (lost, ()) = tokio::join!(session.probe("com.b").callees().wait(long), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        session.close().await.unwrap();
    });
    assert_eq!(lost.unwrap_err().message, "connection closed");
}
