#![cfg(feature = "async")]
//! Probing procedures for callees and topics for subscribers.
use std::{collections::HashMap, sync::Arc, time::Duration};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec, Error, Result as RpcResult, Value,
    requests::CallBuilder,
    router::{Action, EventHistory, HistoryRule, Permission, RealmConfig, Router},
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
    assert_eq!(uri(session.probe("com.b").subscribers().await), denied);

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
