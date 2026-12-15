#![cfg(feature = "async")]
//! Probing procedures for callees and topics for subscribers.
use std::{collections::HashMap, sync::Arc};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec, Error, Result as RpcResult,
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
async fn probe_rejects_invalid_arguments() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let session = connect(&router).await;
    for args in [vec![], vec!["com.a".into()], vec!["com.a".into(), "other".into()]] {
        let reply = session.call("io.xconn.probe").args(args).await.unwrap();
        assert_eq!(reply.error.unwrap().uri, "wamp.error.invalid_argument");
    }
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
