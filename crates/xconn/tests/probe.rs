#![cfg(feature = "async")]
//! Probing procedures for callees and topics for subscribers.
use std::{collections::HashMap, sync::Arc};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec, Result as RpcResult, Value,
    router::{Action, Permission, RealmConfig, Router},
    session::Session,
};

fn realm(permissions: Vec<Permission>) -> RealmConfig {
    RealmConfig {
        roles: HashMap::from([("anonymous".into(), permissions)]),
        ..Default::default()
    }
}

async fn connect(router: &Router) -> Session {
    router
        .connect(
            "realm",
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

/// The count, or the URI of the error.
async fn probe(session: &Session, uri: &str, kind: &str) -> Result<i64, String> {
    let reply = session.call("io.xconn.probe").arg(uri).arg(kind).await.unwrap();
    match (reply.error, reply.args.as_deref()) {
        (Some(error), _) => Err(error.uri),
        (None, Some([Value::Int(count)])) => Ok(*count),
        (None, args) => panic!("unexpected result {args:?}"),
    }
}

#[tokio::test]
async fn probe_counts_the_sessions_routing_would_reach() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (a, b, c) = (connect(&router).await, connect(&router).await, connect(&router).await);

    assert_eq!(probe(&a, "com.foo.bar", "callees").await.unwrap(), 0);
    register(&b, "com.foo.", &[("match", "prefix")]).await;
    assert_eq!(probe(&a, "com.foo.bar", "callees").await.unwrap(), 1);
    // An exact registration takes over from the prefix, with its own callees.
    register(&b, "com.foo.bar", &[("invoke", "roundrobin")]).await;
    register(&c, "com.foo.bar", &[("invoke", "roundrobin")]).await;
    assert_eq!(probe(&a, "com.foo.bar", "callees").await.unwrap(), 2);
    assert_eq!(probe(&a, "com.foo.other", "callees").await.unwrap(), 1);

    // A session counts once however many of its subscriptions match, and never itself.
    subscribe(&a, "com.foo.bar", "exact").await;
    assert_eq!(probe(&a, "com.foo.bar", "subscribers").await.unwrap(), 0);
    subscribe(&b, "com.foo.bar", "exact").await;
    subscribe(&b, "com.foo", "prefix").await;
    subscribe(&c, "com..bar", "wildcard").await;
    assert_eq!(probe(&a, "com.foo.bar", "subscribers").await.unwrap(), 2);
    assert_eq!(probe(&a, "com.x.bar", "subscribers").await.unwrap(), 1);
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
    let denied = Err("wamp.error.not_authorized".to_owned());

    assert_eq!(probe(&session, "com.a", "callees").await.unwrap(), 0);
    assert_eq!(probe(&session, "com.b", "callees").await, denied);
    assert_eq!(probe(&session, "com.b", "subscribers").await, denied);

    // The authorizer sees the probed URI, not the router's procedure.
    router
        .set_authorizer(
            "realm",
            Arc::new(|_, request| request.action == Action::Probe && request.uri == "com.b"),
        )
        .unwrap();
    assert_eq!(probe(&session, "com.b", "callees").await.unwrap(), 0);
    assert_eq!(probe(&session, "com.c", "callees").await, denied);

    let reserved = session
        .register("io.xconn.probe", |_| async { RpcResult::default() })
        .send()
        .await
        .unwrap();
    assert_eq!(reserved.error.unwrap().uri, "wamp.error.authorization_failed");
}
