#![cfg(feature = "services")]

use std::time::Duration;
use xconn::{
    Codec, Result as RpcResult,
    wampproto::authenticators::anonymous::AnonymousAuthenticator,
    {
        router::{RealmConfig, Router},
        services::peer::RetryPolicy,
        session::Session,
    },
};
use xconn_webrtc::peer::{self, Config, Endpoint};

async fn join(router: &Router) -> Session {
    router
        .connect_internal("edge", "client", "trusted", Box::new(Codec::Cbor))
        .await
        .unwrap()
}

async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rust_discovery_advertisement_and_recovery_need_no_binding_callbacks() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let hub = Router::new();
        hub.add_realm("edge", RealmConfig::default()).unwrap();
        let edge = Router::new();
        edge.add_realm("edge", RealmConfig::default()).unwrap();
        let upstream = join(&hub).await;
        let backend = join(&edge).await;
        let caller = join(&hub).await;
        assert!(
            upstream
                .register("app.path", |_| async { RpcResult::arg("routed") })
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        assert!(
            backend
                .register("app.path", |_| async { RpcResult::arg("direct") })
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        let config = Config {
            ice_servers: vec![],
            retry: RetryPolicy {
                initial: Duration::from_millis(10),
                connect_timeout: Duration::from_secs(3),
                ..Default::default()
            },
        };
        let managed = peer::connect_managed(
            caller.clone(),
            "edge",
            config.clone(),
            || Ok(Box::new(Codec::Cbor)),
            || Ok(Box::new(AnonymousAuthenticator::default())),
        )
        .unwrap();
        assert_eq!(
            managed
                .session_for("app.path")
                .unwrap()
                .call("app.path")
                .send()
                .await
                .unwrap()
                .args,
            Some(vec!["routed".into()])
        );
        let endpoint = Endpoint::for_router(upstream.clone(), "edge", edge.clone(), config.clone())
            .await
            .unwrap();
        let own = peer::dial(
            &upstream,
            "edge",
            &config,
            Box::new(Codec::Cbor),
            Box::new(AnonymousAuthenticator::default()),
        )
        .await;
        assert_eq!(own.err().unwrap().to_string(), "realm endpoint belongs to this session");
        until(|| managed.direct().is_some()).await;
        assert_eq!(
            managed
                .session_for("app.path")
                .unwrap()
                .call("app.path")
                .send()
                .await
                .unwrap()
                .args,
            Some(vec!["direct".into()])
        );
        assert_eq!(
            managed.session_for("wamp.session.get").unwrap().details().id(),
            caller.details().id()
        );
        assert_eq!(
            managed
                .session_for("io.xconn.peer.edge.resolve")
                .unwrap()
                .details()
                .id(),
            caller.details().id()
        );
        {
            let closing = endpoint.close();
            tokio::pin!(closing);
            tokio::select! {
                _ = &mut closing => {},
                _ = tokio::task::yield_now() => {},
            }
        }
        until(|| managed.direct().is_none()).await;
        assert_eq!(
            caller
                .call("io.xconn.peer.edge.resolve")
                .send()
                .await
                .unwrap()
                .error
                .unwrap()
                .uri,
            "wamp.error.no_such_procedure"
        );
        assert_eq!(
            managed
                .session_for("app.path")
                .unwrap()
                .call("app.path")
                .send()
                .await
                .unwrap()
                .args,
            Some(vec!["routed".into()])
        );
        let replacement = Endpoint::for_router(upstream.clone(), "edge", edge.clone(), config)
            .await
            .unwrap();
        until(|| managed.direct().is_some()).await;
        assert!(managed.last_error().is_none());
        managed.close().await;
        assert!(caller.connected());
        replacement.close().await;
        caller.close().await.unwrap();
        upstream.close().await.unwrap();
        backend.close().await.unwrap();
        hub.close();
        edge.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn missing_peer_retries_discovery_before_creating_another_offer() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let router = Router::new();
    router.add_realm("edge", RealmConfig::default()).unwrap();
    let endpoint = join(&router).await;
    let caller = join(&router).await;
    let offers = Arc::new(AtomicUsize::new(0));
    let count = offers.clone();
    endpoint
        .register("io.xconn.peer.edge.offer", move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            async { RpcResult::error("wamp.error.no_such_procedure") }
        })
        .send()
        .await
        .unwrap();
    let dialer = peer::Dialer::new(
        caller.clone(),
        "edge",
        Config {
            ice_servers: vec![],
            ..Default::default()
        },
    )
    .unwrap();
    for _ in 0..3 {
        let result = dialer
            .dial(Box::new(Codec::Cbor), Box::new(AnonymousAuthenticator::default()))
            .await;
        assert_eq!(
            result.err().unwrap().application.unwrap().uri,
            "wamp.error.no_such_procedure"
        );
    }
    assert_eq!(offers.load(Ordering::Relaxed), 1);
    caller.close().await.unwrap();
    endpoint.close().await.unwrap();
}

#[tokio::test]
async fn own_endpoint_retries_discovery_before_creating_another_offer() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let router = Router::new();
    router.add_realm("edge", RealmConfig::default()).unwrap();
    let session = join(&router).await;
    let capability = vec!["webrtc".into(), session.details().id().into(), "edge".into()];
    let mut answer = vec![xconn::Value::Null];
    answer.extend(capability.clone());
    let offers = Arc::new(AtomicUsize::new(0));
    let count = offers.clone();
    session
        .register("io.xconn.peer.edge.offer", move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            let answer = answer.clone();
            async move { RpcResult::args(answer) }
        })
        .send()
        .await
        .unwrap();
    session
        .register("io.xconn.peer.edge.resolve", move |_| {
            let capability = capability.clone();
            async move { RpcResult::args(capability) }
        })
        .send()
        .await
        .unwrap();
    let config = Config {
        ice_servers: vec![],
        ..Default::default()
    };
    let dialer = peer::Dialer::new(session.clone(), "edge", config).unwrap();
    for _ in 0..3 {
        let result = dialer
            .dial(Box::new(Codec::Cbor), Box::new(AnonymousAuthenticator::default()))
            .await;
        assert_eq!(
            result.err().unwrap().to_string(),
            "realm endpoint belongs to this session"
        );
    }
    assert_eq!(offers.load(Ordering::Relaxed), 1);
    session.close().await.unwrap();
}

#[tokio::test]
async fn discovery_preserves_application_error_payloads() {
    let router = Router::new();
    router.add_realm("edge", RealmConfig::default()).unwrap();
    let endpoint = join(&router).await;
    let caller = join(&router).await;
    endpoint
        .register("io.xconn.peer.edge.resolve", |_| async {
            RpcResult {
                error: Some(xconn::WampError {
                    uri: "app.discovery_denied".into(),
                    args: Some(vec!["reason".into()]),
                    kwargs: Some(std::collections::HashMap::from([("retry".into(), false.into())])),
                }),
                ..Default::default()
            }
        })
        .send()
        .await
        .unwrap();

    let result = peer::dial(
        &caller,
        "edge",
        &Config::default(),
        Box::new(Codec::Cbor),
        Box::new(AnonymousAuthenticator::default()),
    )
    .await;
    let Err(error) = result else {
        panic!("discovery should fail")
    };
    let application = error.application.expect("structured WAMP error");
    assert_eq!(application.uri, "app.discovery_denied");
    assert_eq!(application.args, Some(vec!["reason".into()]));
    assert_eq!(application.kwargs.unwrap().get("retry"), Some(&false.into()));

    caller.close().await.unwrap();
    endpoint.close().await.unwrap();
}

#[tokio::test]
async fn standalone_close_after_signaling_loss_disconnects_the_client() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let hub = Router::new();
        hub.add_realm("edge", RealmConfig::default()).unwrap();
        let edge = Router::new();
        edge.add_realm("edge", RealmConfig::default()).unwrap();
        let upstream = join(&hub).await;
        let caller = join(&hub).await;
        let config = Config {
            ice_servers: vec![],
            ..Default::default()
        };
        let endpoint = Endpoint::for_router(upstream.clone(), "edge", edge.clone(), config.clone())
            .await
            .unwrap();
        let client = peer::dial(
            &caller,
            "edge",
            &config,
            Box::new(Codec::Cbor),
            Box::new(AnonymousAuthenticator::default()),
        )
        .await
        .unwrap();
        upstream.leave().await.unwrap();
        endpoint.closed().await;
        assert!(client.connected());
        endpoint.close().await;
        client.wait_disconnect().await;
        edge.close();
        hub.close();
    })
    .await
    .unwrap();
}
