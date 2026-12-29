#![cfg(feature = "services")]

use std::{collections::HashMap, sync::Arc, time::Duration};
use xconn_core::{Codec, Result as RpcResult, Serializer, Value};
use xconn_core::{
    router::{RealmConfig, Router},
    services::{
        bridge::{Bridge, BridgeRoute},
        discovery::{DiscoveryClient, DiscoveryService, Endpoint},
    },
};

#[tokio::test]
async fn bridge_preserves_errors_payloads_and_releases_registrations() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("source", RealmConfig::default()).unwrap();
        router.add_realm("target", RealmConfig::default()).unwrap();
        let connect = |realm| router.connect_internal(realm, "test", "trusted", Box::new(Codec::Cbor));
        let source = connect("source").await.unwrap();
        let target = connect("target").await.unwrap();
        let caller = connect("source").await.unwrap();
        target
            .register("example.echo", |invocation| async move {
                RpcResult::new(invocation.args, invocation.kwargs)
            })
            .send()
            .await
            .unwrap();
        target
            .register("example.failure", |_| async { RpcResult::error("example.failure") })
            .send()
            .await
            .unwrap();
        let bridge = Bridge::new(
            source.clone(),
            target.clone(),
            vec![BridgeRoute::prefix("example.")],
            None,
        )
        .await
        .unwrap();
        let response = caller
            .call("example.echo")
            .arg(Value::from(vec![1_u8, 2, 3]))
            .kwarg("format", "bytes")
            .send()
            .await
            .unwrap();
        assert_eq!(response.kwargs.unwrap()["format"], Value::Str("bytes".into()));
        assert_eq!(response.args, Some(vec![Value::from(vec![1_u8, 2, 3])]));
        assert!(response.error.is_none());
        assert_eq!(
            caller.call("example.failure").send().await.unwrap().error.unwrap().uri,
            "example.failure"
        );
        bridge.close().await.unwrap();
        assert_eq!(
            caller.call("example.echo").send().await.unwrap().error.unwrap().uri,
            "wamp.error.no_such_procedure"
        );
        assert!(target.connected());
        assert!(source.connected());
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn directory_policy_is_application_supplied_and_empty_prefix_is_rejected() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router
            .add_realm(
                "lab",
                RealmConfig {
                    disclose_caller: true,
                    meta_api: true,
                    ..Default::default()
                },
            )
            .unwrap();
        let host = router
            .connect_internal("lab", "registry", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let session = router
            .connect_internal("lab", "alice", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        assert!(DiscoveryClient::new(session.clone(), "").is_err());
        let service = DiscoveryService::start(
            host,
            "lab.registry",
            Arc::new(|caller, _, endpoint| endpoint.metadata.get("owner") == Some(&Value::Str(caller.authid.clone()))),
        )
        .await
        .unwrap();
        let client = DiscoveryClient::new(session, "lab.registry").unwrap();
        let endpoint = Endpoint {
            id: "sensor".into(),
            addresses: vec!["quic://localhost:443".into()],
            capabilities: vec!["telemetry".into()],
            metadata: HashMap::from([("owner".into(), Value::Str("alice".into()))]),
        };
        client.request("advertise", vec![endpoint.to_value()]).await.unwrap();
        assert_eq!(
            client.request("get", vec![Value::Str("sensor".into())]).await.unwrap(),
            endpoint.to_value()
        );
        assert!(
            client
                .request("advertise", vec![Value::Dict(HashMap::new())])
                .await
                .is_err()
        );
        service.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_partial_bridge_start_rolls_back_only_its_own_registrations() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("lab", RealmConfig::default()).unwrap();
        let source = router
            .connect_internal("lab", "source", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let target = router
            .connect_internal("lab", "backend", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let caller = router
            .connect_internal("lab", "caller", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        target
            .register("reserved", |_| async { RpcResult::arg("original") })
            .send()
            .await
            .unwrap();
        let result = Bridge::new(
            source.clone(),
            target.clone(),
            vec![BridgeRoute::exact("forwarded"), BridgeRoute::exact("reserved")],
            None,
        )
        .await;
        assert!(result.is_err());
        loop {
            let response = caller.call("forwarded").send().await.unwrap();
            if response
                .error
                .is_some_and(|error| error.uri == "wamp.error.no_such_procedure")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        let response = caller.call("reserved").send().await.unwrap();
        assert_eq!(response.args, Some(vec![Value::Str("original".into())]));
        assert!(source.connected());
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn malformed_discovery_responses_do_not_cross_the_native_boundary() {
    let router = Router::new();
    router.add_realm("lab", RealmConfig::default()).unwrap();
    let host = router
        .connect_internal("lab", "host", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    let session = router
        .connect_internal("lab", "client", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    host.register("broken.list", |_| async { RpcResult::arg("not an endpoint list") })
        .send()
        .await
        .unwrap();
    let client = DiscoveryClient::new(session, "broken").unwrap();
    let error = client.request("list", Vec::new()).await.unwrap_err();
    assert!(error.to_string().contains("invalid endpoint list"));
    router.close();
}

#[tokio::test]
async fn bridge_forwards_progressive_inputs_and_independent_results() {
    use std::sync::Mutex;
    use xconn_core::StreamOptions;

    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        for realm in ["source", "target"] {
            router.add_realm(realm, RealmConfig::default()).unwrap();
        }
        let source = router
            .connect_internal("source", "bridge", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let target = router
            .connect_internal("target", "backend", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let caller = router
            .connect_internal("source", "caller", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let values = Arc::new(Mutex::new(Vec::new()));
        target
            .register_context("example.process", HashMap::new(), move |context| {
                let values = values.clone();
                async move {
                    values.lock().unwrap().extend(context.invocation.args.clone());
                    if context.invocation.details.get("receive_progress") == Some(&Value::Bool(true)) {
                        context
                            .send_progress(context.invocation.args.clone(), HashMap::new())
                            .await
                            .unwrap();
                    }
                    if context.invocation.details.get("progress") == Some(&Value::Bool(true)) {
                        RpcResult::no_result()
                    } else {
                        RpcResult::args(std::mem::take(&mut *values.lock().unwrap()))
                    }
                }
            })
            .await
            .unwrap();
        let bridge = Bridge::new(source, target.clone(), vec![BridgeRoute::prefix("example.")], None)
            .await
            .unwrap();
        for progressive_results in [false, true] {
            let call = caller
                .call("example.process")
                .arg("first")
                .stream_with(StreamOptions {
                    progressive_input: true,
                    progressive_results,
                    ..Default::default()
                })
                .await
                .unwrap();
            call.write(vec![Value::Str("second".into())], HashMap::new())
                .await
                .unwrap();
            call.end(vec![Value::Str("last".into())], HashMap::new()).await.unwrap();
            let mut updates = 0;
            let mut final_results = 0;
            while let Some(result) = call.receive().await.unwrap() {
                if result.details.get("progress") == Some(&Value::Bool(true)) {
                    updates += 1;
                } else {
                    final_results += 1;
                    assert_eq!(result.args, Some(vec!["first".into(), "second".into(), "last".into()]));
                }
            }
            assert_eq!(updates, if progressive_results { 3 } else { 0 });
            assert_eq!(final_results, 1);
        }
        bridge.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_a_bridged_stream_cancels_the_backend_handler() {
    struct Cancelled(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for Cancelled {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        for realm in ["source", "target"] {
            router.add_realm(realm, RealmConfig::default()).unwrap();
        }
        let source = router
            .connect_internal("source", "bridge", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let target = router
            .connect_internal("target", "backend", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let caller = router
            .connect_internal("source", "caller", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let (sender, cancelled) = tokio::sync::oneshot::channel();
        let sender = Arc::new(std::sync::Mutex::new(Some(sender)));
        target
            .register_context("example.wait", HashMap::new(), move |context| {
                let guard = Cancelled(sender.lock().unwrap().take());
                async move {
                    let _guard = guard;
                    context
                        .send_progress(vec![Value::Str("started".into())], HashMap::new())
                        .await
                        .unwrap();
                    std::future::pending::<RpcResult>().await
                }
            })
            .await
            .unwrap();
        let bridge = Bridge::new(source, target.clone(), vec![BridgeRoute::exact("example.wait")], None)
            .await
            .unwrap();
        let call = caller.call("example.wait").stream().await.unwrap();
        assert!(call.receive().await.unwrap().is_some());
        call.cancel();
        cancelled.await.unwrap();
        assert!(target.connected());
        assert!(caller.connected());
        bridge.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_early_bridged_result_does_not_reinvoke_for_queued_input_chunks() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;
    use xconn_core::{
        Error, StreamOptions,
        {peer::TransportPeer, session::Session},
    };

    #[derive(Debug)]
    struct FinalReplyGate {
        peer: Box<dyn TransportPeer>,
        blocked: Arc<Notify>,
        release: tokio::sync::watch::Receiver<bool>,
    }
    #[async_trait::async_trait]
    impl TransportPeer for FinalReplyGate {
        async fn read(&self) -> Result<Vec<u8>, Error> {
            self.peer.read().await
        }

        async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
            let message = Codec::Json.deserialize(data.clone())?;
            if message.message_type() == Value::Int(70) {
                self.blocked.notify_one();
                let mut release = self.release.clone();
                let _ = release.wait_for(|open| *open).await;
            }
            self.peer.write(data).await
        }

        async fn close(&self) -> Result<(), Error> {
            self.peer.close().await
        }
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        for realm in ["source", "target"] {
            router.add_realm(realm, RealmConfig::default()).unwrap();
        }
        let (peer, details) = router
            .connect_internal_peer("source", "bridge", "trusted", Box::new(Codec::Json), 16)
            .await
            .unwrap();
        let blocked = Arc::new(Notify::new());
        let (release, released) = tokio::sync::watch::channel(false);
        let source = Session::new(
            details,
            Box::new(FinalReplyGate {
                peer,
                blocked: blocked.clone(),
                release: released,
            }),
            Box::new(Codec::Json),
        );
        let target = router
            .connect_internal("target", "backend", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let caller = router
            .connect_internal("source", "caller", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let invocations = Arc::new(AtomicUsize::new(0));
        let observed = invocations.clone();
        target
            .register("early", move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                async { RpcResult::arg("done") }
            })
            .send()
            .await
            .unwrap();
        let bridge = Bridge::new(source, target.clone(), vec![BridgeRoute::exact("early")], None)
            .await
            .unwrap();
        let call = caller
            .call("early")
            .arg("first")
            .stream_with(StreamOptions {
                progressive_input: true,
                ..Default::default()
            })
            .await
            .unwrap();
        blocked.notified().await;
        // The backend has completed, but the source dealer has not received its
        // final reply. Continuations can still be dispatched to the bridge.
        call.write(vec!["queued".into()], HashMap::new()).await.unwrap();
        call.end(vec!["last".into()], HashMap::new()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        let count = invocations.load(Ordering::SeqCst);
        release.send_replace(true);
        assert_eq!(call.receive().await.unwrap().unwrap().args, Some(vec!["done".into()]));
        assert!(call.receive().await.unwrap().is_none());
        bridge.close().await.unwrap();
        router.close();
        assert_eq!(count, 1, "queued chunks must never create another backend invocation");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn bridge_replaces_a_caller_session_that_ended() {
    use xconn_core::services::bridge::SessionFactory;

    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Arc::new(Router::new());
        let disclosing = || RealmConfig {
            disclose_caller: true,
            meta_api: true,
            ..Default::default()
        };
        router.add_realm("source", disclosing()).unwrap();
        router.add_realm("target", disclosing()).unwrap();
        let connect = |realm, authid| router.connect_internal(realm, authid, "trusted", Box::new(Codec::Cbor));
        let source = connect("source", "bridge").await.unwrap();
        let target = connect("target", "service").await.unwrap();
        let caller = connect("source", "alice").await.unwrap();
        target
            .register("example.whoami", |invocation| async move {
                let authid = invocation.details.get("caller_authid").cloned().unwrap_or(Value::Null);
                RpcResult::new(vec![authid], HashMap::new())
            })
            .send()
            .await
            .unwrap();
        let backend = router.clone();
        let factory: SessionFactory = Arc::new(move |caller| {
            let backend = backend.clone();
            Box::pin(async move {
                backend
                    .connect_internal("target", &caller.authid, &caller.authrole, Box::new(Codec::Cbor))
                    .await
            })
        });
        let bridge = Bridge::new(
            source.clone(),
            target.clone(),
            vec![BridgeRoute::prefix("example.")],
            Some(factory),
        )
        .await
        .unwrap();
        let whoami = || caller.call("example.whoami").send();
        assert_eq!(whoami().await.unwrap().args, Some(vec![Value::Str("alice".into())]));

        // The backend ends alice's session, as one does when what alice may do changes.
        let killed = target
            .call("wamp.session.kill_by_authid")
            .arg("alice")
            .send()
            .await
            .unwrap();
        assert!(killed.error.is_none(), "{:?}", killed.error);
        let response = whoami().await.unwrap();
        assert!(response.error.is_none(), "{:?}", response.error);
        assert_eq!(response.args, Some(vec![Value::Str("alice".into())]));

        bridge.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_close_releases_all_bridge_routes() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let router = Router::new();
        router.add_realm("source", RealmConfig::default()).unwrap();
        let session = router
            .connect_internal("source", "test", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let start = || {
            Bridge::new(
                session.clone(),
                session.clone(),
                vec![BridgeRoute::exact("first"), BridgeRoute::exact("second")],
                None,
            )
        };
        let bridge = start().await.unwrap();
        let mut closing = Box::pin(bridge.close());
        assert!(futures_util::poll!(&mut closing).is_pending());
        drop(closing);
        bridge.close().await.unwrap();
        start().await.unwrap().close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_close_releases_all_discovery_procedures() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let router = Router::new();
        router.add_realm("lab", RealmConfig::default()).unwrap();
        let session = router
            .connect_internal("lab", "test", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let start = || DiscoveryService::start(session.clone(), "lab.registry", Arc::new(|_, _, _| true));
        let service = start().await.unwrap();
        let mut closing = Box::pin(service.close());
        assert!(futures_util::poll!(&mut closing).is_pending());
        drop(closing);
        service.close().await.unwrap();
        start().await.unwrap().close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn closing_a_bridge_closes_caller_sessions_concurrently() {
    use xconn_core::{Error, peer::TransportPeer, services::bridge::SessionFactory, session::Session};

    #[derive(Debug)]
    struct SlowClose(Box<dyn TransportPeer>);
    #[async_trait::async_trait]
    impl TransportPeer for SlowClose {
        async fn read(&self) -> Result<Vec<u8>, Error> {
            self.0.read().await
        }

        async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
            self.0.write(data).await
        }

        async fn close(&self) -> Result<(), Error> {
            tokio::time::sleep(Duration::from_millis(500)).await;
            self.0.close().await
        }
    }

    const CALLERS: usize = 6;
    let router = Router::new();
    for realm in ["source", "target"] {
        router
            .add_realm(
                realm,
                RealmConfig {
                    disclose_caller: true,
                    ..Default::default()
                },
            )
            .unwrap();
    }
    let connect = |realm: &'static str| router.connect_internal(realm, "user", "trusted", Box::new(Codec::Json));
    let target = connect("target").await.unwrap();
    target
        .register("echo", |_| async { RpcResult::arg(1) })
        .send()
        .await
        .unwrap();
    let backend = router.clone();
    let factory: SessionFactory = Arc::new(move |_| {
        let backend = backend.clone();
        Box::pin(async move {
            let (peer, details) = backend
                .connect_internal_peer("target", "caller", "trusted", Box::new(Codec::Json), 16)
                .await?;
            Ok(Session::new(details, Box::new(SlowClose(peer)), Box::new(Codec::Json)))
        })
    });
    let bridge = Bridge::new(
        connect("source").await.unwrap(),
        target.clone(),
        vec![BridgeRoute::exact("echo")],
        Some(factory),
    )
    .await
    .unwrap();
    let mut callers = Vec::new();
    for _ in 0..CALLERS {
        let caller = connect("source").await.unwrap();
        let result = caller.call("echo").send().await.unwrap();
        assert!(result.error.is_none(), "{:?}", result.error);
        callers.push(caller);
    }
    tokio::time::timeout(Duration::from_millis(1500), bridge.close())
        .await
        .expect("caller sessions closed one after another")
        .unwrap();
    router.close();
}
