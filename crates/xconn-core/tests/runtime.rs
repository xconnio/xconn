use std::{collections::HashMap, sync::Arc, time::Duration};
use wampproto::authenticators::{
    anonymous::AnonymousAuthenticator,
    authenticator::ClientAuthenticator,
    cryptosign::CryptoSignAuthenticator,
    server::{AuthRequest, AuthResponse, CRAKey, ServerAuthenticator},
    ticket::TicketAuthenticator,
    wampcra::WAMPCRAAuthenticator,
};
use xconn_core::Result as RpcResult;
use xconn_core::{
    *,
    {
        client::Client,
        rawsocket::client_handshake,
        router::{Action, EventHistory, HistoryRule, MatchPolicy, Permission, RealmConfig, Router},
        server::Server,
    },
};

fn auth() -> Box<dyn ClientAuthenticator + Send + Sync> {
    Box::new(AnonymousAuthenticator::default())
}

async fn bounded<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(8), future)
        .await
        .expect("operation timed out")
}

fn serializers() -> Vec<Box<dyn Serializer>> {
    vec![Box::new(Codec::Json), Box::new(Codec::Cbor), Box::new(Codec::MsgPack)]
}

#[tokio::test]
async fn client_router_matrix() {
    bounded(async {
        for (transport, expected) in [("memory", None), ("ws", Some("websocket")), ("rs", Some("rawsocket"))] {
            for serializer in serializers() {
                let router = Router::new();
                router.add_realm("realm", RealmConfig::default()).unwrap();
                let server = match transport {
                    "ws" => Some(
                        Server::websocket(router.clone(), "127.0.0.1:0".parse().unwrap())
                            .await
                            .unwrap(),
                    ),
                    "rs" => Some(
                        Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
                            .await
                            .unwrap(),
                    ),
                    _ => None,
                };
                let connect = || {
                    let router = router.clone();
                    let serializer = serializer.clone();
                    let uri = server.as_ref().map(|s| format!("{transport}://{}", s.local_addr));
                    async move {
                        if let Some(uri) = uri {
                            Client::new(serializer, auth()).connect(&uri, "realm").await.unwrap()
                        } else {
                            router.connect("realm", serializer, auth()).await.unwrap()
                        }
                    }
                };
                let callee = connect().await;
                let caller = connect().await;
                assert_eq!(caller.transport(), expected);
                if transport != "memory" {
                    caller.ping(Duration::from_secs(1)).await.unwrap();
                }
                let registration = callee
                    .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                    .send()
                    .await
                    .unwrap();
                assert!(registration.error.is_none());
                let reply = caller.call("echo").arg("hello").send().await.unwrap();
                assert_eq!(reply.args.unwrap(), vec![Value::Str("hello".into())]);
                if transport == "ws" {
                    // A single frame can span several reads of the WebSocket buffer.
                    let payload = "x".repeat(64 * 1024);
                    let reply = caller.call("echo").arg(payload.clone()).await.unwrap();
                    assert_eq!(reply.args.unwrap(), vec![Value::Str(payload)]);
                }
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                let sub = callee
                    .subscribe("test", move |event| {
                        let tx = tx.clone();
                        async move {
                            let _ = tx.send(event.args);
                        }
                    })
                    .send()
                    .await
                    .unwrap();
                assert!(sub.error.is_none());
                let ack = caller
                    .publish("test")
                    .arg(42)
                    .option("acknowledge", true)
                    .send()
                    .await
                    .unwrap()
                    .unwrap();
                assert!(ack.error.is_none());
                assert_eq!(rx.recv().await.unwrap(), vec![Value::Int(42)]);
                assert!(callee.unsubscribe(sub.subscription_id).await.unwrap().is_none());
                assert!(callee.unregister(registration.registration_id).await.unwrap().is_none());
                let reply = caller.call("echo").send().await.unwrap();
                assert_eq!(reply.error.unwrap().uri, "wamp.error.no_such_procedure");
                // Remote request errors must be surfaced immediately rather than timing out.
                assert!(callee.unregister(registration.registration_id).await.unwrap().is_some());
                assert!(callee.unsubscribe(sub.subscription_id).await.unwrap().is_some());
                caller.leave().await.unwrap();
                callee.leave().await.unwrap();
                router.close();
            }
        }
    })
    .await;
}

#[tokio::test]
async fn progressive_results_errors_and_cancel() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let caller = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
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
async fn disconnect_unblocks_pending_call() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let caller = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        callee
            .register_context("wait", HashMap::new(), move |context| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(());
                    context.cancelled().await;
                    RpcResult::arg(0)
                }
            })
            .await
            .unwrap();
        let call = caller.call("wait").stream().await.unwrap();
        rx.recv().await.unwrap();
        callee.close().await.unwrap();
        assert!(call.receive().await.is_err());
        caller.leave().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn cancelled_returns_after_reply() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let caller = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        callee
            .register_context("done", HashMap::new(), move |context| {
                let tx = tx.clone();
                async move {
                    tokio::spawn(async move {
                        context.cancelled().await;
                        let _ = tx.send(context.is_cancelled());
                    });
                    RpcResult::arg(0)
                }
            })
            .await
            .unwrap();
        assert!(caller.call("done").send().await.unwrap().error.is_none());
        assert_eq!(rx.recv().await, Some(false));
        caller.leave().await.unwrap();
        callee.leave().await.unwrap();
    })
    .await;
}

struct Policy;
impl ServerAuthenticator for Policy {
    fn methods(&self) -> Vec<String> {
        vec![
            "anonymous".into(),
            "ticket".into(),
            "wampcra".into(),
            "cryptosign".into(),
        ]
    }

    fn authenticate(
        &self,
        request: &AuthRequest,
    ) -> std::result::Result<AuthResponse, wampproto::messages::types::Error> {
        if request.method == "ticket" && request.ticket.as_deref() != Some("secret") {
            return Err(wampproto::messages::types::Error::new("bad ticket"));
        }
        let mut response = AuthResponse::new("user", "trusted");
        if request.method == "wampcra" {
            response.cra = Some(CRAKey::from_secret("secret", None)?);
        }
        Ok(response)
    }
}

#[tokio::test]
async fn authentication_matrix_and_authorization() {
    bounded(async {
        let router = Router::new();
        let config = RealmConfig {
            authentication: Arc::new(|| Box::new(Policy)),
            ..Default::default()
        };
        router.add_realm("realm", config).unwrap();
        for serializer in serializers() {
            let methods: Vec<Box<dyn ClientAuthenticator + Send + Sync>> = vec![
                auth(),
                Box::new(TicketAuthenticator::new("user", "secret", HashMap::new())),
                Box::new(WAMPCRAAuthenticator::new("user", "secret", HashMap::new())),
                Box::new(CryptoSignAuthenticator::try_new("user", &"11".repeat(32), HashMap::new()).unwrap()),
            ];
            for auth in methods {
                let session = router.connect("realm", serializer.clone(), auth).await.unwrap();
                session.leave().await.unwrap();
            }
        }
        assert!(
            router
                .connect(
                    "realm",
                    Box::new(Codec::Json),
                    Box::new(TicketAuthenticator::new("user", "bad", HashMap::new()))
                )
                .await
                .is_err()
        );
        assert!(router.connect("missing", Box::new(Codec::Json), auth()).await.is_err());
        let config = RealmConfig {
            roles: HashMap::new(),
            ..Default::default()
        };
        router.add_realm("denied", config).unwrap();
        let denied = router.connect("denied", Box::new(Codec::Json), auth()).await.unwrap();
        let reply = denied.call("echo").send().await.unwrap();
        assert_eq!(reply.error.unwrap().uri, "wamp.error.not_authorized");
        denied.leave().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn progressive_inputs_keep_the_request_id() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let caller = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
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
async fn session_meta_api_queries_events_and_kill() {
    bounded(async {
        let router = Router::new();
        router
            .add_realm(
                "realm",
                RealmConfig {
                    meta_api: true,
                    ..Default::default()
                },
            )
            .unwrap();
        let admin = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        admin
            .subscribe("wamp.session.on_join", move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.args);
                }
            })
            .send()
            .await
            .unwrap();
        let client = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        assert!(matches!(rx.recv().await.unwrap()[0], Value::Dict(_)));
        let count = admin.call("wamp.session.count").send().await.unwrap();
        assert_eq!(count.args.unwrap(), vec![Value::Int(2)]);
        let details = admin
            .call("wamp.session.get")
            .arg(client.details().id())
            .send()
            .await
            .unwrap();
        assert!(matches!(details.args.unwrap()[0], Value::Dict(_)));
        assert!(
            admin
                .call("wamp.session.kill")
                .arg(admin.details().id())
                .send()
                .await
                .unwrap()
                .error
                .is_some()
        );
        assert!(
            admin
                .call("wamp.session.kill")
                .arg(client.details().id())
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        client.wait_disconnect().await;
        admin.leave().await.unwrap();
        router.close();
    })
    .await;
}

#[tokio::test]
async fn only_the_router_uses_wamp_uris() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let denied = Some("wamp.error.not_authorized".to_owned());

        for (uri, policy) in [
            ("wamp.session.count", "exact"),
            ("wamp.", "prefix"),
            ("wamp", "prefix"),
            ("wamp..count", "wildcard"),
        ] {
            let reply = session
                .register(uri, |_| async { RpcResult::default() })
                .option("match", policy)
                .await
                .unwrap();
            assert_eq!(reply.error.map(|e| e.uri), denied, "{policy} {uri}");
        }
        let publish = async |topic: &str| {
            let reply = session.publish(topic).option("acknowledge", true).await.unwrap();
            reply.unwrap().error.map(|e| e.uri)
        };
        assert_eq!(publish("wamp.session.on_leave").await, denied);
        assert_eq!(publish("wampum.session").await, None);

        // A pattern that also matches reserved URIs answers only the others.
        for (uri, policy) in [("", "prefix"), (".session.count", "wildcard")] {
            let reply = session
                .register(uri, |_| async { RpcResult::default() })
                .option("match", policy)
                .await
                .unwrap();
            assert!(reply.error.is_none(), "{policy} {uri}");
        }
        assert!(session.call("app.session.count").await.unwrap().error.is_none());
        let reply = session.call("wamp.session.count").await.unwrap();
        assert_eq!(reply.error.unwrap().uri, "wamp.error.no_such_procedure");
    })
    .await;
}

#[tokio::test]
async fn malformed_uris_are_refused() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        for (uri, policy, valid) in [
            ("com.a-b_1.ünï", "exact", true),
            ("", "exact", false),
            ("a b", "exact", false),
            ("a.#b", "exact", false),
            ("a..b", "exact", false),
            ("a.b.", "exact", false),
            ("a.b.", "prefix", true),
            ("a. b", "prefix", false),
            ("a..b", "wildcard", true),
            ("a..#", "wildcard", false),
        ] {
            let register = session
                .register(uri, |_| async { RpcResult::default() })
                .option("match", policy);
            let subscribe = session.subscribe(uri, |_| async {}).option("match", policy);
            let mut errors = vec![register.await.unwrap().error, subscribe.await.unwrap().error];
            if policy == "exact" {
                let publish = session.publish(uri).option("acknowledge", true);
                errors.push(publish.await.unwrap().unwrap().error);
                errors.push(session.call(uri).await.unwrap().error);
            }
            for error in errors {
                let expected = (!valid).then(|| "wamp.error.invalid_uri".to_owned());
                assert_eq!(error.map(|e| e.uri), expected, "{policy} {uri:?}");
            }
        }
    })
    .await;
}

#[tokio::test]
async fn session_meta_api_leaves_out_the_routers_own_sessions() {
    bounded(async {
        let router = Router::new();
        router
            .add_realm(
                "realm",
                RealmConfig {
                    meta_api: true,
                    roles: ["service", "anonymous"]
                        .map(|role| (role.into(), vec![xconn_core::router::Permission::all()]))
                        .into(),
                    ..Default::default()
                },
            )
            .unwrap();
        let admin = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (tx, mut joins) = tokio::sync::mpsc::unbounded_channel();
        admin
            .subscribe("wamp.session.on_join", move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.args);
                }
            })
            .send()
            .await
            .unwrap();
        let service = router
            .connect_own("realm", "service", "service", Box::new(Codec::Json))
            .await
            .unwrap();
        let registered = service
            .register("service.ping", |_| async { RpcResult::default() })
            .send()
            .await
            .unwrap();
        assert!(registered.error.is_none(), "{:?}", registered.error);
        let client = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let joined = format!("{:?}", joins.recv().await.unwrap());
        assert!(!joined.contains("service"), "{joined}");
        // An application's in-process session is a client like any other.
        let app = router
            .connect_internal("realm", "app", "service", Box::new(Codec::Json))
            .await
            .unwrap();
        let joined = format!("{:?}", joins.recv().await.unwrap());
        assert!(joined.contains("app"), "{joined}");

        let count = admin.call("wamp.session.count").send().await.unwrap();
        assert_eq!(count.args.unwrap(), vec![Value::Int(3)]);
        let get = admin
            .call("wamp.session.get")
            .arg(service.details().id())
            .send()
            .await
            .unwrap();
        assert!(get.error.is_some());
        let kill = admin
            .call("wamp.session.kill")
            .arg(service.details().id())
            .send()
            .await
            .unwrap();
        assert!(kill.error.is_some());
        admin.call("wamp.session.kill_all").send().await.unwrap();
        client.wait_disconnect().await;
        app.wait_disconnect().await;
        let ping = admin.call("service.ping").send().await.unwrap();
        assert!(ping.error.is_none(), "{:?}", ping.error);
        admin.leave().await.unwrap();
        router.close();
    })
    .await;
}

#[tokio::test]
async fn shared_subscription_handles_and_cancelled_futures() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let first_tx = tx.clone();
        let first = session
            .subscribe("topic", move |_| {
                let tx = first_tx.clone();
                async move {
                    let _ = tx.send(1);
                }
            })
            .send_handle()
            .await
            .unwrap();
        let second = session
            .subscribe("topic", move |_| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(2);
                }
            })
            .send_handle()
            .await
            .unwrap();
        assert_eq!(first.id, second.id);
        first.unsubscribe().await.unwrap();
        session
            .publish("topic")
            .option("acknowledge", true)
            .option("exclude_me", false)
            .send()
            .await
            .unwrap();
        assert_eq!(rx.recv().await, Some(2));
        assert!(rx.try_recv().is_err());
        second.unsubscribe().await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        session
            .register_context("wait", HashMap::new(), move |context| {
                let tx = tx.clone();
                async move {
                    context.cancelled().await;
                    let _ = tx.send(());
                    RpcResult::arg(0)
                }
            })
            .await
            .unwrap();
        let call = session.call("wait").stream().await.unwrap();
        drop(call);
        rx.recv().await.unwrap();
        assert!(session.connected());
        session.leave().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn portable_management_is_protected_and_controls_sessions() {
    bounded(async {
        use xconn_core::management::*;
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let management = Management::start(router.clone(), None).await.unwrap();
        let guest = router.connect(REALM, Box::new(Codec::Json), auth()).await.unwrap();
        assert!(guest.call(LIST_REALMS).send().await.unwrap().error.is_some());
        let admin = router
            .connect_internal(REALM, "admin", "trusted", Box::new(Codec::Json))
            .await
            .unwrap();
        let user = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let response = admin.call(LIST_REALMS).send().await.unwrap();
        assert!(response.error.is_none());
        let response = admin
            .call(LIST_SESSIONS)
            .arg("realm")
            .kwarg("limit", 1)
            .send()
            .await
            .unwrap();
        assert!(response.error.is_none());
        assert_eq!(response.kwargs.unwrap()["total"], Value::Int(1));
        let response = admin
            .call(KILL_SESSION)
            .arg("realm")
            .arg(user.details().id())
            .send()
            .await
            .unwrap();
        assert!(response.error.is_none());
        user.wait_disconnect().await;
        guest.leave().await.unwrap();
        admin.leave().await.unwrap();
        management.close().await;
        router.close();
    })
    .await;
}

#[test]
fn permissions_grant_only_the_selected_actions_and_uris() {
    let rule = Permission::exact("app.echo");
    assert!(!rule.allows(Action::Call, "app.echo"));
    let rule = rule.allow([Action::Call]).allow([Action::Register]);
    assert!(rule.allows(Action::Call, "app.echo"));
    assert!(rule.allows(Action::Register, "app.echo"));
    assert!(!rule.allows(Action::Publish, "app.echo"));
    assert!(!rule.allows(Action::Call, "app.echo.other"));

    let rule = Permission::wildcard("device..status").allow([Action::Publish, Action::Subscribe]);
    assert!(rule.allows(Action::Subscribe, "device.one.status"));
    assert!(!rule.allows(Action::Publish, "device.one.name"));
}

#[tokio::test]
async fn permissions_cover_the_entire_requested_pattern() {
    bounded(async {
        for (rule, uri, policy, allowed) in [
            (Permission::exact("com.a"), "com.a", "exact", true),
            (Permission::exact("com.a"), "com.a", "prefix", false),
            (Permission::exact("com."), "com.", "prefix", false),
            (Permission::exact("com..a"), "com..a", "wildcard", false),
            (Permission::wildcard("com..a"), "com.b.a", "exact", true),
            (Permission::wildcard("com..a"), "com..a", "wildcard", true),
            (Permission::wildcard("com..a"), "com.b.a", "prefix", false),
            (Permission::prefix("com."), "com.a", "prefix", true),
            (Permission::prefix("com."), "com..a", "wildcard", true),
            (Permission::prefix("com."), "com", "prefix", false),
            (Permission::prefix("com."), "..a", "wildcard", false),
        ] {
            let case = format!("{rule:?} {policy} {uri}");
            let router = Router::new();
            let config = RealmConfig {
                roles: HashMap::from([(
                    "anonymous".into(),
                    vec![rule.allow([Action::Subscribe, Action::Register])],
                )]),
                ..Default::default()
            };
            router.add_realm("realm", config).unwrap();
            let client = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
            let sub = client
                .subscribe(uri, |_| async {})
                .option("match", policy)
                .await
                .unwrap();
            let reg = client
                .register(uri, |_| async { RpcResult::default() })
                .option("match", policy)
                .await
                .unwrap();
            for error in [sub.error, reg.error] {
                let expected = (!allowed).then_some("wamp.error.not_authorized");
                assert_eq!(error.as_ref().map(|error| error.uri.as_str()), expected, "{case}");
            }
            client.leave().await.unwrap();
            router.close();
        }
    })
    .await;
}

#[tokio::test]
async fn authorizer_receives_the_action_uri_and_requested_match_policy() {
    bounded(async {
        let router = Router::new();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let config = RealmConfig {
            roles: HashMap::from([(
                "anonymous".into(),
                vec![Permission::prefix("public.").allow([Action::Call])],
            )]),
            authorizer: Some(Arc::new(move |_, request| {
                tx.send((request.action, request.uri.to_owned(), request.matching))
                    .unwrap();
                request.action != Action::Call
            })),
            ..Default::default()
        };
        router.add_realm("realm", config).unwrap();
        let client = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let sub = client
            .subscribe("device.", |_| async {})
            .option("match", "prefix")
            .await
            .unwrap();
        assert!(sub.error.is_none());
        client.publish("device.a").option("acknowledge", true).await.unwrap();
        let reg = client
            .register("public..echo", |_| async { RpcResult::default() })
            .option("match", "wildcard")
            .await
            .unwrap();
        assert!(reg.error.is_none());
        assert!(client.call("public.a.echo").await.unwrap().error.is_none());
        let denied = client.call("private.echo").await.unwrap();
        assert_eq!(denied.error.unwrap().uri, "wamp.error.not_authorized");
        for (action, uri, policy) in [
            (Action::Subscribe, "device.", MatchPolicy::Prefix),
            (Action::Publish, "device.a", MatchPolicy::Exact),
            (Action::Register, "public..echo", MatchPolicy::Wildcard),
            (Action::Call, "private.echo", MatchPolicy::Exact),
        ] {
            assert_eq!(rx.try_recv().unwrap(), (action, uri.to_owned(), policy));
        }
        assert!(rx.try_recv().is_err());
        client.leave().await.unwrap();
        router.close();
    })
    .await;
}

fn get_events(session: &Session, subscription: i64) -> xconn_core::requests::CallBuilder<'_> {
    session.call("wamp.subscription.get_events").arg(subscription)
}

#[tokio::test]
async fn history_permissions_cover_the_entire_subscription_pattern() {
    bounded(async {
        let router = Router::new();
        let reader = vec![
            Permission::prefix("").allow([Action::Call, Action::Subscribe]),
            Permission::exact("com.").allow([Action::History]),
            Permission::exact("com..status").allow([Action::History]),
        ];
        let archive = vec![Permission::prefix("com.").allow([Action::History])];
        router
            .add_realm(
                "realm",
                RealmConfig {
                    event_history: EventHistory::new().rule(HistoryRule::prefix("com.")),
                    roles: HashMap::from([
                        ("anonymous".into(), vec![Permission::all()]),
                        ("reader".into(), reader),
                        ("archive".into(), archive),
                    ]),
                    ..Default::default()
                },
            )
            .unwrap();
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let reader = router
            .connect_own("realm", "reader", "reader", Box::new(Codec::Json))
            .await
            .unwrap();
        let archive = router
            .connect_own("realm", "archive", "archive", Box::new(Codec::Json))
            .await
            .unwrap();
        session
            .publish("com.a.status")
            .arg(1)
            .option("acknowledge", true)
            .await
            .unwrap();
        assert_eq!(archive.history("com.a.status").await.unwrap().len(), 1);
        assert!(
            archive
                .subscribe("com.a.status", |_| async {})
                .await
                .unwrap()
                .error
                .is_some()
        );
        assert!(reader.history("com.a.status").await.is_err());
        for (topic, policy) in [("com.", "prefix"), ("com..status", "wildcard")] {
            let sub = session
                .subscribe(topic, |_| async {})
                .option("match", policy)
                .await
                .unwrap();
            let result = get_events(&session, sub.subscription_id).await.unwrap();
            assert!(matches!(&result.args.unwrap()[0], Value::List(events) if events.len() == 1));
            for denied in [&reader, &archive] {
                let result = get_events(denied, sub.subscription_id).await.unwrap();
                assert_eq!(result.error.unwrap().uri, "wamp.error.not_authorized");
            }
            let matching = if policy == "prefix" {
                MatchPolicy::Prefix
            } else {
                MatchPolicy::Wildcard
            };
            router
                .set_authorizer(
                    "realm",
                    Arc::new(move |_, request| {
                        request.action == Action::History
                            && request.uri == topic
                            && request.matching == matching
                            && request.message().as_any().is::<wampproto::messages::call::Call>()
                    }),
                )
                .unwrap();
            let result = get_events(&reader, sub.subscription_id).await.unwrap();
            assert!(matches!(&result.args.unwrap()[0], Value::List(events) if events.len() == 1));
        }
        for s in [archive, reader, session] {
            s.leave().await.unwrap();
        }
        router.close();
    })
    .await;
}

#[tokio::test]
async fn event_history_is_read_through_get_events() {
    bounded(async {
        let router = Router::new();
        let reader = Permission::exact("wamp.subscription.get_events").allow([Action::Call]);
        router
            .add_realm(
                "realm",
                RealmConfig {
                    event_history: EventHistory::new().rule(HistoryRule::prefix("com.").max_samples(2)),
                    roles: HashMap::from([
                        ("anonymous".into(), vec![Permission::all()]),
                        ("reader".into(), vec![reader]),
                    ]),
                    ..Default::default()
                },
            )
            .unwrap();
        router.add_realm("plain", RealmConfig::default()).unwrap();
        let empty = RealmConfig {
            event_history: EventHistory::new().rule(HistoryRule::exact("com.a").max_samples(0)),
            ..Default::default()
        };
        assert!(router.add_realm("empty", empty).is_err());
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let features = &session.details().roles()["broker"];
        let Value::Dict(broker) = features else {
            panic!("missing broker role")
        };
        assert!(matches!(&broker["features"], Value::Dict(f) if f.contains_key("event_history")));
        let subscription = session.subscribe("com.a", |_| async {}).send().await.unwrap();
        for i in 0..3 {
            session
                .publish("com.a")
                .arg(i)
                .option("acknowledge", true)
                .send()
                .await
                .unwrap();
        }
        let events = get_events(&session, subscription.subscription_id).send().await.unwrap();
        let Some(Value::List(events)) = events.args.unwrap().first().cloned() else {
            panic!("events are a list");
        };
        let args: Vec<_> = events
            .iter()
            .map(|e| match e {
                Value::Dict(e) => e["args"].clone(),
                _ => panic!("an event is a dictionary"),
            })
            .collect();
        assert_eq!(
            args,
            vec![Value::List(vec![Value::Int(1)]), Value::List(vec![Value::Int(2)])]
        );
        let newest = get_events(&session, subscription.subscription_id)
            .kwarg("reverse", true)
            .kwarg("limit", 1)
            .send()
            .await
            .unwrap();
        assert!(matches!(&newest.args.unwrap()[0], Value::List(events) if events.len() == 1));
        let error = |result: xconn_core::Result| result.error.map(|e| e.uri);
        assert_eq!(
            error(get_events(&session, 999).send().await.unwrap()).as_deref(),
            Some("wamp.error.no_such_subscription")
        );
        assert_eq!(
            error(session.call("wamp.subscription.get_events").send().await.unwrap()).as_deref(),
            Some("wamp.error.invalid_argument")
        );

        let reader = router
            .connect_own("realm", "reader", "reader", Box::new(Codec::Json))
            .await
            .unwrap();
        assert_eq!(
            error(get_events(&reader, subscription.subscription_id).send().await.unwrap()).as_deref(),
            Some("wamp.error.not_authorized")
        );
        // A grant for a live subscription alone does not grant historical access.
        router
            .set_authorizer(
                "realm",
                Arc::new(|_, request| request.action == Action::Subscribe && request.uri == "com.a"),
            )
            .unwrap();
        assert_eq!(
            error(get_events(&reader, subscription.subscription_id).await.unwrap()).as_deref(),
            Some("wamp.error.not_authorized")
        );
        router
            .set_authorizer(
                "realm",
                Arc::new(|_, request| {
                    matches!(request.action, Action::Subscribe | Action::History)
                        && request.uri == "com.a"
                        && request.matching == MatchPolicy::Exact
                }),
            )
            .unwrap();
        assert!(
            get_events(&reader, subscription.subscription_id)
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );

        // Without history rules the procedure is not the router's.
        let plain = router.connect("plain", Box::new(Codec::Json), auth()).await.unwrap();
        assert_eq!(
            error(get_events(&plain, 1).send().await.unwrap()).as_deref(),
            Some("wamp.error.no_such_procedure")
        );
        for session in [session, reader, plain] {
            session.leave().await.unwrap();
        }
        router.close();
    })
    .await;
}

#[tokio::test]
async fn event_history_is_read_by_topic_before_anyone_subscribes() {
    bounded(async {
        let router = Router::new();
        let reader = Permission::exact("io.xconn.history").allow([Action::Call]);
        router
            .add_realm(
                "realm",
                RealmConfig {
                    event_history: EventHistory::new().rule(HistoryRule::prefix("com.").max_samples(2)),
                    roles: HashMap::from([
                        ("anonymous".into(), vec![Permission::all()]),
                        ("reader".into(), vec![reader]),
                    ]),
                    ..Default::default()
                },
            )
            .unwrap();
        router.add_realm("plain", RealmConfig::default()).unwrap();
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        for i in 0..3 {
            session
                .publish("com.b")
                .arg(i)
                .option("acknowledge", true)
                .option("disclose_me", i == 2)
                .send()
                .await
                .unwrap();
        }

        let events = session.history("com.b").await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].args, [Value::Int(1)]);
        assert_eq!(events[1].args, [Value::Int(2)]);
        assert!(events[0].publication < events[1].publication);
        assert_eq!(events[0].topic, "com.b");
        assert!(events[0].timestamp.ends_with('Z'));
        assert_eq!(
            (events[0].publisher, events[1].publisher),
            (None, Some(session.details().id()))
        );
        let newest = session.history("com.b").reverse(true).limit(1).await.unwrap();
        assert_eq!(newest.len(), 1);
        assert_eq!(newest[0].args, [Value::Int(2)]);
        let after = session
            .history("com.b")
            .after_publication(events[0].publication)
            .await
            .unwrap();
        assert_eq!(after.len(), 1);
        assert!(session.history("com.none").await.unwrap().is_empty());
        let uri =
            |result: std::result::Result<Vec<HistoricalEvent>, Error>| result.unwrap_err().application.map(|e| e.uri);
        assert_eq!(
            uri(session.history("com.b").limit(0).await).as_deref(),
            Some("wamp.error.invalid_argument")
        );

        // Permission to call the procedure alone does not grant topic history access.
        let reader = router
            .connect_own("realm", "reader", "reader", Box::new(Codec::Json))
            .await
            .unwrap();
        assert_eq!(
            uri(reader.history("com.b").await).as_deref(),
            Some("wamp.error.not_authorized")
        );
        router
            .set_authorizer(
                "realm",
                Arc::new(|_, request| request.action == Action::History && request.uri == "com.b"),
            )
            .unwrap();
        assert_eq!(reader.history("com.b").await.unwrap().len(), 2);

        let plain = router.connect("plain", Box::new(Codec::Json), auth()).await.unwrap();
        let registration = plain
            .register("io.xconn.history", |_| async { RpcResult::default() })
            .await
            .unwrap();
        assert!(registration.error.is_some());
        assert_eq!(
            uri(plain.history("com.b").await).as_deref(),
            Some("wamp.error.no_such_procedure")
        );
        for session in [session, reader, plain] {
            session.leave().await.unwrap();
        }
        router.close();
    })
    .await;
}

#[tokio::test]
async fn authorization_callbacks_can_query_router() {
    bounded(async {
        let router = Router::new();
        let policy_router = router.clone();
        let config = RealmConfig {
            roles: HashMap::new(),
            authorizer: Some(Arc::new(move |details, _| {
                policy_router.sessions(&details.realm).is_ok()
            })),
            ..Default::default()
        };
        router.add_realm("realm", config).unwrap();
        let client = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let registration = client
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        assert!(registration.error.is_none());
        assert!(client.call("echo").send().await.unwrap().error.is_none());
        client.leave().await.unwrap();
        router.close();
    })
    .await;
}

#[tokio::test]
async fn pattern_fanout_disclosure_and_shared_registration() {
    bounded(async {
        let router = Router::new();
        router
            .add_realm(
                "realm",
                RealmConfig {
                    disclose_caller: true,
                    disclose_publisher: true,
                    ..Default::default()
                },
            )
            .unwrap();
        let subscriber = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let publisher = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        for (topic, matching) in [
            ("com.example.event", "exact"),
            ("com.example.", "prefix"),
            ("com..event", "wildcard"),
        ] {
            let tx = tx.clone();
            subscriber
                .subscribe(topic, move |event| {
                    let tx = tx.clone();
                    async move {
                        let _ = tx.send(event.details);
                    }
                })
                .option("match", matching)
                .send()
                .await
                .unwrap();
        }
        publisher
            .publish("com.example.event")
            .option("acknowledge", true)
            .send()
            .await
            .unwrap();
        for _ in 0..3 {
            let details = rx.recv().await.unwrap();
            assert_eq!(details["publisher"], Value::Int(publisher.details().id()));
        }
        let first = subscriber
            .register("shared", |inv| async move {
                assert!(inv.details.contains_key("caller"));
                RpcResult::arg(1)
            })
            .option("invoke", "roundrobin")
            .send()
            .await
            .unwrap();
        let second = publisher
            .register("shared", |_| async { RpcResult::arg(2) })
            .option("invoke", "roundrobin")
            .send()
            .await
            .unwrap();
        assert!(first.error.is_none());
        assert!(second.error.is_none());
        let mut replies = Vec::new();
        for _ in 0..2 {
            replies.push(publisher.call("shared").send().await.unwrap().args.unwrap()[0].clone());
        }
        assert!(replies.contains(&Value::Int(1)));
        assert!(replies.contains(&Value::Int(2)));
        subscriber.unregister(first.registration_id).await.unwrap();
        assert_eq!(
            publisher.call("shared").send().await.unwrap().args.unwrap(),
            vec![Value::Int(2)]
        );
        subscriber.leave().await.unwrap();
        publisher.leave().await.unwrap();
        router.close();
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn progressive_chunks_start_in_wire_order_without_serializing_completion() {
    bounded(async {
        let router = Router::new();
        router.add_realm("ordered", RealmConfig::default()).unwrap();
        let callee = router.connect("ordered", Box::new(Codec::Cbor), auth()).await.unwrap();
        let caller = router.connect("ordered", Box::new(Codec::Cbor), auth()).await.unwrap();
        let (seen, mut received) = tokio::sync::mpsc::unbounded_channel();
        let gate = Arc::new(tokio::sync::Notify::new());
        let release = gate.clone();
        callee
            .register_context("chunks", HashMap::new(), move |context| {
                let seen = seen.clone();
                let gate = gate.clone();
                async move {
                    seen.send(context.invocation.args[0].clone()).unwrap();
                    if context.invocation.details.get("progress") == Some(&Value::Bool(true)) {
                        gate.notified().await;
                        RpcResult::no_result()
                    } else {
                        RpcResult::arg("done")
                    }
                }
            })
            .await
            .unwrap();
        let call = caller
            .call("chunks")
            .arg(0)
            .stream_with(StreamOptions {
                progressive_input: true,
                ..Default::default()
            })
            .await
            .unwrap();
        for chunk in 1..127 {
            call.write(vec![Value::Int(chunk)], HashMap::new()).await.unwrap();
        }
        call.end(vec![Value::Int(127)], HashMap::new()).await.unwrap();
        for expected in 0..128 {
            assert_eq!(received.recv().await.unwrap(), Value::Int(expected));
        }
        assert_eq!(
            call.receive().await.unwrap().unwrap().args.unwrap(),
            vec![Value::Str("done".into())]
        );
        release.notify_waiters();
        caller.close().await.unwrap();
        callee.close().await.unwrap();
        router.close();
    })
    .await;
}

#[tokio::test]
async fn trusted_attachment_retains_identity_and_survives_id_reuse() {
    bounded(async {
        use wampproto::messages::{register::Register, registered::Registered};
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let details =
            wampproto::types::SessionDetails::new(123, "realm".into(), "local".into(), "trusted".into(), false);
        let attach = || router.connect_internal_peer_with_details(details.clone(), Box::new(Codec::Json), 16);
        let (old, metadata) = attach().await.unwrap();
        assert_eq!(metadata.id(), 123);
        assert_eq!(metadata.authid(), "local");
        assert!(attach().await.is_err());
        router.kill_session("realm", 123, "wamp.close.normal").unwrap();
        let (replacement, _) = attach().await.unwrap();
        old.close().await.unwrap();
        // Allow both normal completion and the old RAII guard to run.
        tokio::time::sleep(Duration::from_millis(30)).await;
        let codec = Codec::Json;
        let request = Register {
            request_id: 1,
            options: HashMap::new(),
            procedure: "echo".into(),
        };
        replacement.write(codec.serialize(&request).unwrap()).await.unwrap();
        let response = codec.deserialize(replacement.read().await.unwrap()).unwrap();
        assert!(
            response.as_any().is::<Registered>(),
            "{:?}",
            response.marshal().unwrap()
        );
        replacement.close().await.unwrap();
        router.close();
        let mut invalid = details.clone();
        invalid.id = 0;
        assert!(
            router
                .connect_internal_peer_with_details(invalid, Box::new(Codec::Json), 16)
                .await
                .is_err()
        );
    })
    .await;
}

#[test]
fn websocket_negotiation_honors_offered_order_and_supported_filter() {
    use xconn_core::server::{select_websocket_protocol, websocket_protocols};
    let supported = websocket_protocols();
    assert_eq!(
        select_websocket_protocol(" unknown, wamp.2.cbor, wamp.2.json ", &supported),
        Some("wamp.2.cbor")
    );
    assert_eq!(
        select_websocket_protocol("wamp.2.cbor, wamp.2.json", &["wamp.2.json".into()]),
        Some("wamp.2.json")
    );
    let offered = "io.xconn.1, wamp.2.json";
    let expected = if cfg!(feature = "yamux") {
        "io.xconn.1"
    } else {
        "wamp.2.json"
    };
    assert_eq!(select_websocket_protocol(offered, &supported), Some(expected));
    assert_eq!(
        select_websocket_protocol(offered, &["wamp.2.json".into()]),
        Some("wamp.2.json")
    );
    assert_eq!(select_websocket_protocol(offered, &["io.xconn.1".into()]), None);
    assert_eq!(
        select_websocket_protocol("io.xconn.2, wamp.2.json", &supported),
        Some("wamp.2.json")
    );
    assert_eq!(select_websocket_protocol("", &supported), None);
    assert_eq!(select_websocket_protocol("unknown", &["unknown".into()]), None);
    assert_eq!(select_websocket_protocol("wamp.2.json", &[]), None);
}

#[tokio::test]
async fn welcome_meta_api_features_follow_the_selected_realm() {
    bounded(async {
        let router = Router::new();
        for enabled in [false, true] {
            let realm = if enabled { "meta" } else { "basic" };
            router
                .add_realm(
                    realm,
                    RealmConfig {
                        meta_api: enabled,
                        ..Default::default()
                    },
                )
                .unwrap();
            for codec in serializers() {
                let session = router.connect(realm, codec, auth()).await.unwrap();
                for name in ["broker", "dealer"] {
                    let Value::Dict(role) = &session.details().roles()[name] else {
                        panic!("invalid role")
                    };
                    let Value::Dict(features) = &role["features"] else {
                        panic!("invalid features")
                    };
                    assert_eq!(features.get("session_meta_api"), enabled.then_some(&Value::Bool(true)));
                }
                let count = session.call("wamp.session.count").send().await.unwrap();
                if enabled {
                    assert!(count.error.is_none());
                    assert_eq!(count.args, Some(vec![Value::Int(1)]));
                } else {
                    assert_eq!(count.error.unwrap().uri, "wamp.error.no_such_procedure");
                }
                session.leave().await.unwrap();
            }
        }
        router.close();
    })
    .await;
}

#[tokio::test]
async fn unsolicited_intermediate_result_fails_the_call_and_closes_the_transport() {
    use xconn_core::peer::MemoryPeer;
    bounded(async {
        let (peer, remote) = MemoryPeer::pair(8);
        let session = xconn_core::session::Session::new(
            SessionDetails::new(1, "realm".into(), String::new(), String::new()),
            peer,
            Box::new(Codec::Json),
        );
        let calling = session.clone();
        let call = tokio::spawn(async move { calling.call("echo").option("receive_progress", false).send().await });
        let wire = Codec::Json
            .deserialize(remote.read().await.unwrap())
            .unwrap()
            .marshal()
            .unwrap();
        let Value::Int(id) = wire[1] else {
            panic!("missing request ID")
        };
        remote
            .write(format!("[50,{id},{{\"progress\":true}},[1]]").into_bytes())
            .await
            .unwrap();
        assert!(call.await.unwrap().is_err());
        session.wait_disconnect().await;
        assert!(!session.connected());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn send_when_available_retries_only_missing_procedures() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let caller = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let callee = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();

        let timeout = caller
            .call("app.missing")
            .send_when_available(Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(timeout.message, "procedure call timed out");

        let (reply, registered) = tokio::join!(
            caller
                .call("app.list")
                .arg("ready")
                .send_when_available(Duration::from_secs(2)),
            async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                callee
                    .register("app.list", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                    .send()
                    .await
                    .unwrap()
            }
        );
        assert!(registered.error.is_none());
        assert_eq!(reply.unwrap().args, Some(vec![Value::Str("ready".into())]));

        callee
            .register("app.error", |_| async { RpcResult::error("app.rejected") })
            .send()
            .await
            .unwrap();
        let reply = caller
            .call("app.error")
            .send_when_available(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(reply.error.unwrap().uri, "app.rejected");
        use std::sync::atomic::{AtomicBool, Ordering};
        let invoked = Arc::new(AtomicBool::new(false));
        callee
            .register("app.slow", {
                let invoked = invoked.clone();
                move |_| {
                    invoked.store(true, Ordering::Relaxed);
                    std::future::pending()
                }
            })
            .send()
            .await
            .unwrap();
        let timeout = caller
            .call("app.slow")
            .send_when_available(Duration::from_millis(20))
            .await
            .unwrap_err();
        assert_eq!(timeout.message, "procedure call timed out");
        assert!(invoked.load(Ordering::Relaxed));
        router.close();
    })
    .await;
}

/// A raw MessagePack peer joined to `realm` with `role`.
async fn raw_peer(router: &Router, role: &str) -> Box<dyn xconn_core::peer::TransportPeer> {
    let (peer, remote) = xconn_core::peer::MemoryPeer::pair(8);
    let serving = router.clone();
    tokio::spawn(async move { serving.accept(peer, Box::new(Codec::MsgPack)).await });
    let hello = Value::List(vec![
        Value::Int(1),
        Value::Str("realm".into()),
        Value::Dict(HashMap::from([(
            "roles".into(),
            Value::Dict(HashMap::from([(role.into(), Value::Dict(HashMap::new()))])),
        )])),
    ]);
    remote.write(Codec::MsgPack.encode(&hello).unwrap()).await.unwrap();
    let welcome = Codec::MsgPack.deserialize(remote.read().await.unwrap()).unwrap();
    assert_eq!(welcome.message_type(), Value::Int(2));
    remote
}

/// `wire` in MessagePack with its last element, the args, replaced by `[0xc1]`: 0xc1 is never
/// valid MessagePack. A padded first dict keeps the payload encoded until it is routed.
fn malformed(mut wire: Vec<Value>, dict: usize) -> Vec<u8> {
    let pad = Value::Str("x".repeat(wampproto::serializers::frame::ENCODED_MIN));
    wire[dict] = Value::Dict(HashMap::from([("pad".into(), pad)]));
    wire.push(Value::List(vec![Value::Str("@".into())]));
    let mut frame = Codec::MsgPack.encode(&Value::List(wire)).unwrap();
    let at = frame.len() - 2;
    assert_eq!(&frame[at..], b"\xa1@");
    frame.truncate(at);
    frame.push(0xc1);
    frame
}

#[tokio::test]
async fn a_protocol_violation_is_answered_with_abort() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let hello = r#"[1,"realm",{"roles":{"caller":{}}}]"#;
        let call = r#"[48,1,{},"missing"]"#;
        // Each last message breaks the protocol. The replies to the others come first.
        for (messages, replies) in [
            (vec!["nonsense"], vec![]),
            (vec![call], vec![]),
            (vec![hello, "nonsense"], vec![2]),
            (vec![hello, call, hello], vec![2, 8]),
            (vec![hello, call, r#"[70,9]"#], vec![2, 8]),
        ] {
            let stream = tokio::net::TcpStream::connect(server.local_addr).await.unwrap();
            let peer = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
            for message in &messages {
                peer.write(message.as_bytes().to_vec()).await.unwrap();
            }
            for code in replies {
                let reply = Codec::Json.deserialize(peer.read().await.unwrap()).unwrap();
                assert_eq!(reply.message_type(), Value::Int(code), "{messages:?}");
            }
            let abort = String::from_utf8(peer.read().await.unwrap()).unwrap();
            assert!(abort.starts_with("[3,"), "{messages:?}: {abort}");
            assert!(abort.contains("wamp.error.protocol_violation"), "{messages:?}: {abort}");
            assert!(peer.read().await.is_err(), "{messages:?}: still connected");
        }
        router.close();
    })
    .await;
}

#[tokio::test]
async fn a_malformed_payload_disconnects_its_sender_not_the_recipient() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = router.connect("realm", Box::new(Codec::MsgPack), auth()).await.unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        callee
            .register("echo", move |invocation| {
                counted.fetch_add(1, Ordering::SeqCst);
                async move { RpcResult::new(invocation.args, invocation.kwargs) }
            })
            .send()
            .await
            .unwrap();

        let remote = raw_peer(&router, "caller").await;
        let call = vec![Value::Int(48), Value::Int(1), Value::Null, Value::Str("echo".into())];
        remote.write(malformed(call, 2)).await.unwrap();
        while let Ok(data) = remote.read().await {
            assert_eq!(
                Codec::MsgPack.deserialize(data).unwrap().message_type(),
                Value::Int(3),
                "only an ABORT may precede the disconnect"
            );
        }

        let caller = router.connect("realm", Box::new(Codec::Cbor), auth()).await.unwrap();
        let result = caller.call("echo").arg("ok").send().await.unwrap();
        assert!(result.error.is_none());
        assert_eq!(result.args, Some(vec![Value::Str("ok".into())]));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        router.close();
    })
    .await;
}

#[tokio::test]
async fn a_malformed_yield_fails_the_call() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let remote = raw_peer(&router, "callee").await;
        let register = Value::List(vec![
            Value::Int(64),
            Value::Int(1),
            Value::Dict(HashMap::new()),
            Value::Str("echo".into()),
        ]);
        remote.write(Codec::MsgPack.encode(&register).unwrap()).await.unwrap();
        let registered = Codec::MsgPack.deserialize(remote.read().await.unwrap()).unwrap();
        assert_eq!(registered.message_type(), Value::Int(65));

        let caller = router.connect("realm", Box::new(Codec::MsgPack), auth()).await.unwrap();
        let call = tokio::spawn(async move { caller.call("echo").send().await });
        let invocation = Codec::MsgPack.deserialize(remote.read().await.unwrap()).unwrap();
        let wire = invocation.marshal().unwrap();
        let reply = vec![Value::Int(70), wire[1].clone(), Value::Null];
        remote.write(malformed(reply, 2)).await.unwrap();

        let failed = match call.await.unwrap() {
            Ok(result) => result.error.is_some(),
            Err(_) => true,
        };
        assert!(failed, "the call must fail, not hang");
        router.close();
    })
    .await;
}

#[tokio::test]
async fn binary_events_reach_a_json_subscriber() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let subscriber = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let publisher = router.connect("realm", Box::new(Codec::MsgPack), auth()).await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        subscriber
            .subscribe("t", move |event| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(event.args);
                }
            })
            .send()
            .await
            .unwrap();

        for arg in [
            Value::Bytes(wampproto::messages::types::ByteArray(vec![1, 2, 3])),
            Value::Int(42),
        ] {
            let ack = publisher
                .publish("t")
                .arg(arg)
                .option("acknowledge", true)
                .send()
                .await
                .unwrap()
                .unwrap();
            assert!(ack.error.is_none());
        }

        assert_eq!(
            rx.recv().await.unwrap(),
            vec![Value::Bytes(wampproto::messages::types::ByteArray(vec![1, 2, 3]))]
        );
        assert_eq!(rx.recv().await.unwrap(), vec![Value::Int(42)]);
        subscriber.leave().await.unwrap();
        router.close();
    })
    .await;
}

#[tokio::test]
async fn memory_writes_wait_for_capacity_and_wake_on_close() {
    use futures_util::FutureExt;
    use xconn_core::peer::MemoryPeer;

    let (sender, receiver) = MemoryPeer::pair(1);
    sender.write(vec![1]).await.unwrap();
    let mut next = sender.write(vec![2]);
    assert!(next.as_mut().now_or_never().is_none());
    assert_eq!(receiver.read().await.unwrap(), [1]);
    bounded(next).await.unwrap();
    assert_eq!(receiver.read().await.unwrap(), [2]);

    for local in [true, false] {
        let (sender, receiver) = MemoryPeer::pair(1);
        sender.write(vec![1]).await.unwrap();
        let mut blocked = sender.write(vec![2]);
        assert!(blocked.as_mut().now_or_never().is_none());
        if local {
            sender.close().await.unwrap();
        } else {
            receiver.close().await.unwrap();
        }
        assert!(bounded(blocked).await.is_err());
        assert!(sender.write(vec![3]).await.is_err());
    }
}

#[tokio::test]
async fn join_preserves_peer_error_details() {
    #[derive(Debug)]
    struct ClosedPeer;

    #[async_trait::async_trait]
    impl peer::TransportPeer for ClosedPeer {
        async fn write(&self, _: Vec<u8>) -> std::result::Result<(), Error> {
            Ok(())
        }

        async fn read(&self) -> std::result::Result<Vec<u8>, Error> {
            Err(Error::application(WampError {
                uri: "example.closed".into(),
                args: Some(vec![Value::Int(42)]),
                ..Default::default()
            }))
        }
    }

    let error = joiner::join(Box::new(ClosedPeer), "realm", Box::new(Codec::Json), auth())
        .await
        .unwrap_err();
    assert_eq!(error.message, "failed to read: example.closed");
    let application = error.application.unwrap();
    assert_eq!(application.uri, "example.closed");
    assert_eq!(application.args, Some(vec![Value::Int(42)]));
}

#[tokio::test]
async fn shared_event_handlers_receive_the_same_payload() {
    bounded(async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let session = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        let (basic, mut events) = tokio::sync::mpsc::unbounded_channel();
        let (context, mut contexts) = tokio::sync::mpsc::unbounded_channel();
        session
            .subscribe("topic", move |event| {
                basic.send(event).unwrap();
                async {}
            })
            .send()
            .await
            .unwrap();
        session
            .subscribe_context("topic".into(), HashMap::new(), move |event| {
                context.send(event).unwrap();
                async {}
            })
            .await
            .unwrap();

        session
            .publish("topic")
            .option("exclude_me", false)
            .args(vec![Value::Int(1)])
            .arg(42)
            .kwargs(HashMap::from([("first".into(), Value::Bool(true))]))
            .kwarg("key", "value")
            .send()
            .await
            .unwrap();
        let event = events.recv().await.unwrap();
        let mut context = contexts.recv().await.unwrap();
        assert_eq!(event.args, vec![Value::Int(1), Value::Int(42)]);
        assert_eq!(event.kwargs["first"], Value::Bool(true));
        assert_eq!(event.kwargs["key"], Value::Str("value".into()));
        assert_eq!(context.event.args, event.args);
        assert_eq!(context.event.kwargs, event.kwargs);
        assert_eq!(context.args(), Some(event.args.as_slice()));
        assert_eq!(context.kwargs(), Some(&event.kwargs));
        assert_eq!(context.take_args(), Some(event.args));
        assert_eq!(context.take_kwargs(), Some(event.kwargs));
        assert!(context.args().is_none());
        assert!(context.kwargs().is_none());

        session
            .publish("topic")
            .option("exclude_me", false)
            .send()
            .await
            .unwrap();
        let context = contexts.recv().await.unwrap();
        assert!(context.args().is_none());
        assert!(context.kwargs().is_none());
        router.close();
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn dropping_a_unix_listener_preserves_its_replacement() {
    use xconn_core::server::UnixServer;

    let dir = std::env::temp_dir().join(format!("xconn-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("listener.sock");
    let listen = || UnixServer::listen(Router::new(), path.to_str().unwrap(), false);
    let stale = std::os::unix::net::UnixListener::bind(&path).unwrap();
    drop(stale);
    let original = listen().await.unwrap();
    assert!(listen().await.is_err());
    std::fs::remove_file(&path).unwrap();
    let replacement = listen().await.unwrap();
    drop(original);
    let reachable = tokio::net::UnixStream::connect(&path).await;
    drop(replacement);
    std::fs::remove_dir(dir).unwrap();
    reachable.unwrap();
}

#[tokio::test]
async fn rawsocket_accepts_ipv6_literals() {
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        return;
    }
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router, "[::1]:0".parse().unwrap()).await.unwrap();
    let uri = format!("rs://{}", server.local_addr);
    bounded(Client::new(Box::new(Codec::Json), auth()).connect(&uri, "realm"))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual connection storm benchmark"]
async fn connection_storm() {
    for method in ["warmup", "anonymous", "ticket"] {
        let router = Router::new();
        router
            .add_realm(
                "realm",
                RealmConfig {
                    authentication: Arc::new(|| Box::new(Policy)),
                    ..Default::default()
                },
            )
            .unwrap();
        let server = Server::rawsocket(router, "127.0.0.1:0".parse().unwrap()).await.unwrap();
        let uri = format!("rs://{}", server.local_addr);
        let start = std::time::Instant::now();
        let results = futures_util::future::join_all((0..2000).map(|_| {
            let authenticator: Box<dyn ClientAuthenticator + Send + Sync> = if method == "ticket" {
                Box::new(TicketAuthenticator::new("user", "secret", HashMap::new()))
            } else {
                auth()
            };
            let uri = &uri;
            async move {
                Client::new(Box::new(Codec::Json), authenticator)
                    .connect(uri, "realm")
                    .await
            }
        }))
        .await;
        let elapsed = start.elapsed();
        let accepted = results.iter().filter(|r| r.is_ok()).count();
        println!(
            "{method}: {accepted}/2000 in {elapsed:?}, {:.0} sessions/s",
            accepted as f64 / elapsed.as_secs_f64()
        );
        assert_eq!(accepted, 2000);
        futures_util::future::join_all(results.iter().flatten().map(|session| session.leave())).await;
    }
}
