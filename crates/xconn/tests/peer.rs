#![cfg(all(feature = "services", feature = "webrtc"))]

use std::time::Duration;
use xconn::{Client, Codec, Peer, PeerClient, PeerConfig, Router, Session, router::RealmConfig};

fn local_config() -> PeerConfig {
    PeerConfig {
        ice_servers: vec![],
        ..Default::default()
    }
}

#[tokio::test]
async fn local_session_requires_a_role_or_an_authorizer() {
    let mut config = RealmConfig::default();
    config.roles.remove("trusted");
    assert!(Peer::new("device", config.clone()).await.is_err());
    config.authorizer = Some(std::sync::Arc::new(|_, _| true));
    let peer = Peer::new("device", config).await.unwrap();
    let registered = peer
        .register("app.echo", |_| async { xconn::Result::arg(true) })
        .send()
        .await
        .unwrap();
    assert!(registered.error.is_none());
    peer.close().await;
}

async fn join(hub: &Router, id: &str) -> Session {
    hub.connect_internal("cloud", id, "trusted", Box::new(Codec::Cbor))
        .await
        .unwrap()
}

#[tokio::test]
#[cfg(feature = "rpc-streams")]
async fn named_peers_survive_withdrawal_and_signaling_loss() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use xconn::Result as RpcResult;
    tokio::time::timeout(Duration::from_secs(30), async {
        let hub = Router::new();
        hub.add_realm("cloud", RealmConfig::default()).unwrap();
        let provider = join(&hub, "provider").await;
        let caller = join(&hub, "caller").await;
        let alice = Peer::new("local", RealmConfig::default()).await.unwrap();
        let bob = Peer::new("local", RealmConfig::default()).await.unwrap();
        for (peer, name) in [(&alice, "alice"), (&bob, "bob")] {
            let registered = peer
                .register("app.name", move |_| async move { RpcResult::arg(name) })
                .send()
                .await
                .unwrap();
            assert!(registered.error.is_none());
        }
        let first = alice
            .expose_with_config(&provider, "alice", local_config())
            .await
            .unwrap();
        let second = bob.expose_with_config(&provider, "bob", local_config()).await.unwrap();
        assert!(bob.expose_with_config(&caller, "alice", local_config()).await.is_err());
        assert!(
            bob.expose_with_config(&provider, "bad.name", local_config())
                .await
                .is_err()
        );
        let a: Session = Client::default()
            .connect_peer_with_config(&caller, "alice", local_config())
            .await
            .unwrap();
        assert_eq!(a.transport(), Some("webrtc"));
        assert_eq!(a.details().realm(), "local");
        let (started, mut ready) = tokio::sync::mpsc::channel(1);
        alice
            .register_context("app.upload", Default::default(), move |inv| {
                let started = started.clone();
                async move {
                    let mut stream = inv.arg_stream(0).await.unwrap();
                    started.send(()).await.unwrap();
                    let mut data = Vec::new();
                    stream.read_to_end(&mut data).await.unwrap();
                    RpcResult::arg(data == b"direct")
                }
            })
            .await
            .unwrap();
        let (reference, mut stream) = a.offer_stream().await.unwrap();
        let uploader = a.clone();
        let upload = tokio::spawn(async move { uploader.call("app.upload").arg(reference).send().await.unwrap() });
        ready.recv().await.unwrap();
        first.close().await;
        assert!(
            Client::default()
                .connect_peer_with_config(&caller, "alice", local_config())
                .await
                .is_err()
        );
        let b = Client::default()
            .connect_peer_with_config(&caller, "bob", local_config())
            .await
            .unwrap();
        hub.close();
        provider.wait_disconnect().await;
        caller.wait_disconnect().await;
        second.closed().await;
        for (session, name) in [(&a, "alice"), (&b, "bob")] {
            assert_eq!(
                session.call("app.name").send().await.unwrap().args,
                Some(vec![name.into()])
            );
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        a.subscribe("app.event", move |event| {
            let tx = tx.clone();
            async move {
                tx.send(event.args).await.unwrap();
            }
        })
        .send()
        .await
        .unwrap();
        alice.publish("app.event").arg("direct").send().await.unwrap();
        assert_eq!(rx.recv().await.unwrap(), vec!["direct".into()]);

        stream.write_all(b"direct").await.unwrap();
        stream.shutdown().await.unwrap();
        assert_eq!(upload.await.unwrap().args, Some(vec![true.into()]));
        alice.close().await;
        a.wait_disconnect().await;
        b.close().await.unwrap();
        bob.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[cfg(all(feature = "rpc-streams", feature = "yamux"))]
async fn only_relayed_traffic_is_charged() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use xconn::{Result as RpcResult, server::Server, wampproto::authenticators::anonymous::AnonymousAuthenticator};
    const SIZE: usize = 300_000;

    async fn serve(session: &Session) {
        let upload = session.register_context("app.upload", Default::default(), |inv| async move {
            let mut data = Vec::new();
            let mut stream = inv.arg_stream(0).await.unwrap();
            stream.read_to_end(&mut data).await.unwrap();
            RpcResult::arg(data.len() as i64)
        });
        assert!(upload.await.unwrap().error.is_none());
    }

    tokio::time::timeout(Duration::from_secs(20), async {
        let hub = Router::new().with_traffic_accounting();
        let edge = Router::new();
        for router in [&hub, &edge] {
            router.add_realm("edge", RealmConfig::default()).unwrap();
        }
        let server = Server::yamux(hub.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("yamux://{}", server.local_addr);
        let connect = async || Client::default().connect(&url, "edge").await.unwrap();
        let (upstream, caller) = (connect().await, connect().await);
        let backend = edge
            .connect_internal("edge", "backend", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        serve(&upstream).await;
        serve(&backend).await;
        let config = local_config();
        let managed = xconn::connect_managed(
            caller,
            "edge",
            config.clone(),
            || Ok(Box::new(Codec::Cbor)),
            || Ok(Box::new(AnonymousAuthenticator::default())),
        )
        .unwrap();
        // Returns how much the hub charged for an upload, and how much signaling it has seen.
        let upload = async || {
            let before = hub.traffic().unwrap().total;
            let session = managed.session_for("app.upload").unwrap();
            let (reference, mut stream) = session.offer_stream().await.unwrap();
            let call = session.call("app.upload").arg(reference).send();
            let write = async {
                stream.write_all(&vec![7; SIZE]).await.unwrap();
                stream.shutdown().await.unwrap();
            };
            let (result, ()) = tokio::join!(call, write);
            assert_eq!(result.unwrap().args, Some(vec![(SIZE as i64).into()]));
            let after = hub.traffic().unwrap().total;
            let charged = after.charged.received - before.charged.received;
            (charged as usize, after.signaling.received)
        };

        // The stream and a small CALL.
        let relayed = SIZE..SIZE + 100;
        let (charged, signaling) = upload().await;
        assert!(relayed.contains(&charged), "{charged}");
        let endpoint = xconn::Endpoint::for_router(upstream.clone(), "edge", edge, config)
            .await
            .unwrap();
        while managed.direct().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (charged, signaling_after) = upload().await;
        assert_eq!(charged, 0);
        assert!(signaling_after > signaling);
        endpoint.close().await;
        while managed.direct().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (charged, _) = upload().await;
        assert!(relayed.contains(&charged), "{charged}");
        managed.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[cfg(feature = "yamux")]
async fn an_exhausted_user_can_still_connect_directly() {
    use xconn::{Result as RpcResult, router::TransferQuota, server::Server};
    tokio::time::timeout(Duration::from_secs(20), async {
        let quota = TransferQuota {
            daily: Some(1),
            monthly: None,
        };
        let hub = Router::new().with_transfer_quotas(quota, quota).unwrap();
        hub.add_realm("cloud", RealmConfig::default()).unwrap();
        let server = Server::yamux(hub, "127.0.0.1:0".parse().unwrap()).await.unwrap();
        let url = format!("yamux://{}", server.local_addr);
        let connect = async || Client::default().connect(&url, "cloud").await.unwrap();
        let (provider, caller) = (connect().await, connect().await);
        let alice = Peer::new("local", RealmConfig::default()).await.unwrap();
        let echo = |_| async { RpcResult::arg(true) };
        assert!(
            provider
                .register("app.echo", echo)
                .send()
                .await
                .unwrap()
                .error
                .is_none()
        );
        assert!(alice.register("app.echo", echo).send().await.unwrap().error.is_none());
        let _endpoint = alice
            .expose_with_config(&provider, "alice", local_config())
            .await
            .unwrap();
        let relayed = caller.call("app.echo").send().await.unwrap();
        assert_eq!(relayed.error.unwrap().uri, "io.xconn.error.quota_exceeded");
        let direct = Client::default()
            .connect_peer_with_config(&caller, "alice", local_config())
            .await
            .unwrap();
        let reply = direct.call("app.echo").send().await.unwrap();
        assert_eq!(reply.args, Some(vec![true.into()]));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn peer_authenticates_independently_and_releases_names() {
    use xconn::wampproto::{
        authenticators::{
            server::{AuthRequest, AuthResponse, ServerAuthenticator},
            ticket::TicketAuthenticator,
        },
        messages::types::Error,
    };

    struct Tickets;
    impl ServerAuthenticator for Tickets {
        fn methods(&self) -> Vec<String> {
            vec!["ticket".into()]
        }

        fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, Error> {
            if request.ticket.as_deref() != Some("secret") {
                return Err(Error::new("bad ticket"));
            }
            Ok(AuthResponse::new("viewer", "trusted"))
        }
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        let hub = Router::new();
        hub.add_realm("cloud", RealmConfig::default()).unwrap();
        let provider = join(&hub, "provider").await;
        let caller = join(&hub, "caller").await;
        let peer = Peer::new(
            "local",
            RealmConfig {
                authentication: std::sync::Arc::new(|| Box::new(Tickets)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let endpoint = peer
            .expose_with_config(&provider, "nvr-123", local_config())
            .await
            .unwrap();
        assert!(
            Client::default()
                .connect_peer_with_config(&caller, "nvr-123", local_config())
                .await
                .is_err()
        );
        let session = Client::new(
            Box::new(Codec::Json),
            Box::new(TicketAuthenticator::new("viewer", "secret", Default::default())),
        )
        .connect_peer_with_config(&caller, "nvr-123", local_config())
        .await
        .unwrap();
        assert_eq!(session.details().authid(), "viewer");
        endpoint.close().await;
        let next = peer
            .expose_with_config(&provider, "nvr-123", local_config())
            .await
            .unwrap();
        assert!(session.connected());
        peer.close().await;
        next.closed().await;
        session.wait_disconnect().await;
        assert!(provider.connected());
        assert!(
            Client::default()
                .connect_peer_with_config(&caller, "nvr-123", local_config())
                .await
                .is_err()
        );
        hub.close();
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn unresponsive_signaling_does_not_hold_peer_shutdown() {
    let hub = Router::new();
    hub.add_realm("cloud", RealmConfig::default()).unwrap();
    let (upstream, details) = hub
        .connect_internal_peer("cloud", "device", "trusted", Box::new(Codec::Json), 16)
        .await
        .unwrap();
    let (transport, relay) = xconn::peer::MemoryPeer::pair(16);
    let signaling = Session::new(details, transport, Box::new(Codec::Json));
    let peer = Peer::new("device", RealmConfig::default()).await.unwrap();
    let expose = peer.expose_with_config(&signaling, "alice", local_config());
    tokio::pin!(expose);
    let endpoint = loop {
        tokio::select! {
            result = &mut expose => break result.unwrap(),
            request = relay.read() => upstream.write(request.unwrap()).await.unwrap(),
            reply = upstream.read() => relay.write(reply.unwrap()).await.unwrap(),
        }
    };
    // Stop forwarding replies while keeping the transport open.
    drop(endpoint);
    relay.read().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), peer.close())
        .await
        .unwrap();
    assert!(signaling.connected());
    hub.close();
}

#[tokio::test]
async fn leaving_a_peer_shuts_it_down() {
    let hub = Router::new();
    hub.add_realm("cloud", RealmConfig::default()).unwrap();
    let provider = join(&hub, "device").await;
    let caller = join(&hub, "caller").await;
    let peer = Peer::new("device", RealmConfig::default()).await.unwrap();
    let endpoint = peer
        .expose_with_config(&provider, "alice", local_config())
        .await
        .unwrap();
    let direct = Client::default()
        .connect_peer_with_config(&caller, "alice", local_config())
        .await
        .unwrap();
    peer.leave().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        endpoint.closed().await;
        direct.wait_disconnect().await;
    })
    .await
    .unwrap();
    assert!(provider.connected());
    hub.close();
}

#[tokio::test]
async fn dropping_a_peer_withdraws_its_names() {
    let hub = Router::new();
    hub.add_realm("cloud", RealmConfig::default()).unwrap();
    let provider = join(&hub, "device").await;
    let peer = Peer::new("device", RealmConfig::default()).await.unwrap();
    let endpoint = peer
        .expose_with_config(&provider, "alice", local_config())
        .await
        .unwrap();
    drop(peer);
    tokio::time::timeout(Duration::from_secs(3), endpoint.closed())
        .await
        .unwrap();
    assert!(provider.connected());
    let replacement = Peer::new("device", RealmConfig::default()).await.unwrap();
    let next = replacement
        .expose_with_config(&provider, "alice", local_config())
        .await
        .unwrap();
    next.close().await;
    replacement.close().await;
    hub.close();
}

#[tokio::test(start_paused = true)]
async fn peer_close_does_not_wait_for_an_unfinished_expose_future() {
    let (transport, hub) = xconn::peer::MemoryPeer::pair(16);
    let signaling = Session::new(
        xconn::SessionDetails::new(1, "cloud".into(), "device".into(), "trusted".into()),
        transport,
        Box::new(Codec::Json),
    );
    let peer = Peer::new("device", RealmConfig::default()).await.unwrap();
    let expose = peer.expose_with_config(&signaling, "alice", local_config());
    tokio::pin!(expose);
    tokio::select! {
        _ = &mut expose => panic!("the hub has not answered"),
        request = hub.read() => { request.unwrap(); }
    }
    tokio::time::timeout(Duration::from_secs(3), peer.close())
        .await
        .unwrap();
    assert!(expose.await.is_err());
}

#[tokio::test(start_paused = true)]
async fn cancelling_restart_registration_releases_the_offer_name() {
    let hub = Router::new();
    hub.add_realm("cloud", RealmConfig::default()).unwrap();
    let (upstream, details) = hub
        .connect_internal_peer("cloud", "device", "trusted", Box::new(Codec::Json), 16)
        .await
        .unwrap();
    let (transport, relay) = xconn::peer::MemoryPeer::pair(16);
    let signaling = Session::new(details, transport, Box::new(Codec::Json));
    let peer = Peer::new("device", RealmConfig::default()).await.unwrap();
    {
        let expose = peer.expose_with_config(&signaling, "alice", local_config());
        tokio::pin!(expose);
        loop {
            tokio::select! {
                _ = &mut expose => panic!("restart registration should still be pending"),
                request = relay.read() => {
                    let request = request.unwrap();
                    let restart = String::from_utf8_lossy(&request).contains("alice.offer.restart");
                    upstream.write(request).await.unwrap();
                    if restart { break; }
                }
                reply = upstream.read() => relay.write(reply.unwrap()).await.unwrap(),
            }
        }
    }
    // Deliver the late reply and let both registrations be cleaned up.
    let cleanup = async {
        let mut removed = 0;
        loop {
            tokio::select! {
                request = relay.read() => upstream.write(request.unwrap()).await.unwrap(),
                reply = upstream.read() => {
                    let reply = reply.unwrap();
                    if reply.starts_with(b"[67,") { removed += 1; } // WAMP UNREGISTERED
                    relay.write(reply).await.unwrap();
                    if removed == 2 { break; }
                }
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(1), cleanup).await.unwrap();
    let replacement = join(&hub, "replacement").await;
    let endpoint = peer
        .expose_with_config(&replacement, "alice", local_config())
        .await
        .unwrap();
    endpoint.close().await;
    peer.close().await;
    hub.close();
}
