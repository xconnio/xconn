#![cfg(feature = "wamp")]
//! A real network change: the only usable address moves to another interface while
//! a direct session is open. Run it in a throwaway network namespace:
//!
//! ```text
//! unshare -rn sh -c 'ip link set lo up &&
//!   ip link add eth0 type dummy && ip link set eth0 up && ip addr add 10.0.1.1/24 dev eth0 &&
//!   ip route add default dev eth0 && ip link add wifi0 type dummy && ip link set wifi0 up &&
//!   cargo test -p xconn-webrtc --test network_switch -- --ignored'
//! ```
use std::{process::Command, time::Duration};
use xconn::{
    router::{RealmConfig, Router},
    *,
};
use xconn_webrtc::wamp::{Provider, SignalingConfig, connect};

fn auth() -> Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync> {
    Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
}

fn config(remote: &str, local: &str) -> SignalingConfig {
    SignalingConfig {
        offer_procedure: "offer".into(),
        remote_candidates_topic: remote.into(),
        local_candidates_topic: local.into(),
        ice_servers: vec![],
    }
}

fn ip(args: &str) {
    let status = Command::new("ip").args(args.split(' ')).status().unwrap();
    assert!(status.success(), "ip {args}");
}

#[tokio::test]
#[ignore = "changes interface addresses; run inside a network namespace (see the file header)"]
async fn direct_session_survives_moving_to_another_network() {
    tokio::time::timeout(Duration::from_secs(60), async {
        // The hub is in-process, so signaling outlives the switch as a hub on another host would.
        let signaling = Router::new();
        signaling.add_realm("signal", RealmConfig::default()).unwrap();
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let provider_session = signaling
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let client_session = signaling
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let provider = Provider::start(provider_session, router.clone(), config("to-provider", "to-client"))
            .await
            .unwrap();
        let backend = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        backend
            .register("echo", |inv| async move { Result::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let client = connect(
            &client_session,
            config("to-client", "to-provider"),
            "realm",
            Box::new(Codec::Json),
            auth(),
        )
        .await
        .unwrap();
        assert_eq!(
            client.call("echo").arg(1).send().await.unwrap().args.unwrap(),
            vec![Value::Int(1)]
        );
        assert_eq!(
            client.connection.selected_remote_address().await.as_deref(),
            Some("10.0.1.1")
        );

        let (events, mut received) = tokio::sync::mpsc::channel(1);
        client
            .subscribe("updates", move |event| {
                let events = events.clone();
                async move {
                    events.send(event.args).await.unwrap();
                }
            })
            .send()
            .await
            .unwrap();

        #[cfg(feature = "rpc-streams")]
        let (mut writer, upload) = {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (started, mut ready) = tokio::sync::mpsc::channel(1);
            backend
                .register_context("upload", Default::default(), move |inv| {
                    let started = started.clone();
                    async move {
                        let mut reader = inv.arg_stream(0).await.unwrap();
                        assert_eq!(reader.read_u8().await.unwrap(), 1);
                        started.send(()).await.unwrap();
                        Result::arg(i64::from(reader.read_u8().await.unwrap()))
                    }
                })
                .await
                .unwrap();
            let (reference, mut writer) = client.offer_stream().await.unwrap();
            let uploader = client.session.clone();
            let upload = tokio::spawn(async move { uploader.call("upload").arg(reference).send().await.unwrap() });
            writer.write_u8(1).await.unwrap();
            ready.recv().await.unwrap();
            (writer, upload)
        };

        // "Ethernet" goes away and "Wi-Fi" comes up with a different address.
        ip("addr add 10.0.2.1/24 dev wifi0");
        ip("route add default dev wifi0 metric 50");
        ip("addr del 10.0.1.1/24 dev eth0");
        ip("link set eth0 down");
        let switched = std::time::Instant::now();

        let recovered = async {
            loop {
                let path = client.connection.selected_remote_address().await;
                if client.connection.is_connected() && path.as_deref() == Some("10.0.2.1") {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::select! {
            _ = recovered => {}
            _ = client.connection.closed() => panic!("the connection ended instead of recovering"),
        }
        println!("recovered on the new network after {:?}", switched.elapsed());

        // The same WAMP session, over the same data channel, works on the new path.
        assert_eq!(
            client.call("echo").arg(2).send().await.unwrap().args.unwrap(),
            vec![Value::Int(2)]
        );
        backend.publish("updates").arg(3).send().await.unwrap();
        assert_eq!(received.recv().await.unwrap(), vec![Value::Int(3)]);
        #[cfg(feature = "rpc-streams")]
        {
            use tokio::io::AsyncWriteExt;
            writer.write_u8(4).await.unwrap();
            assert_eq!(upload.await.unwrap().args.unwrap(), vec![Value::Int(4)]);
        }
        client.close().await.unwrap();
        client.connection.close().await.unwrap();
        provider.close().await;
    })
    .await
    .unwrap();
}
