use bytes::Bytes;
use std::time::Duration;
#[cfg(feature = "wamp")]
use xconn::Result as RpcResult;
use xconn_webrtc::{Connection, MTU, webrtc::data_channel::RTCDataChannelInit};

async fn pair() -> (
    Connection,
    Connection,
    std::sync::Arc<xconn_webrtc::DataChannel>,
    std::sync::Arc<xconn_webrtc::DataChannel>,
) {
    let a = Connection::new(vec![]).await.unwrap();
    let b = Connection::new(vec![]).await.unwrap();
    let local = a.open_channel("data").await.unwrap();
    let offer = a.offer().await.unwrap();
    let answer = b.answer(offer).await.unwrap();
    a.set_remote(answer).await.unwrap();
    let remote = b.accept_channel().await.unwrap();
    local.wait_open(Duration::from_secs(10)).await.unwrap();
    remote.wait_open(Duration::from_secs(10)).await.unwrap();
    (a, b, local, remote)
}

#[tokio::test]
async fn partially_reliable_channel_survives_a_slow_reader() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let sender = Connection::new(vec![]).await.unwrap();
        let receiver = Connection::new(vec![]).await.unwrap();
        let local = sender
            .open_raw_channel(
                "vpn-data",
                RTCDataChannelInit {
                    ordered: false,
                    max_retransmits: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let answer = receiver.answer(sender.offer().await.unwrap()).await.unwrap();
        sender.set_remote(answer).await.unwrap();
        let remote = receiver.accept_channel().await.unwrap();
        local.wait_open(Duration::from_secs(5)).await.unwrap();

        let writer = tokio::spawn(async move {
            let packet = Bytes::from_static(&[42; 1200]);
            // Send enough data to fill the queue while the receiver is idle.
            for _ in 0..2_000 {
                local.send_packet(packet.clone()).await.unwrap();
            }
            local
        });
        assert!(
            tokio::time::timeout(Duration::from_secs(2), remote.closed())
                .await
                .is_err()
        );
        let probe = Bytes::from_static(b"after the queue drains");
        // The sender stays open until the probe arrives: closing a channel abandons what an
        // unreliable channel has not delivered yet.
        let (sent, ()) = tokio::join!(
            async {
                let local = writer.await.unwrap();
                local.send_packet(probe.clone()).await.map(|()| local)
            },
            async { while remote.read_packet().await.unwrap() != probe {} }
        );
        sent.unwrap();
        sender.close().await.unwrap();
        receiver.close().await.unwrap();
    })
    .await
    .unwrap();
}

// More packets than the receive queue holds must neither hide a close nor be lost to it.
#[tokio::test]
async fn a_close_is_seen_behind_unread_packets() {
    for closer in ["channel", "connection", "local connection"] {
        tokio::time::timeout(Duration::from_secs(20), async {
            let sender = Connection::new(vec![]).await.unwrap();
            let receiver = Connection::new(vec![]).await.unwrap();
            let options = RTCDataChannelInit {
                ordered: true,
                max_retransmits: Some(10),
                ..Default::default()
            };
            let local = sender.open_raw_channel("data", options).await.unwrap();
            let answer = receiver.answer(sender.offer().await.unwrap()).await.unwrap();
            sender.set_remote(answer).await.unwrap();
            let remote = receiver.accept_channel().await.unwrap();
            local.wait_open(Duration::from_secs(5)).await.unwrap();

            for index in 0..200 {
                local.send_packet(Bytes::from(vec![index])).await.unwrap();
            }
            local.wait_drained(0).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(300), remote.closed())
                    .await
                    .is_err()
            );
            match closer {
                "channel" => local.close().await.unwrap(),
                "connection" => sender.close().await.unwrap(),
                _ => receiver.close().await.unwrap(),
            }
            tokio::time::timeout(Duration::from_secs(5), remote.closed())
                .await
                .expect("unread packets hid the close");
            assert!(remote.wait_drained(0).await.is_err());
            for index in 0..200 {
                assert_eq!(remote.read_packet().await.unwrap(), vec![index]);
            }
            assert!(remote.read_packet().await.is_err());
        })
        .await
        .unwrap();
    }
}

// Dropping a channel without closing it closes it for the peer too.
#[tokio::test]
async fn dropping_a_channel_closes_it() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (_a, _b, local, remote) = pair().await;
        drop(local);
        tokio::time::timeout(Duration::from_secs(5), remote.closed())
            .await
            .expect("the peer sees the dropped channel close");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn drain_waits_finish_when_data_is_sent_and_fail_on_close() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (_a, b, local, remote) = pair().await;
        let data = vec![42; 300 * 1024];
        local.write_message(&data).await.unwrap();
        local.wait_drained(0).await.unwrap();
        assert_eq!(local.buffered_amount().await, 0);
        assert_eq!(remote.read_message().await.unwrap(), data);
        b.close().await.unwrap();
        local.closed().await;
        assert!(local.wait_drained(0).await.is_err());
    })
    .await
    .unwrap();
}

// Any amount satisfies this threshold, so only the closed check can fail the wait.
#[tokio::test]
async fn drain_waits_fail_while_a_closing_channel_flushes() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (_a, _b, local, _remote) = pair().await;
        local.write_message(&vec![42; 300 * 1024]).await.unwrap();
        let (closed, drained) = tokio::join!(
            local.close_gracefully(Duration::from_secs(10)),
            local.wait_drained(usize::MAX)
        );
        closed.unwrap();
        assert!(drained.is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_graceful_close_that_times_out_still_closes_the_channel() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (_a, _b, local, remote) = pair().await;
        local.write_message(&vec![42; 300 * 1024]).await.unwrap();
        assert!(local.close_gracefully(Duration::ZERO).await.is_err());
        tokio::time::timeout(Duration::from_secs(5), remote.closed())
            .await
            .expect("the peer sees the channel close");
    })
    .await
    .unwrap();
}

// A channel keeps its connection running after the connection's own handle is dropped.
#[tokio::test]
async fn channels_outlive_their_connection_handles() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (a, b, local, remote) = pair().await;
        drop((a, b));
        tokio::time::sleep(Duration::from_millis(200)).await;
        local.write_message(b"still connected").await.unwrap();
        assert_eq!(remote.read_message().await.unwrap(), b"still connected");
        remote.write_message(b"both ways").await.unwrap();
        assert_eq!(local.read_message().await.unwrap(), b"both ways");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn real_data_channels_and_multiple_streams() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (a, b, local, remote) = pair().await;
        let payload = vec![42; MTU * 5];
        let writer = tokio::spawn(async move {
            local.write_message(&payload).await.unwrap();
            (local, payload)
        });
        let received = remote.read_message().await.unwrap();
        let (local, expected) = writer.await.unwrap();
        assert_eq!(received, expected);
        remote.write_message(&[]).await.unwrap();
        assert!(local.read_message().await.unwrap().is_empty());
        let extra = a.open_channel("file").await.unwrap();
        let other = b.accept_channel().await.unwrap();
        extra.wait_open(Duration::from_secs(5)).await.unwrap();
        extra.send_packet(bytes::Bytes::from_static(b"raw data")).await.unwrap();
        assert_eq!(other.read_packet().await.unwrap().as_ref(), b"raw data");
        local.close().await.unwrap();
        extra
            .send_packet(bytes::Bytes::from_static(b"still alive"))
            .await
            .unwrap();
        assert_eq!(other.read_packet().await.unwrap().as_ref(), b"still alive");
        a.close().await.unwrap();
        b.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[cfg(feature = "wamp")]
#[tokio::test]
async fn multiple_wamp_sessions_share_connection() {
    tokio::time::timeout(Duration::from_secs(30), async {
        use xconn::{
            router::{RealmConfig, Router},
            *,
        };
        use xconn_webrtc::wamp::{WebRTCSession, accept_channel};
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let (a, b, local, remote) = pair().await;
        let first_router = router.clone();
        let first = tokio::spawn(async move { accept_channel(first_router, remote).await });
        let auth = || {
            Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
                as Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>
        };
        let session = WebRTCSession::join(a.clone(), local, "realm", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let second_router = router.clone();
        let remote_connection = b.clone();
        let second = tokio::spawn(async move {
            let channel = remote_connection.accept_channel().await.unwrap();
            accept_channel(second_router, channel).await
        });
        let another = session
            .open_session("realm", Box::new(Codec::Cbor), auth())
            .await
            .unwrap();
        another
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let result = session.call("echo").arg("hello").send().await.unwrap();
        assert_eq!(result.args.unwrap(), vec![Value::Str("hello".into())]);
        session.close().await.unwrap();
        first.await.unwrap().unwrap();
        assert!(another.connected());
        another.close().await.unwrap();
        second.await.unwrap().unwrap();
        a.close().await.unwrap();
        b.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[cfg(feature = "wamp")]
#[tokio::test]
async fn wamp_signaling_provider_and_client() {
    tokio::time::timeout(Duration::from_secs(30), async {
        use xconn::{
            router::{RealmConfig, Router},
            *,
        };
        use xconn_webrtc::wamp::{Provider, SignalingConfig, connect};
        let signaling_router = Router::new();
        signaling_router.add_realm("signal", RealmConfig::default()).unwrap();
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let auth = || {
            Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
                as Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>
        };
        let provider_session = signaling_router
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let client_session = signaling_router
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let provider = Provider::start(
            provider_session.clone(),
            router.clone(),
            SignalingConfig {
                offer_procedure: "offer".into(),
                remote_candidates_topic: "to-provider".into(),
                local_candidates_topic: "to-client".into(),
                ice_servers: vec![],
            },
        )
        .await
        .unwrap();
        let local = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
        local
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let client = connect(
            &client_session,
            SignalingConfig {
                offer_procedure: "offer".into(),
                remote_candidates_topic: "to-client".into(),
                local_candidates_topic: "to-provider".into(),
                ice_servers: vec![],
            },
            "realm",
            Box::new(Codec::Json),
            auth(),
        )
        .await
        .unwrap();
        assert_eq!(
            client.call("echo").arg(42).send().await.unwrap().args.unwrap(),
            vec![Value::Int(42)]
        );
        let explicit_raw = client.open_channel("server-first", Default::default()).await.unwrap();
        let accepted = tokio::time::timeout(Duration::from_secs(2), provider.accept_raw())
            .await
            .unwrap()
            .unwrap();
        assert!(accepted.first_packet.is_none());
        accepted
            .channel
            .send_packet(bytes::Bytes::from_static(b"server first"))
            .await
            .unwrap();
        assert_eq!(explicit_raw.read_packet().await.unwrap().as_ref(), b"server first");
        let reverse = accepted
            .connection
            .open_raw_channel("reverse", Default::default())
            .await
            .unwrap();
        let incoming_reverse = client.accept_channel().await.unwrap();
        reverse.wait_open(Duration::from_secs(2)).await.unwrap();
        incoming_reverse.wait_open(Duration::from_secs(2)).await.unwrap();
        reverse.write_message(b"provider opened").await.unwrap();
        assert_eq!(incoming_reverse.read_message().await.unwrap(), b"provider opened");
        reverse.close().await.unwrap();
        explicit_raw.close().await.unwrap();
        assert!(accepted.channel.read_packet().await.is_err());
        let raw = client.connection.open_channel("file").await.unwrap();
        raw.wait_open(Duration::from_secs(5)).await.unwrap();
        raw.send_packet(bytes::Bytes::from_static(b"first")).await.unwrap();
        let incoming = provider.accept_raw().await.unwrap();
        assert_eq!(incoming.first_packet.as_ref().unwrap().as_ref(), b"first");
        incoming
            .channel
            .send_packet(bytes::Bytes::from_static(b"response"))
            .await
            .unwrap();
        assert_eq!(raw.read_packet().await.unwrap().as_ref(), b"response");
        client.close().await.unwrap();
        raw.send_packet(bytes::Bytes::from_static(b"still open")).await.unwrap();
        assert_eq!(incoming.channel.read_packet().await.unwrap().as_ref(), b"still open");
        client.connection.close().await.unwrap();
        let waiting = provider.accept_raw();
        let (accepted, ()) = tokio::join!(waiting, provider.close());
        assert!(accepted.is_none());
        local.leave().await.unwrap();
        provider_session.leave().await.unwrap();
        client_session.leave().await.unwrap();
        router.close();
        signaling_router.close();
    })
    .await
    .unwrap();
}

fn ice_ufrag(description: &xconn_webrtc::webrtc::peer_connection::RTCSessionDescription) -> String {
    description
        .sdp
        .lines()
        .find_map(|line| line.strip_prefix("a=ice-ufrag:"))
        .unwrap()
        .to_owned()
}

async fn selected_path(connection: &Connection) -> Option<(u16, u16)> {
    let ice = connection.peer.sctp().await?.transport().ice_transport();
    let pair = ice.get_selected_candidate_pair().await.ok()??;
    Some((pair.local().port, pair.remote().port))
}

#[tokio::test]
async fn ice_restart_keeps_channels_open() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let (a, b, local, remote) = pair().await;
        // Trickle candidates both ways from now on, as signaling does.
        for (from, to) in [(a.clone(), b.clone()), (b.clone(), a.clone())] {
            tokio::spawn(async move {
                while let Some(candidate) = from.next_candidate().await {
                    let _ = to.add_candidate(candidate).await;
                }
            });
        }
        let before = ice_ufrag(&a.peer.local_description().await.unwrap());
        let old_path = selected_path(&a).await.unwrap();

        // A dropped offer must leave the working socket pair and channels intact.
        let unanswered = a.restart_offer().await.unwrap();
        assert_ne!(ice_ufrag(&unanswered.description), before);
        assert!(a.peer.pending_local_description().await.is_none());
        // An offer in place of an answer cannot commit the staged restart.
        assert!(a.set_remote(unanswered.clone()).await.is_err());
        let mut invalid = unanswered;
        invalid.description.sdp_type = xconn_webrtc::webrtc::peer_connection::RTCSdpType::Answer;
        invalid.description.sdp = invalid.description.sdp.replace("a=ice-pwd:", "a=missing:");
        assert!(a.set_remote(invalid).await.is_err());
        assert!(a.peer.pending_local_description().await.is_none());
        a.abort_restart().await;
        assert_eq!(selected_path(&a).await, Some(old_path));
        local.write_message(b"still connected").await.unwrap();
        assert_eq!(remote.read_message().await.unwrap(), b"still connected");

        // The provider applied the second offer but its answer never reached us.
        let lost = a.restart_offer().await.unwrap();
        let _ = b.answer_trickle(lost).await.unwrap();
        a.abort_restart().await;
        assert_eq!(ice_ufrag(&a.peer.local_description().await.unwrap()), before);
        assert!(a.peer.pending_local_description().await.is_none());

        let offer = a.restart_offer().await.unwrap();
        assert_ne!(ice_ufrag(&offer.description), before, "a restart uses new credentials");
        let answer = b.answer_trickle(offer).await.unwrap();
        a.set_remote(answer).await.unwrap();

        local.write_message(b"after restart").await.unwrap();
        assert_eq!(remote.read_message().await.unwrap(), b"after restart");
        remote.write_message(b"and back").await.unwrap();
        assert_eq!(local.read_message().await.unwrap(), b"and back");
        a.wait_connected(Duration::from_secs(10)).await.unwrap();
        // Both sides rebound their sockets, so the nominated pair is a new one.
        loop {
            let path = selected_path(&a).await.unwrap();
            if path.0 != old_path.0 && path.1 != old_path.1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        local.write_message(b"over the new path").await.unwrap();
        assert_eq!(remote.read_message().await.unwrap(), b"over the new path");
        a.close().await.unwrap();
        b.close().await.unwrap();
    })
    .await
    .unwrap();
}
