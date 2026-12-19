use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use xconn_core::rawsocket::{RawSocketPeer, client_handshake};
use xconn_core::wampproto::serializers::codec::Codec;
use xconn_core::wampproto::transports::rawsocket as rs;

#[tokio::test]
async fn fragmented_handshake_frames_and_ping_pong() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (client, mut server) = tokio::io::duplex(64);
        let serving = tokio::spawn(async move {
            let mut request = [0; 4];
            server.read_exact(&mut request).await.unwrap();
            rs::receive_handshake(&request).unwrap();
            let response = rs::send_handshake(&rs::Handshake::new(Codec::Json, 512)).unwrap();
            for byte in response {
                server.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
            let mut ping = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Ping, 2)).to_vec();
            ping.extend_from_slice(b"hi");
            for byte in ping {
                server.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
            let mut pong = [0; 6];
            server.read_exact(&mut pong).await.unwrap();
            assert!(matches!(
                rs::receive_message_header(&pong[..4]).unwrap().kind(),
                rs::Message::Pong
            ));
            assert_eq!(&pong[4..], b"hi");
            let mut frame = rs::send_message_header(&rs::MessageHeader::new(rs::Message::Wamp, 3)).to_vec();
            frame.extend_from_slice(b"msg");
            for byte in frame {
                server.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        let peer = client_handshake(Box::new(client), Codec::Json).await.unwrap();
        assert!(peer.write(vec![0; 513]).await.is_err());
        assert_eq!(peer.read().await.unwrap(), b"msg");
        serving.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_incoming_frame_rejected_before_payload_read() {
    let (client, mut server) = tokio::io::duplex(16);
    let peer = RawSocketPeer::from_stream(Box::new(client), 4, 4);
    server
        .write_all(&rs::send_message_header(&rs::MessageHeader::new(rs::Message::Wamp, 5)))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), peer.read())
            .await
            .unwrap()
            .is_err()
    );
}

#[tokio::test]
async fn stalled_hello_holds_a_handshake_slot_until_disconnect() {
    use tokio::{net::TcpStream, time::timeout};
    use xconn_core::{
        router::Router,
        server::{MAX_PENDING_HANDSHAKES, Server},
    };

    assert_eq!(Router::new().max_pending_handshakes(), MAX_PENDING_HANDSHAKES);
    for limit in [0, usize::MAX] {
        assert!(Router::new().with_max_pending_handshakes(limit).is_err());
    }
    let router = Router::new().with_max_pending_handshakes(2).unwrap();
    let server = Server::rawsocket(router, "127.0.0.1:0".parse().unwrap()).await.unwrap();
    let connect = || async {
        let stream = TcpStream::connect(server.local_addr).await.unwrap();
        client_handshake(Box::new(stream), Codec::Json).await.unwrap()
    };
    timeout(Duration::from_secs(5), async {
        let mut stalled = Vec::new();
        for _ in 0..2 {
            stalled.push(connect().await);
        }
        let pending = connect();
        tokio::pin!(pending);
        assert!(timeout(Duration::from_millis(100), &mut pending).await.is_err());
        stalled.pop();
        pending.await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn established_session_releases_the_handshake_slot() {
    use xconn_core::{Router, client::connect_anonymous, router::RealmConfig, server::Server};

    let router = Router::new().with_max_pending_handshakes(1).unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router, "127.0.0.1:0".parse().unwrap()).await.unwrap();
    let uri = format!("rs://{}", server.local_addr);
    let first = connect_anonymous(&uri, "realm").await.unwrap();
    let second = tokio::time::timeout(Duration::from_secs(5), connect_anonymous(&uri, "realm"))
        .await
        .expect("established session held the only handshake slot")
        .unwrap();
    first.close().await.unwrap();
    second.close().await.unwrap();
}
