use futures_util::{FutureExt, SinkExt, StreamExt, poll};
use std::time::Duration;
use tokio::io::DuplexStream;
use tokio_tungstenite::WebSocketStream;
use tungstenite::protocol::Role;
use xconn_core::{peer::TransportPeer, rawsocket::RawSocketPeer, websocket::WebSocketPeer};

async fn peer(transport: &str, stream: DuplexStream) -> Box<dyn TransportPeer> {
    match transport {
        "rawsocket" => RawSocketPeer::from_stream(Box::new(stream), 1024, 1024),
        "websocket" => {
            let socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
            let (writer, reader) = socket.split();
            WebSocketPeer::new(reader, writer, true)
        }
        _ => unreachable!(),
    }
}

async fn assert_blocked_ping_times_out(transport: &str, writer_busy: bool) {
    let (stream, _remote) = tokio::io::duplex(1);
    let peer = peer(transport, stream).await;
    let write = peer.write(vec![0; 32]);
    tokio::pin!(write);

    if writer_busy {
        assert!(poll!(&mut write).is_pending());
    }

    let error = tokio::time::timeout(Duration::from_secs(2), peer.ping(Some(Duration::from_secs(1))))
        .await
        .expect("ping did not enforce its timeout")
        .unwrap_err();
    assert_eq!(error.to_string(), "ping timed out");
}

#[tokio::test(start_paused = true)]
async fn rawsocket_ping_times_out_waiting_for_writer() {
    assert_blocked_ping_times_out("rawsocket", true).await;
}

#[tokio::test(start_paused = true)]
async fn rawsocket_ping_times_out_sending() {
    assert_blocked_ping_times_out("rawsocket", false).await;
}

#[tokio::test(start_paused = true)]
async fn websocket_ping_times_out_waiting_for_writer() {
    assert_blocked_ping_times_out("websocket", true).await;
}

#[tokio::test(start_paused = true)]
async fn websocket_ping_times_out_sending() {
    assert_blocked_ping_times_out("websocket", false).await;
}

#[tokio::test(start_paused = true)]
async fn closing_a_peer_wakes_pings_blocked_on_send() {
    for transport in ["rawsocket", "websocket"] {
        let (stream, _remote) = tokio::io::duplex(1);
        let peer = peer(transport, stream).await;
        let ping = peer.ping(None);
        tokio::pin!(ping);
        assert!(poll!(&mut ping).is_pending());

        let close = peer.close();
        tokio::pin!(close);
        assert!(poll!(&mut close).is_pending());
        let error = tokio::time::timeout(Duration::from_secs(1), ping)
            .await
            .expect("closing the peer left a ping blocked")
            .unwrap_err();
        assert_eq!(error.message, "connection closed");
    }
}

#[tokio::test(start_paused = true)]
async fn closing_a_peer_wakes_pending_reads_and_rejects_new_reads() {
    for transport in ["rawsocket", "websocket"] {
        let (stream, _remote) = tokio::io::duplex(1024);
        let peer = peer(transport, stream).await;
        let mut read = peer.read();
        assert!(poll!(&mut read).is_pending());
        peer.close().await.unwrap();
        for read in [read, peer.read()] {
            let error = tokio::time::timeout(Duration::from_secs(1), read)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.message, "connection closed");
        }
    }
}

#[tokio::test]
async fn websocket_flushes_held_frames_in_order() {
    let (stream, remote) = tokio::io::duplex(1024);
    let peer = peer("websocket", stream).await;
    let mut socket = WebSocketStream::from_raw_socket(remote, Role::Client, None).await;

    peer.hold_writes();
    peer.write(vec![1]).await.unwrap();
    peer.write(vec![2]).await.unwrap();
    assert!(poll!(socket.next()).is_pending());
    peer.flush().await.unwrap();

    for expected in [1, 2] {
        let frame = socket
            .next()
            .now_or_never()
            .expect("frame was not flushed")
            .unwrap()
            .unwrap();
        assert_eq!(frame.into_data().as_ref(), &[expected]);
    }

    peer.write(vec![3]).await.unwrap();
    assert!(poll!(socket.next()).is_ready());
}

#[tokio::test]
async fn websocket_drains_only_ready_frames() {
    let (stream, remote) = tokio::io::duplex(1024);
    let peer = peer("websocket", stream).await;
    let mut socket = WebSocketStream::from_raw_socket(remote, Role::Client, None).await;

    peer.hold_writes();
    assert!(peer.try_read().is_none());
    socket.send(tungstenite::Message::Binary(vec![1].into())).await.unwrap();
    assert_eq!(peer.try_read().unwrap().unwrap(), [1]);
    assert!(peer.try_read().is_none());
    peer.flush().await.unwrap();
}

#[tokio::test]
async fn websocket_stops_draining_after_eight_writes() {
    let (stream, remote) = tokio::io::duplex(1024);
    let peer = peer("websocket", stream).await;
    let mut socket = WebSocketStream::from_raw_socket(remote, Role::Client, None).await;

    peer.hold_writes();
    for i in 0..8 {
        peer.write(vec![i]).await.unwrap();
    }
    socket.send(tungstenite::Message::Binary(vec![9].into())).await.unwrap();
    assert!(peer.try_read().is_none());
    peer.flush().await.unwrap();
    assert_eq!(peer.read().await.unwrap(), [9]);
}
