#![cfg(feature = "yamux")]

use std::{sync::Arc, time::Duration};
use xconn_core::{
    Client, Codec, Result as RpcResult,
    wampproto::authenticators::anonymous::AnonymousAuthenticator,
    {
        router::{RealmConfig, Router},
        server::Server,
        yamux,
    },
};

#[cfg(feature = "rpc-streams")]
#[tokio::test]
async fn reaching_the_stream_limit_preserves_the_session() {
    use xconn_core::Payload;
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("example", RealmConfig::default()).unwrap();
        let server = Server::yamux(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("yamux://{}", server.local_addr);
        let session = Client::default().connect(&url, "example").await.unwrap();
        let mut offers = Vec::new();
        // The WAMP session occupies the first slot.
        for _ in 1..xconn_framing::yamux::MAX_STREAMS {
            offers.push(session.offer_stream().await.unwrap());
        }
        let Err(error) = session.offer_stream().await else {
            panic!("expected the stream limit");
        };
        assert!(error.to_string().contains("maximum number of streams reached"));
        offers.pop();
        session
            .register("example.ping", |_| async { RpcResult::arg("pong") })
            .send()
            .await
            .unwrap();
        let reply = session.call("example.ping").send().await.unwrap();
        assert_eq!(reply.arg_str_or(0, ""), "pong");
        offers.push(session.offer_stream().await.unwrap());
        session.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}

#[cfg(feature = "rpc-streams")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn losing_the_connection_fails_a_pending_stream_read() {
    use tokio::io::AsyncReadExt;

    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("example", RealmConfig::default()).unwrap();
        let server = Server::yamux(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("yamux://{}", server.local_addr);
        let session = Client::default().connect(&url, "example").await.unwrap();
        let (_, mut stream) = session.offer_stream().await.unwrap();
        let mut buf = [0; 1];
        let read = stream.read(&mut buf);
        tokio::pin!(read);
        assert!(futures_util::poll!(&mut read).is_pending());
        server.close();
        assert_eq!(read.await.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        router.close();
    })
    .await
    .unwrap();
}

#[cfg(feature = "rpc-streams")]
#[tokio::test]
async fn a_reader_can_tell_a_reset_stream_from_a_finished_one() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("example", RealmConfig::default()).unwrap();
        let server = Server::yamux(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("yamux://{}", server.local_addr);
        let caller = Client::default().connect(&url, "example").await.unwrap();
        let callee = Client::default().connect(&url, "example").await.unwrap();
        let (sender, mut streams) = tokio::sync::mpsc::unbounded_channel();
        let registered = callee.register_context("upload", Default::default(), move |inv| {
            let sender = sender.clone();
            async move {
                sender.send(inv.arg_stream(0).await.unwrap()).unwrap();
                RpcResult::default()
            }
        });
        assert!(registered.await.unwrap().error.is_none());

        // (the caller finishes, the callee finishes first)
        for (finished, callee_finished) in [(true, false), (true, true), (false, false)] {
            let (reference, mut outgoing) = caller.offer_stream().await.unwrap();
            outgoing.write_all(b"data").await.unwrap();
            let result = caller.call("upload").arg(reference).send().await.unwrap();
            assert!(result.error.is_none());
            let mut incoming = streams.recv().await.unwrap();
            if callee_finished {
                incoming.shutdown().await.unwrap();
                assert_eq!(outgoing.read(&mut [0]).await.unwrap(), 0);
            }
            if finished {
                outgoing.shutdown().await.unwrap();
            }
            drop(outgoing);
            let mut body = Vec::new();
            let end = incoming.read_to_end(&mut body).await;
            assert_eq!(body, b"data");
            assert_eq!(
                end.err().map(|error| error.kind()),
                (!finished).then_some(std::io::ErrorKind::ConnectionReset)
            );
        }
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn closing_a_session_closes_its_yamux_connection() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("example", RealmConfig::default()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("yamux://{}", listener.local_addr().unwrap());
        let owner = router.clone();
        let serving = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            yamux::serve(owner, Box::new(socket)).await
        });
        let session = Client::default().connect(&url, "example").await.unwrap();
        session.close().await.unwrap();
        serving.await.unwrap().unwrap();
        // Keeping the closed session alive must not retain the socket.
        assert!(!session.connected());
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn tls_yamux_validates_the_server_and_carries_wamp() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let certificate = generated.cert.der().clone();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let server_tls = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![certificate.clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
            )
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate).unwrap();
        let client_tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client_tls.clone()));
        let router = Router::new();
        router.add_realm("example", RealmConfig::default()).unwrap();
        let server = Server::yamux_tls(router.clone(), "127.0.0.1:0".parse().unwrap(), Arc::new(server_tls))
            .await
            .unwrap();
        let socket = tokio::net::TcpStream::connect(server.local_addr).await.unwrap();
        assert!(
            connector
                .connect("wrong.example".try_into().unwrap(), socket)
                .await
                .is_err()
        );
        let url = format!("yamuxs://localhost:{}", server.local_addr.port());
        let connect = || async {
            Client::new(Box::new(Codec::Cbor), Box::new(AnonymousAuthenticator::default()))
                .with_tls(client_tls.clone())
                .connect(&url, "example")
                .await
                .unwrap()
        };
        let backend = connect().await;
        let registered = backend
            .register("app.echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        assert!(registered.error.is_none());
        let caller = connect().await;
        let payload = xconn_core::Value::Bytes(xconn_core::wampproto::messages::types::ByteArray(vec![42; 512 * 1024]));
        let result = caller.call("app.echo").arg(payload.clone()).send().await.unwrap();
        assert!(result.error.is_none());
        assert_eq!(result.args.unwrap(), vec![payload]);
        caller.close().await.unwrap();
        backend.close().await.unwrap();
        server.close();
        router.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn websocket_yamux_preserves_bytes_and_serializer_policy() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tungstenite::{ClientRequestBuilder, Message};
    use xconn_core::server::{WebSocketConnection, accept_websocket, websocket_protocols_for};

    tokio::time::timeout(Duration::from_secs(5), async {
        let (client, server) = tokio::io::duplex(4096);
        let request = ClientRequestBuilder::new("ws://localhost/".parse().unwrap())
            .with_sub_protocol("io.xconn.1")
            .with_sub_protocol("wamp.2.json");
        let (client, server) = tokio::join!(
            tokio_tungstenite::client_async(request, client),
            accept_websocket(server, || websocket_protocols_for(&[Codec::Json])),
        );
        let (mut client, response) = client.unwrap();
        assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "io.xconn.1");
        let WebSocketConnection::Yamux(mut stream, allowed) = server.unwrap() else {
            panic!("expected yamux");
        };
        assert_eq!(allowed, [Codec::Json]);
        for bytes in [b"ab".as_slice(), b"", b"cdef"] {
            client.send(Message::binary(bytes)).await.unwrap();
        }
        let mut data = [0; 3];
        stream.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"abc");
        stream.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"def");
        stream.write_all(b"reply").await.unwrap();
        stream.flush().await.unwrap();
        assert_eq!(
            client.next().await.unwrap().unwrap(),
            Message::binary(b"reply".as_slice())
        );
        client.send(Message::text("invalid")).await.unwrap();
        assert_eq!(
            stream.read_u8().await.unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
    })
    .await
    .unwrap();
}

mod capacity {
    use std::{
        io,
        pin::Pin,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll, Waker},
    };
    use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
    use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
    use xconn_framing::yamux::{Connection, ConnectionError, MAX_STREAMS, Mode};

    // Initially block all writes. Once released, return Pending one last
    // time so the second write in the same driver poll succeeds.
    struct Gate {
        released: Arc<AtomicBool>,
        writable: bool,
        drop_on_flush: Arc<Mutex<Option<xconn_framing::yamux::Stream>>>,
    }

    impl AsyncRead for Gate {
        fn poll_read(self: Pin<&mut Self>, _: &mut Context<'_>, _: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for Gate {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            if self.writable {
                return Poll::Ready(Ok(buf.len()));
            }
            if self.released.load(Ordering::Relaxed) {
                self.writable = true;
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.drop_on_flush.lock().unwrap().take();
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn dropped_streams_release_slots_only_when_the_driver_removes_them() {
        let released = Arc::new(AtomicBool::new(false));
        let socket = Gate {
            released: released.clone(),
            writable: false,
            drop_on_flush: Default::default(),
        };
        let mut connection = Connection::new(socket.compat(), Mode::Client);
        let cx = &mut Context::from_waker(Waker::noop());
        let mut streams = Vec::new();
        for _ in 0..MAX_STREAMS {
            let Poll::Ready(Ok(stream)) = connection.poll_new_outbound(cx) else {
                panic!("expected a free slot");
            };
            let mut stream = stream.compat();
            stream.write_all(b"x").await.unwrap();
            streams.push(stream);
        }
        assert!(connection.poll_next_inbound(cx).is_pending());
        drop(streams);
        for resume in [false, true] {
            released.store(resume, Ordering::Relaxed);
            assert!(connection.poll_next_inbound(cx).is_pending());
            assert!(matches!(
                connection.poll_new_outbound(cx),
                Poll::Ready(Err(ConnectionError::TooManyStreams))
            ));
        }
        assert!(connection.poll_next_inbound(cx).is_pending());
        assert!(matches!(connection.poll_new_outbound(cx), Poll::Ready(Ok(_))));
    }

    #[test]
    fn a_drop_during_the_driver_poll_wakes_an_idle_connection() {
        struct WakeFlag(AtomicBool);
        impl std::task::Wake for WakeFlag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        let cx = &mut Context::from_waker(&waker);

        let drop_on_flush = Arc::new(Mutex::new(None));
        let socket = Gate {
            released: Default::default(),
            writable: true,
            drop_on_flush: drop_on_flush.clone(),
        };
        let mut connection = Connection::new(socket.compat(), Mode::Client);
        let mut streams = Vec::new();
        for _ in 0..MAX_STREAMS {
            let Poll::Ready(Ok(stream)) = connection.poll_new_outbound(cx) else {
                panic!("expected a free slot");
            };
            streams.push(stream);
        }
        // Drop a fresh stream before yamux has polled its command receiver.
        *drop_on_flush.lock().unwrap() = streams.pop();
        assert!(connection.poll_next_inbound(cx).is_pending());
        assert!(flag.0.swap(false, Ordering::Relaxed), "driver was not woken");
        assert!(connection.poll_next_inbound(cx).is_pending());
        assert!(!flag.0.load(Ordering::Relaxed), "idle driver keeps waking");
        assert!(matches!(connection.poll_new_outbound(cx), Poll::Ready(Ok(_))));
    }
}
