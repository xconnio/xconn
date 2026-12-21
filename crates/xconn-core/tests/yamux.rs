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
