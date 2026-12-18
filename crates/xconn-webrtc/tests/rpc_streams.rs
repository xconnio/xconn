#![cfg(feature = "rpc-streams")]

use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use xconn::{
    Codec, Result as RpcResult,
    router::{RealmConfig, Router},
    wampproto::authenticators::anonymous::AnonymousAuthenticator,
};
use xconn_webrtc::{
    Connection,
    wamp::{WebRTCSession, serve_connection},
};

#[tokio::test]
async fn concurrent_sessions_share_rpc_stream_ids() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let router = Router::new();
        router.add_realm("example", RealmConfig::default()).unwrap();
        let backend = router
            .connect_internal("example", "application", "trusted", Box::new(Codec::Cbor))
            .await
            .unwrap();
        let registered = backend
            .register_context("app.upload", Default::default(), |inv| async move {
                let mut stream = inv.arg_stream(0).await.unwrap();
                let mut body = Vec::new();
                stream.read_to_end(&mut body).await.unwrap();
                assert_eq!(body, vec![42; 256 * 1024]);
                RpcResult::arg(true)
            })
            .await
            .unwrap();
        assert!(registered.error.is_none());
        let client = Connection::new(vec![]).await.unwrap();
        let server = Connection::new(vec![]).await.unwrap();
        let first_channel = client.open_channel("first").await.unwrap();
        let offer = client.offer().await.unwrap();
        let answer = server.answer(offer).await.unwrap();
        client.set_remote(answer).await.unwrap();
        let host = tokio::spawn(serve_connection(router.clone(), server.clone()));
        let second_channel = client.open_channel("second").await.unwrap();
        let (first, second) = tokio::join!(
            WebRTCSession::join(
                client.clone(),
                first_channel,
                "example",
                Box::new(Codec::Cbor),
                Box::new(AnonymousAuthenticator::default())
            ),
            WebRTCSession::join(
                client.clone(),
                second_channel,
                "example",
                Box::new(Codec::Cbor),
                Box::new(AnonymousAuthenticator::default())
            ),
        );
        let first = first.unwrap();
        let second = second.unwrap();
        let (first_offer, second_offer) = tokio::join!(first.offer_stream(), second.offer_stream());
        let first_offer = first_offer.unwrap();
        let second_offer = second_offer.unwrap();
        assert_ne!(first_offer.0, second_offer.0);
        for (owner, (reference, mut stream)) in [(&first, first_offer), (&second, second_offer)] {
            let writer = tokio::spawn(async move {
                stream.write_all(&vec![42; 256 * 1024]).await.unwrap();
                stream.shutdown().await.unwrap();
                stream
            });
            let result = owner.call("app.upload").arg(reference).send().await.unwrap();
            assert!(result.error.is_none());
            assert_eq!(result.args.unwrap(), vec![true.into()]);
            drop(writer.await.unwrap());
        }
        first.close().await.unwrap();
        second.close().await.unwrap();
        client.close().await.unwrap();
        host.abort();
        let _ = host.await;
        server.close().await.unwrap();
        router.close();
    })
    .await
    .unwrap();
}
