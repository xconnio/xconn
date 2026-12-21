#![cfg(all(feature = "quic", feature = "webtransport"))]

use std::{sync::Arc, time::Duration};
use xconn_core::{
    Client, Codec, Result as RpcResult, Value,
    quic_webtransport::{Identity, Listener},
    router::{RealmConfig, Router},
    wampproto::authenticators::anonymous::AnonymousAuthenticator,
};

fn client(codec: Codec, certificate: &[u8]) -> Client {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(certificate.to_vec()))
        .unwrap();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Client::new(Box::new(codec), Box::new(AnonymousAuthenticator::default())).with_tls(tls)
}

#[tokio::test]
async fn quic_and_webtransport_share_a_port_with_their_own_certificates() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let identity = || {
            let generated = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
            Identity {
                certificates: vec![generated.cert.der().clone()],
                key: rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
            }
        };
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let server = Listener::bind(
            router.clone(),
            "127.0.0.1:0".parse().unwrap(),
            (identity(), Vec::new()),
            (identity(), Vec::new()),
            Some("/xconn".into()),
        )
        .await
        .unwrap();
        assert_eq!(server.quic.local_addr, server.webtransport.local_addr);
        assert_ne!(server.quic.certificate, server.webtransport.certificate);

        let quic = format!("quic://{}", server.local_addr());
        let web = format!("https://{}/xconn", server.local_addr());
        let callee = client(Codec::Cbor, &server.quic.certificate)
            .connect(&quic, "realm")
            .await
            .unwrap();
        assert_eq!(callee.transport(), Some("quic"));
        callee
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let caller = client(Codec::Json, &server.webtransport.certificate)
            .connect(&web, "realm")
            .await
            .unwrap();
        assert_eq!(caller.transport(), Some("webtransport"));
        assert_eq!(
            caller.call("echo").arg(7).send().await.unwrap().args.unwrap(),
            vec![Value::Int(7)]
        );

        // A QUIC client is shown the QUIC certificate, so trusting only the WebTransport one fails.
        assert!(
            client(Codec::Cbor, &server.webtransport.certificate)
                .connect(&quic, "realm")
                .await
                .is_err()
        );

        // A replaced WebTransport certificate reaches new connections only.
        let renewed = identity();
        let renewed_der = renewed.certificates[0].to_vec();
        assert!(client(Codec::Json, &renewed_der).connect(&web, "realm").await.is_err());
        let served = server.webtransport.served_certificate().unwrap();
        served.replace(renewed.certificates, renewed.key).unwrap();
        assert_eq!(served.leaf(), renewed_der);
        let new_caller = client(Codec::Json, &renewed_der).connect(&web, "realm").await.unwrap();
        assert!(
            client(Codec::Json, &server.webtransport.certificate)
                .connect(&web, "realm")
                .await
                .is_err()
        );
        for session in [&caller, &new_caller] {
            assert_eq!(
                session.call("echo").arg(8).send().await.unwrap().args.unwrap(),
                vec![Value::Int(8)]
            );
        }
        client(Codec::Cbor, &server.quic.certificate)
            .connect(&quic, "realm")
            .await
            .unwrap()
            .leave()
            .await
            .unwrap();
        new_caller.leave().await.unwrap();
        caller.leave().await.unwrap();
        callee.leave().await.unwrap();
        server.close();
        router.close();
    })
    .await
    .unwrap();
}
