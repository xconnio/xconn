#![cfg(feature = "wamp")]
use std::{collections::HashMap, time::Duration};
use tokio::io::{AsyncBufReadExt, BufReader};
use xconn::{async_::client::Client, *};
use xconn_webrtc::wamp::{SignalingConfig, connect};

fn auth() -> Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync> {
    Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
}

#[tokio::test]
#[ignore = "requires XCONN_GO_INTEROP_BIN from the Go interoperability test harness"]
async fn rust_client_to_go_webrtc_provider() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let binary = std::env::var("XCONN_GO_INTEROP_BIN").unwrap();
        let mut go = tokio::process::Command::new(binary)
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(go.stdout.take().unwrap()).lines();
        let line = output.next_line().await.unwrap().unwrap();
        let info: HashMap<String, String> = wampproto::serializers::codec::Codec::Json
            .decode(line.as_bytes())
            .unwrap();
        let signaling = Client::new(Box::new(JSONSerializerSpec), auth())
            .connect(&info["ws"], "realm")
            .await
            .unwrap();
        let session = connect(
            &signaling,
            SignalingConfig {
                offer_procedure: "offer".into(),
                remote_candidates_topic: "to-client".into(),
                local_candidates_topic: "to-provider".into(),
                ice_servers: vec![],
            },
            "realm",
            Box::new(CBORSerializerSpec),
            auth(),
        )
        .await
        .unwrap();
        let response = session.call("echo").arg("hello over WebRTC").send().await.unwrap();
        assert!(response.error.is_none());
        assert_eq!(response.args.unwrap(), vec![Value::Str("hello over WebRTC".into())]);
        let another = session
            .open_session("realm", Box::new(JSONSerializerSpec), auth())
            .await
            .unwrap();
        session.close().await.unwrap();
        assert!(another.call("echo").arg(42).send().await.unwrap().error.is_none());
        another.close().await.unwrap();
        session.connection.close().await.unwrap();
        signaling.leave().await.unwrap();
        go.kill().await.unwrap();
    })
    .await
    .unwrap();
}
