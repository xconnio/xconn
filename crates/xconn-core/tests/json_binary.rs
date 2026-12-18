#![cfg(feature = "router")]
//! Verifies that binary values reach JSON clients, as the WAMP spec's "Binary support in JSON"
//! describes, and come back from them as binary.

use std::time::Duration;
use xconn_core::{
    Codec, Value,
    router::{RealmConfig, Router},
    session::Session,
};

async fn connect(router: &Router, codec: Codec) -> Session {
    router
        .connect_internal("realm", "test", "trusted", Box::new(codec))
        .await
        .unwrap()
}

/// Calls `echo` from a `caller` client through a `callee` client, with short and long bytes: a
/// long payload stays encoded on its way through the router.
async fn echo_bytes(caller: Codec, callee: Codec) {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let echo = connect(&router, callee).await;
    echo.register(
        "echo",
        |inv| async move { xconn_core::Result::new(inv.args, inv.kwargs) },
    )
    .send()
    .await
    .unwrap();
    let session = connect(&router, caller).await;

    for bytes in [vec![0_u8, 1, 2, 255], vec![7; 4096]] {
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            session.call("echo").arg(Value::from(bytes.clone())).send(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.error.is_none(), "{caller:?} -> {callee:?}: {:?}", result.error);
        assert_eq!(result.args, Some(vec![Value::from(bytes)]), "{caller:?} -> {callee:?}");
    }
}

#[tokio::test]
async fn bytes_reach_a_json_callee_and_come_back() {
    echo_bytes(Codec::Cbor, Codec::Json).await;
    echo_bytes(Codec::MsgPack, Codec::Json).await;
}

#[tokio::test]
async fn bytes_reach_a_json_caller() {
    echo_bytes(Codec::Json, Codec::Cbor).await;
    echo_bytes(Codec::Json, Codec::Json).await;
}
