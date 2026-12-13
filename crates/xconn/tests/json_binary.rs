#![cfg(feature = "async")]
//! Verifies that binary values a JSON client can't receive fail the one call, not the session.

use std::time::Duration;
use xconn::{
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

async fn register_echo(session: &Session) {
    session
        .register("echo", |inv| async move { xconn::Result::new(inv.args, inv.kwargs) })
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn binary_call_to_a_json_callee_fails_only_that_call() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = connect(&router, Codec::Json).await;
        register_echo(&callee).await;
        let caller = connect(&router, Codec::Cbor).await;

        let result = caller
            .call("echo")
            .arg(Value::from(vec![1_u8, 2, 3]))
            .send()
            .await
            .unwrap();
        assert_eq!(result.error.unwrap().uri, "wamp.error.invalid_argument");

        let result = caller.call("echo").arg("text").send().await.unwrap();
        assert!(result.error.is_none(), "the JSON callee was disconnected");
        assert_eq!(result.args, Some(vec![Value::Str("text".into())]));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn binary_result_to_a_json_caller_fails_only_that_call() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let callee = connect(&router, Codec::Cbor).await;
        register_echo(&callee).await;
        callee
            .register("bytes", |_| async { xconn::Result::arg(Value::from(vec![1_u8, 2, 3])) })
            .send()
            .await
            .unwrap();
        let caller = connect(&router, Codec::Json).await;

        let result = caller.call("bytes").send().await.unwrap();
        assert_eq!(result.error.unwrap().uri, "wamp.error.invalid_argument");

        let result = caller.call("echo").arg("text").send().await.unwrap();
        assert!(result.error.is_none(), "the JSON caller was disconnected");
    })
    .await
    .unwrap();
}
