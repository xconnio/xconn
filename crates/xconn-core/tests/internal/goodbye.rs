use super::{RealmConfig, Router, dispatch::dispatch_message};
use crate::{Codec, Result as RpcResult};
use std::collections::HashMap;
use wampproto::messages::goodbye::Goodbye;

#[tokio::test]
async fn goodbye_releases_registrations_before_the_client_can_read_the_reply() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let connect = || router.connect_internal("realm", "user", "trusted", Box::new(Codec::Cbor));
    let leaving = connect().await.unwrap();
    let next = connect().await.unwrap();
    let handler = |_| async { RpcResult::args(vec![]) };
    let registered = leaving.register("proc", handler).send().await.unwrap();
    assert!(registered.error.is_none());

    // Handle GOODBYE without the connection task, which would release the session later.
    let id = leaving.details().id();
    let realm = router.realms.lock().unwrap()["realm"].clone();
    let attachment = realm.read().unwrap().clients[&id].attachment.clone();
    let goodbye = Goodbye {
        details: HashMap::new(),
        reason: "wamp.close.close_realm".into(),
    };
    assert!(!dispatch_message(&realm, id, &attachment, 6, Box::new(goodbye), false).unwrap());

    let registered = next.register("proc", handler).send().await.unwrap();
    assert!(registered.error.is_none(), "{:?}", registered.error);
    // The reply still reaches the client.
    leaving.wait_disconnect().await;
}
