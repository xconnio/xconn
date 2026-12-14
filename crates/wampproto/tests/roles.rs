use serde_json::{Value as Json, json};
use wampproto::{
    acceptor::Acceptor,
    authenticators::{anonymous::AnonymousAuthenticator, server},
    joiner::Joiner,
    serializers::{codec::Codec, serializer::Serializer},
};

fn client_roles() -> Json {
    json!({
        "caller": {"features": {"call_canceling": true, "caller_identification": true, "progressive_call_invocations": true, "progressive_call_results": true}},
        "callee": {"features": {
            "call_canceling": true, "caller_identification": true,
            "pattern_based_registration": true, "shared_registration": true,
            "progressive_call_invocations": true, "progressive_call_results": true,
        }},
        "publisher": {"features": {
            "publisher_exclusion": true, "publisher_identification": true,
            "subscriber_blackwhite_listing": true,
        }},
        "subscriber": {"features": {"pattern_based_subscription": true, "publisher_identification": true}},
    })
}

fn router_roles(meta_api: bool, event_history: bool) -> Json {
    let mut roles = json!({
        "dealer": {"features": {
            "call_canceling": true, "caller_identification": true,
            "pattern_based_registration": true, "shared_registration": true,
            "progressive_call_invocations": true, "progressive_call_results": true,
        }},
        "broker": {"features": {
            "pattern_based_subscription": true, "publisher_exclusion": true,
            "publisher_identification": true, "subscriber_blackwhite_listing": true,
        }},
    });
    if meta_api {
        for name in ["dealer", "broker"] {
            roles[name]["features"]["session_meta_api"] = json!(true);
        }
    }
    if event_history {
        roles["broker"]["features"]["event_history"] = json!(true);
        roles["callee"] = json!({"features": {}});
    }
    roles
}

#[test]
fn serialized_hello_and_welcome_advertise_only_supported_features() {
    for codec in [
        Box::new(Codec::Json) as Box<dyn Serializer>,
        Box::new(Codec::Cbor),
        Box::new(Codec::MsgPack),
    ] {
        for (meta_api, event_history) in [(false, false), (true, false), (false, true)] {
            let mut client = Joiner::new("realm", codec.clone(), Box::new(AnonymousAuthenticator::default()));
            let mut router = Acceptor::new(codec.clone(), Box::new(server::AnonymousAuthenticator))
                .with_session_meta_api(meta_api)
                .with_event_history(event_history);
            let hello = client.send_hello().unwrap();
            let wire = codec.deserialize(hello.clone()).unwrap().marshal().unwrap();
            let wire: Json = serde_json::to_value(wire).unwrap();
            assert_eq!(wire[2]["roles"], client_roles());

            let (welcome, welcomed) = router.receive(hello).unwrap();
            assert!(welcomed);
            let wire: Json =
                serde_json::to_value(codec.deserialize(welcome.clone()).unwrap().marshal().unwrap()).unwrap();
            assert_eq!(wire[2]["roles"], router_roles(meta_api, event_history));
            assert!(router.session_details().unwrap().roles.is_empty());

            client.receive(welcome).unwrap();
            let details = client.session_details().unwrap().unwrap();
            assert_eq!(
                serde_json::to_value(&details.roles).unwrap(),
                router_roles(meta_api, event_history)
            );
        }
    }
}
