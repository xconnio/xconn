#![cfg(all(feature = "router", feature = "json", feature = "cbor", feature = "msgpack"))]

use std::collections::HashMap;
use wampproto::{
    dealer::ConcurrentDealer,
    messages::{
        message::Message,
        payload::Payload as MessagePayload,
        types::{ByteArray, Value},
    },
    serializers::{
        codec::Codec,
        payload::{self, Payload},
        serializer::Serializer,
    },
    types::SessionDetails,
};

fn message(wire: serde_json::Value) -> Box<dyn Message> {
    Codec::Json.deserialize(serde_json::to_vec(&wire).unwrap()).unwrap()
}

/// A message carrying a static serializer's payload.
fn with_payload(wire: serde_json::Value, id: u8, data: &[u8]) -> Box<dyn Message> {
    let mut message = message(wire);
    *message.payload_mut().unwrap() = MessagePayload::from_serializer(id, data.to_vec()).unwrap();
    message
}

fn declared(message: &dyn Message, index: usize) -> Option<Value> {
    let Value::Dict(details) = &message.marshal().unwrap()[index] else {
        panic!("missing details")
    };
    details.get("x_payload_serializer").cloned()
}

fn known_payloads() -> Vec<(u8, Vec<u8>)> {
    vec![
        (1, br#"[[1,2],{"x":true}]"#.to_vec()),
        (2, hex::decode("9292010281a178c3").unwrap()),
        (3, hex::decode("82820102a16178f5").unwrap()),
    ]
}

#[test]
fn payload_envelopes_match_independent_wire_bytes() {
    let expected = Payload {
        args: Some(vec![Value::Int(1), Value::Int(2)]),
        kwargs: Some(HashMap::from([("x".into(), Value::Bool(true))])),
    };
    for (id, data) in known_payloads() {
        assert_eq!(payload::decode(id, &data).unwrap(), expected);
        let encoded = payload::encode(id, &expected).unwrap().unwrap();
        assert_eq!(encoded, data);
        assert_eq!(payload::decode(id, &encoded).unwrap(), expected);
    }
    let binary = Payload {
        args: Some(vec![Value::Bytes(ByteArray(b"opaque".to_vec()))]),
        kwargs: None,
    };
    assert_eq!(payload::encode(0, &binary).unwrap().unwrap(), b"opaque");
    assert_eq!(payload::decode(0, b"opaque").unwrap(), binary);
    for id in 0..=3 {
        assert_eq!(payload::encode(id, &Payload::default()).unwrap(), None);
    }
    for input in [b"[1]".as_slice(), b"[[],[]]", b"[[],{},{}]"] {
        assert!(payload::decode(1, input).is_err());
    }
    let json = payload::encode(1, &binary).unwrap().unwrap();
    assert_eq!(json, br#"[["\u0000b3BhcXVl"]]"#);
    assert_eq!(payload::decode(1, &json).unwrap(), binary);
    assert!(MessagePayload::from_serializer(255, vec![]).is_err());
}

#[test]
fn opaque_rpc_routes_preserve_bytes_and_expand_for_nonstatic_peers() {
    for static_peer in [false, true] {
        for (id, data) in known_payloads() {
            let mut dealer = ConcurrentDealer::new(false);
            for session in [1, 2] {
                dealer
                    .add_session(SessionDetails::new(
                        session,
                        "realm".into(),
                        "alice".into(),
                        "user".into(),
                        static_peer,
                    ))
                    .unwrap();
            }
            dealer
                .registration(2, message(serde_json::json!([64, 1, {}, "add"])))
                .unwrap();
            let call = with_payload(serde_json::json!([48, 2, {}, "add"]), id, &data);
            let invocation = dealer.receive_message(1, call).unwrap().unwrap();
            assert_eq!(invocation.recipient, 2);
            let fields = invocation.message.marshal().unwrap();
            assert_eq!(fields[4], Value::List(vec![Value::Int(1), Value::Int(2)]));
            let payload = invocation.message.payload().unwrap();
            assert_eq!(payload.serializer(), Some(id));
            assert_eq!(payload.serialized(), Some(data.as_slice()));
            let expected = static_peer.then_some(Value::Int(i64::from(id)));
            assert_eq!(declared(invocation.message.as_ref(), 3), expected);
            let Value::Int(invocation_id) = fields[1] else {
                panic!("missing invocation ID")
            };
            let yielded = with_payload(serde_json::json!([70, invocation_id, {}]), id, &data);
            let result = dealer.receive_message(2, yielded).unwrap().unwrap();
            assert_eq!(result.recipient, 1);
            assert_eq!(declared(result.message.as_ref(), 2), expected);
            assert_eq!(result.message.payload().unwrap().serialized(), Some(data.as_slice()));
            // A standard serializer always sees usable decoded arguments, even for opaque messages.
            let bytes = Codec::Json.serialize(result.message.as_ref()).unwrap();
            let result = Codec::Json.deserialize(bytes).unwrap();
            assert_eq!(
                result.marshal().unwrap()[3],
                Value::List(vec![Value::Int(1), Value::Int(2)])
            );
        }
    }
}

#[test]
fn raw_binary_reaches_json_as_nul_and_base64() {
    let call = with_payload(serde_json::json!([48, 1, {}, "add"]), 0, b"valid UTF8 bytes");
    let json = Codec::Json.serialize(call.as_ref()).unwrap();
    assert!(
        json.ends_with(br#"["\u0000dmFsaWQgVVRGOCBieXRlcw=="]]"#),
        "{}",
        String::from_utf8_lossy(&json)
    );
    assert_eq!(
        Codec::Json.deserialize(json).unwrap().marshal().unwrap()[4],
        Value::List(vec![Value::Bytes(ByteArray(b"valid UTF8 bytes".to_vec()))])
    );
    let mut dealer = ConcurrentDealer::new(false);
    for id in [1, 2] {
        dealer
            .add_session(SessionDetails::new(
                id,
                "realm".into(),
                "alice".into(),
                "user".into(),
                true,
            ))
            .unwrap();
    }
    dealer
        .registration(2, message(serde_json::json!([64, 1, {}, "add"])))
        .unwrap();
    let out = dealer.receive_message(1, call).unwrap().unwrap();
    let payload = out.message.payload().unwrap();
    assert_eq!(payload.serialized(), Some(b"valid UTF8 bytes".as_slice()));
}
