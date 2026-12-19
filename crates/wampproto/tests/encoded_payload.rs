#![cfg(all(feature = "router", feature = "json", feature = "cbor", feature = "msgpack"))]

use std::collections::HashMap;
use wampproto::{
    dealer::ConcurrentDealer,
    messages::{
        call::Call,
        invocation::Invocation,
        payload::Payload,
        register::Register,
        types::{ByteArray, Value},
    },
    serializers::{codec::Codec, frame::ENCODED_MIN, serializer::Serializer},
    types::SessionDetails,
};

/// A string that makes a frame long enough to keep its payload encoded.
fn pad() -> Value {
    Value::Str("x".repeat(ENCODED_MIN))
}

fn payloads() -> Vec<Payload> {
    let binary = Value::Bytes(ByteArray(vec![0, 1, 2, 255]));
    vec![
        Payload::new(Some(vec![Value::Int(1), Value::Str("é".into()), pad()]), None),
        Payload::new(
            Some(vec![Value::List(vec![Value::Float(1.5), Value::Null, pad()])]),
            Some(HashMap::from([("k".into(), Value::Bool(true))])),
        ),
        // One key per dict: bytes are compared, and dicts encode in no fixed order.
        Payload::new(
            None,
            Some(HashMap::from([(
                "only".into(),
                Value::List(vec![Value::UInt(u64::MAX), pad()]),
            )])),
        ),
        Payload::new(
            Some(vec![binary.clone(), pad()]),
            Some(HashMap::from([("b".into(), binary)])),
        ),
    ]
}

/// A CALL whose options make it long enough to keep its payload encoded.
fn padded_call(codec: Codec, args: Value) -> Vec<u8> {
    let wire = Value::List(vec![
        Value::Int(48),
        Value::Int(1),
        Value::Dict(HashMap::from([("pad".into(), pad())])),
        Value::Str("p".into()),
        Value::List(vec![args]),
    ]);
    codec.encode(&wire).unwrap()
}

fn call(payload: Payload) -> Call {
    Call {
        request_id: 7,
        options: HashMap::new(),
        procedure: "echo".into(),
        payload,
    }
}

/// Route one CALL received in `from` and serialize the INVOCATION in `to`; also return the
/// INVOCATION's bytes with the payload built from values.
fn routed(from: Codec, to: Codec, payload: Payload) -> (Payload, Result<Vec<u8>, String>, Vec<u8>) {
    let mut dealer = ConcurrentDealer::new(false);
    for id in 1..=2 {
        dealer
            .add_session(SessionDetails::new(id, "realm".into(), "a".into(), "r".into(), false))
            .unwrap();
    }
    let register = Register {
        request_id: 1,
        options: HashMap::new(),
        procedure: "echo".into(),
    };
    dealer.registration(2, Box::new(register)).unwrap();
    let received = from
        .deserialize(from.serialize(&call(payload.clone())).unwrap())
        .unwrap();
    let out = dealer.receive_message(1, received).unwrap().unwrap();
    let forwarded = out.message.payload().unwrap().clone();
    let sent = out.message.as_any().downcast_ref::<Invocation>().unwrap();
    let expected = Invocation {
        request_id: sent.request_id,
        registration_id: sent.registration_id,
        details: sent.details.clone(),
        payload: Payload::new(
            payload.args().unwrap().map(<[Value]>::to_vec),
            payload.kwargs().unwrap().cloned(),
        ),
    };
    let expected = to.serialize(&expected).unwrap_or_default();
    let result = forwarded.prepare(to).map_err(|e| e.message);
    let bytes = result.and_then(|_| to.serialize(out.message.as_ref()).map_err(|e| e.message));
    (forwarded, bytes, expected)
}

#[test]
fn routed_payloads_are_written_like_decoded_ones() {
    for from in Codec::ALL {
        for to in Codec::ALL {
            for payload in payloads() {
                let (forwarded, bytes, expected) = routed(from, to, payload.clone());
                assert_eq!(forwarded.codec(), Some(from), "{from:?} -> {to:?}");
                // Kwargs alone go on the wire after empty args, which decode as such.
                let (args, kwargs) = payload.to_parts().unwrap();
                let received = Payload::new(args.or(kwargs.as_ref().map(|_| Vec::new())), kwargs);
                assert_eq!(forwarded, received, "{from:?} -> {to:?}");
                assert_eq!(bytes.unwrap(), expected, "{from:?} -> {to:?}");
            }
        }
    }
}

#[test]
fn binary_payloads_reach_json_as_nul_and_base64() {
    for from in [Codec::MsgPack, Codec::Cbor] {
        let payload = payloads().pop().unwrap();
        let (_, bytes, _) = routed(from, Codec::Json, payload);
        let bytes = String::from_utf8(bytes.unwrap()).unwrap();
        assert!(bytes.contains(r#""\u0000AAEC/w==""#), "{from:?}: {bytes}");
    }
}

#[test]
fn a_payload_is_owned_once_read() {
    for codec in Codec::ALL {
        let payload = payloads().remove(1);
        let received = codec
            .deserialize(codec.serialize(&call(payload.clone())).unwrap())
            .unwrap();
        let call = received.into_any().downcast::<Call>().unwrap();
        assert_eq!(call.payload.codec(), Some(codec));
        assert_eq!(call.payload.into_parts().unwrap(), payload.into_parts().unwrap());
    }
}

/// `args` nested `depth` lists deep, as each codec encodes a CALL.
fn nested_call(codec: Codec, depth: usize) -> Vec<u8> {
    let mut value = Value::Int(1);
    for _ in 0..depth {
        value = Value::List(vec![value]);
    }
    padded_call(codec, value)
}

#[test]
fn payload_nesting_limits_match_decoding_the_whole_message() {
    // MessagePack's limit is deeper than a debug build's default test stack.
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(nesting_limits)
        .unwrap()
        .join()
        .unwrap();
}

fn nesting_limits() {
    for (codec, limit) in [(Codec::Json, 128), (Codec::MsgPack, 1024), (Codec::Cbor, 128)] {
        for depth in limit - 4..limit + 2 {
            let frame = nested_call(codec, depth);
            let whole = codec.decode::<Value>(&frame).is_ok();
            let Ok(message) = codec.deserialize(frame) else {
                assert!(!whole, "{codec:?} at depth {depth}");
                continue;
            };
            let payload = message.payload().unwrap();
            assert_eq!(payload.codec(), Some(codec));
            assert_eq!(
                payload.prepare(codec).is_ok(),
                whole,
                "{codec:?} check at depth {depth}"
            );
            assert_eq!(payload.args().is_ok(), whole, "{codec:?} decode at depth {depth}");
        }
    }
}

#[test]
fn invalid_utf8_in_a_payload_is_handled_like_the_whole_message() {
    // Args ["\xff"]: MessagePack's decoder reads such a string as bytes; the others refuse it.
    let invalid = |codec: Codec, from: &[u8], to: &[u8]| {
        let frame = padded_call(codec, Value::Str("@".into()));
        let at = frame.windows(from.len()).position(|w| w == from).unwrap();
        [&frame[..at], to, &frame[at + from.len()..]].concat()
    };
    for (codec, frame, accepted) in [
        (Codec::MsgPack, invalid(Codec::MsgPack, b"\xa1@", b"\xa1\xff"), true),
        (Codec::Cbor, invalid(Codec::Cbor, b"\x61@", b"\x61\xff"), false),
        (Codec::Json, invalid(Codec::Json, b"\"@\"", b"\"\xff\""), false),
    ] {
        assert_eq!(codec.decode::<Value>(&frame).is_ok(), accepted, "{codec:?}");
        let message = codec.deserialize(frame).unwrap();
        let payload = message.payload().unwrap();
        assert_eq!(payload.codec(), Some(codec));
        assert_eq!(payload.prepare(codec).is_ok(), accepted, "{codec:?}");
        assert_eq!(payload.args().is_ok(), accepted, "{codec:?}");
        assert_eq!(codec.serialize(message.as_ref()).is_ok(), accepted, "{codec:?}");
    }
}

#[test]
fn json_payload_boundaries_preserve_whitespace_and_reject_bad_separators() {
    let frame = |fields: &str| format!(r#"[48,1,{{}},"{}",  {fields}  ]  "#, "p".repeat(ENCODED_MIN)).into_bytes();
    let fields = r#"[1,2] , {"key":3}"#;
    let message = Codec::Json.deserialize(frame(fields)).unwrap();
    let payload = message.payload().unwrap();
    let forwarded = Codec::Json.serialize(message.as_ref()).unwrap();
    assert!(forwarded.ends_with(format!(",{fields}  ]").as_bytes()));
    assert_eq!(payload.args().unwrap().unwrap().len(), 2);
    assert_eq!(payload.kwargs().unwrap().unwrap().len(), 1);

    for fields in ["[],", "[] {}", "[],,{}", "[],{},{}"] {
        let message = Codec::Json.deserialize(frame(fields)).unwrap();
        let payload = message.payload().unwrap();
        assert!(payload.prepare(Codec::Json).is_err(), "{fields}");
        assert!(payload.args().is_err(), "{fields}");
    }
}

#[test]
fn frames_missing_their_payload_are_refused() {
    let options = Value::Dict(HashMap::from([("pad".into(), pad())]));
    let msgpack = {
        // A CALL declaring five elements but ending after the procedure.
        let wire = Value::List(vec![
            Value::Int(48),
            Value::Int(1),
            options.clone(),
            Value::Str("p".into()),
        ]);
        let mut frame = Codec::MsgPack.encode(&wire).unwrap();
        frame[0] = 0x95;
        frame
    };
    let cbor = {
        let wire = Value::List(vec![
            Value::Int(48),
            Value::Int(1),
            options.clone(),
            Value::Str("p".into()),
        ]);
        let mut frame = Codec::Cbor.encode(&wire).unwrap();
        frame[0] = 0x85;
        frame
    };
    let json = {
        let wire = Value::List(vec![Value::Int(48), Value::Int(1), options, Value::Str("p".into())]);
        let mut frame = Codec::Json.encode(&wire).unwrap();
        frame.pop();
        frame.extend_from_slice(b", ]");
        frame
    };
    for (codec, frame) in [(Codec::MsgPack, msgpack), (Codec::Cbor, cbor), (Codec::Json, json)] {
        assert!(codec.decode::<Value>(&frame).is_err(), "{codec:?}");
        assert!(codec.deserialize(frame).is_err(), "{codec:?}");
    }
}

#[test]
fn short_frames_are_decoded_whole() {
    for codec in Codec::ALL {
        let payload = Payload::new(Some(vec![Value::Int(1)]), None);
        let message = codec.deserialize(codec.serialize(&call(payload)).unwrap()).unwrap();
        assert_eq!(message.payload().unwrap().codec(), None);
    }
}

#[test]
fn messages_without_a_payload_are_unchanged() {
    for codec in Codec::ALL {
        let frame = codec.serialize(&call(Payload::default())).unwrap();
        let message = codec.deserialize(frame.clone()).unwrap();
        assert_eq!(message.payload().unwrap().codec(), None);
        assert_eq!(codec.serialize(message.as_ref()).unwrap(), frame);
    }
}
