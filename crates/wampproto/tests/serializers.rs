use wampproto::messages::payload::Payload;
use wampproto::messages::types::Value;
use wampproto::serializers::{codec::Codec, serializer::Serializer};

fn encode(codec: Codec, values: &[Value]) -> Vec<u8> {
    match codec {
        #[cfg(feature = "json")]
        Codec::Json => serde_json::to_vec(values).unwrap(),
        #[cfg(feature = "msgpack")]
        Codec::MsgPack => rmp_serde::to_vec(values).unwrap(),
        #[cfg(feature = "cbor")]
        Codec::Cbor => cbor(values),
    }
}

#[test]
fn independently_encoded_messages_decode_and_reencode_in_every_format() {
    // Wire fixtures exercise dispatch and field ordering independently of constructors.
    let fixtures = [
        r#"[1,"realm",{"authid":"alice","authmethods":["ticket"],"authextra":{},"roles":{"caller":{}}}]"#,
        r#"[2,123,{"roles":{"broker":{}},"authid":"alice","authrole":"user"}]"#,
        r#"[3,{},"wamp.error.not_authorized"]"#,
        r#"[4,"ticket",{}]"#,
        r#"[5,"secret",{}]"#,
        r#"[6,{},"wamp.close.normal"]"#,
        r#"[8,48,1,{},"wamp.error.no_such_procedure"]"#,
        r#"[16,1,{},"topic"]"#,
        r#"[17,1,2]"#,
        r#"[32,1,{},"topic"]"#,
        r#"[33,1,2]"#,
        r#"[34,1,2]"#,
        r#"[35,1]"#,
        r#"[36,1,2,{}]"#,
        r#"[48,1,{},"procedure"]"#,
        r#"[49,1,{}]"#,
        r#"[50,1,{}]"#,
        r#"[64,1,{},"procedure"]"#,
        r#"[65,1,2]"#,
        r#"[66,1,2]"#,
        r#"[67,1]"#,
        r#"[68,1,2,{}]"#,
        r#"[69,1,{}]"#,
        r#"[70,1,{}]"#,
        r#"[16,9007199254740991,{"acknowledge":true},"topic",[null,true,-7,1.5,"hello",[1],{"nested":false}],{"key":"value"}]"#,
        r#"[48,1,{},"procedure",[] ,{"keyword":42}]"#,
        r#"[50,1,{},[42]]"#,
        r#"[8,48,1,{},"wamp.error.runtime_error",["failed"],{"code":42}]"#,
        r#"[36,1,2,{},[42],{"key":true}]"#,
        r#"[68,1,2,{},[42],{"key":true}]"#,
        r#"[70,1,{},[42],{"key":true}]"#,
    ];
    for fixture in fixtures {
        let values: Vec<Value> = serde_json::from_str(fixture).unwrap();
        for serializer in Codec::ALL {
            let wire = encode(serializer, &values);
            let message = serializer
                .deserialize(wire)
                .unwrap_or_else(|err| panic!("{serializer:?}: {fixture}: {err}"));
            assert!(!message.wire().spilled(), "{serializer:?}: {fixture}");
            assert_eq!(message.marshal().unwrap(), values, "{serializer:?}: {fixture}");
            let decoded = serializer
                .deserialize(serializer.serialize(message.as_ref()).unwrap())
                .unwrap();
            assert_eq!(decoded.marshal().unwrap(), values);
        }
    }
}

#[test]
fn invalid_messages_are_errors_in_every_format() {
    for fixture in [
        "[]",
        "[999]",
        r#"["48",1,{},"proc"]"#,
        "[48]",
        r#"[48,"bad",{},"proc"]"#,
        r#"[48,1,[],"proc"]"#,
        r#"[48,1,{},42]"#,
    ] {
        let values: Vec<Value> = serde_json::from_str(fixture).unwrap();
        for serializer in Codec::ALL {
            let wire = encode(serializer, &values);
            assert!(serializer.deserialize(wire).is_err(), "{serializer:?}: {fixture}");
        }
    }
    for serializer in Codec::ALL {
        assert!(serializer.deserialize(vec![]).is_err());
        assert!(serializer.deserialize(vec![0xff]).is_err());
    }
}

#[test]
fn invalid_payloads_are_errors_when_decoded_read_or_sent() {
    for fixture in [
        r#"[48,1,{},"proc",[],{},0]"#,
        r#"[48,1,{},"proc",{},{}]"#,
        r#"[48,1,{},"proc",[],[]]"#,
        r#"[48,1,{},"proc",7]"#,
    ] {
        let values: Vec<Value> = serde_json::from_str(fixture).unwrap();
        for serializer in Codec::ALL {
            let wire = encode(serializer, &values);
            let codec = serializer.codec();
            // A payload is read lazily, so the error may come from decoding or from the payload.
            let Ok(message) = serializer.deserialize(wire) else {
                continue;
            };
            let payload = message.payload().unwrap();
            assert!(payload.prepare(codec).is_err(), "{codec:?}: {fixture}");
            assert!(payload.args().is_err(), "{codec:?}: {fixture}");
            assert!(serializer.serialize(message.as_ref()).is_err(), "{codec:?}: {fixture}");
        }
    }
}

#[test]
fn known_wire_bytes_match_each_serializer() {
    for serializer in Codec::ALL {
        let expected = match serializer {
            #[cfg(feature = "json")]
            Codec::Json => b"[17,1,2]".to_vec(),
            #[cfg(feature = "msgpack")]
            Codec::MsgPack => vec![0x93, 17, 1, 2],
            #[cfg(feature = "cbor")]
            Codec::Cbor => vec![0x83, 17, 1, 2],
        };
        let message = serializer.deserialize(expected.clone()).unwrap();
        assert_eq!(serializer.serialize(message.as_ref()).unwrap(), expected);
    }
}

#[cfg(feature = "cbor")]
/// Bytes serde_cbor produced, which peers already decode: floats use the
/// shortest lossless width, as they do in Go and Python CBOR encoders.
#[test]
fn cbor_wire_bytes_are_unchanged() {
    use wampproto::messages::types::ByteArray;
    use wampproto::serializers::codec::Codec;
    for (value, expected) in [
        (Value::Null, "f6"),
        (Value::Int(24), "1818"),
        (Value::Int(-25), "3818"),
        (Value::Int(i64::MIN), "3b7fffffffffffffff"),
        (Value::UInt(u64::MAX), "1bffffffffffffffff"),
        (Value::Float(1.5), "f93e00"),
        (Value::Float(-0.0), "f98000"),
        (Value::Float(100000.0), "fa47c35000"),
        (Value::Float(0.1), "fb3fb999999999999a"),
        (Value::Float(f64::INFINITY), "f97c00"),
        (Value::Float(f64::NAN), "f97e00"),
        (Value::Str("héllo".into()), "6668c3a96c6c6f"),
        (Value::Bytes(ByteArray(vec![1, 2, 3])), "43010203"),
        (
            Value::List(vec![
                Value::Int(48),
                Value::Dict(Default::default()),
                Value::Str("proc".into()),
            ]),
            "831830a06470726f63",
        ),
    ] {
        assert_eq!(hex::encode(Codec::Cbor.encode(&value).unwrap()), expected, "{value:?}");
        let decoded: Value = Codec::Cbor.decode(&hex::decode(expected).unwrap()).unwrap();
        if !matches!(value, Value::Float(float) if float.is_nan()) {
            assert_eq!(decoded, value);
        }
    }
    // Input other encoders produce decodes as it did with serde_cbor.
    let list = |values: Vec<Value>| Value::List(values);
    for (wire, expected) in [
        // A self-describe tag around a message, and an epoch time tag.
        (
            "d9d9f7831101c11a5f5e1000",
            list(vec![Value::Int(17), Value::Int(1), Value::Int(1600000000)]),
        ),
        // Bignums keep their magnitude bytes: 2^64, and -1 - 2^64.
        (
            "c249010000000000000000",
            Value::Bytes(ByteArray(vec![1, 0, 0, 0, 0, 0, 0, 0, 0])),
        ),
        (
            "c349010000000000000000",
            Value::Bytes(ByteArray(vec![1, 0, 0, 0, 0, 0, 0, 0, 0])),
        ),
        ("9f0102ff", list(vec![Value::Int(1), Value::Int(2)])),
        ("fa3f000000", Value::Float(0.5)),
    ] {
        assert_eq!(
            Codec::Cbor.decode::<Value>(&hex::decode(wire).unwrap()).unwrap(),
            expected,
            "{wire}"
        );
    }
    // A complete value followed by more bytes is not one CBOR message.
    assert!(Codec::Cbor.decode::<Value>(&[0x01, 0x02]).is_err());
    // Nesting is limited as before.
    assert!(Codec::Cbor.decode::<Value>(&[0x81; 129]).is_err());
    assert!(
        Codec::Cbor
            .decode::<Value>(&[[0x81; 100].as_slice(), &[0x01]].concat())
            .is_ok()
    );
}

#[cfg(feature = "cbor")]
fn cbor(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::into_writer(values, &mut out).unwrap();
    out
}

#[test]
fn borrowed_wire_fields_encode_like_the_schema_layout() {
    use std::collections::HashMap;
    use wampproto::messages::{call::Call, error::Error, message::Message, result::Result_, schema, types::ByteArray};
    use wampproto::serializers::codec::Codec;

    // Single-key dicts keep HashMap order out of the byte comparison.
    let dict = || HashMap::from([("k".to_string(), Value::List(vec![Value::Int(-1), Value::Null]))]);
    let payloads = [
        (None, None),
        (Some(vec![]), None),
        (Some(vec![Value::Bytes(ByteArray(vec![1, 2]))]), None),
        (None, Some(dict())),
        (Some(vec![Value::Int(7)]), Some(dict())),
    ];
    let mut messages: Vec<Box<dyn Message>> = Vec::new();

    for (args, kwargs) in payloads {
        messages.push(Box::new(Call {
            request_id: 9,
            options: dict(),
            procedure: "p".into(),
            payload: Payload::new(args.clone(), kwargs.clone()),
        }));
        messages.push(Box::new(Error {
            message_type: Value::Int(48),
            request_id: 9,
            options: dict(),
            uri: "u".into(),
            payload: Payload::new(args.clone(), kwargs.clone()),
        }));
        messages.push(Box::new(Result_ {
            request_id: 9,
            details: dict(),
            payload: Payload::new(args, kwargs),
        }));
    }

    for message in messages {
        let wire = Value::List(message.marshal().unwrap());
        let code = schema::WireValue::integer(&message.message_type()).unwrap();
        let spec = schema::schema(code).unwrap();
        let Value::List(layout) = spec.marshal(&Value::Null, &spec.extract_fields(&wire)) else {
            unreachable!()
        };
        assert_eq!(wire, Value::List(layout.clone()));

        for codec in Codec::ALL.into_iter().filter(|c| c.is_binary()) {
            assert_eq!(
                codec.serialize(message.as_ref()).unwrap(),
                codec.encode(&layout).unwrap()
            );
        }
    }
}

#[test]
fn codec_ids_names_and_subprotocols_round_trip() {
    for codec in Codec::ALL {
        assert_eq!(Codec::from_id(codec.id()), Some(codec));
        assert_eq!(Codec::from_name(codec.name()), Some(codec));
        assert_eq!(Codec::from_subprotocol(codec.subprotocol()), Some(codec));
        assert_eq!(codec.subprotocol(), format!("wamp.2.{}", codec.name()));
    }
    for (id, name, enabled) in [
        (1, "json", cfg!(feature = "json")),
        (2, "msgpack", cfg!(feature = "msgpack")),
        (3, "cbor", cfg!(feature = "cbor")),
    ] {
        let codec = Codec::from_id(id);
        assert_eq!(codec.is_some(), enabled);
        assert_eq!(codec, Codec::from_name(name));
        assert_eq!(codec, Codec::from_subprotocol(&format!("wamp.2.{name}")));
        if let Some(codec) = codec {
            assert_eq!(codec.is_binary(), id != 1);
        }
    }
    assert_eq!(Codec::from_id(0), None);
    assert_eq!(Codec::from_name("bitcode"), None);
    assert_eq!(Codec::from_subprotocol("wamp.2.ubjson"), None);
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_header_strings_leave_the_payload_intact() {
    let options = std::collections::HashMap::from([("key", "value")]);
    let args = ["x".repeat(300)];
    for len in [31, 32, 255, 256, 65535, 65536] {
        let procedure = format!("é{}", "p".repeat(len - 2));
        let frame = rmp_serde::to_vec(&(48, 1, &options, &procedure, &args)).unwrap();
        let message = Codec::MsgPack.deserialize(frame.clone()).unwrap();
        assert_eq!(message.payload().unwrap().codec(), Some(Codec::MsgPack));
        assert_eq!(Codec::MsgPack.serialize(message.as_ref()).unwrap(), frame);
    }
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_rejects_malformed_procedure_fields_in_large_call_headers() {
    // Pad the options so even a truncated procedure reaches the header decoder.
    let options = std::collections::HashMap::from([("pad", "x".repeat(wampproto::serializers::frame::ENCODED_MIN))]);
    let mut prefix = rmp_serde::to_vec(&(48, 1, options, "")).unwrap();
    assert_eq!(prefix.pop(), Some(0xa0));

    let cases: &[&[u8]] = &[
        &[0xd9],             // Truncated str8 length
        &[0xda, 0],          // Truncated str16 length
        &[0xdb, 0, 0, 0],    // Truncated str32 length
        &[0xda, 1, 0, b'a'], // Truncated string
        &[0xa1, 0xff],       // Invalid UTF-8
        &[0xc4, 1, b'a'],    // Binary instead of a string
        &[0xa1, b'a', 0],    // Trailing data
    ];
    for &field in cases {
        let frame = [prefix.as_slice(), field].concat();
        assert!(Codec::MsgPack.deserialize(frame).is_err(), "{field:?}");
    }
}

#[test]
fn short_payload_messages_match_the_shared_parser() {
    use wampproto::{messages::schema::MAX_ID, serializers::helpers::to_message};

    fn compare(values: &[Value]) {
        for codec in Codec::ALL {
            let frame = encode(codec, values);
            let expected = to_message(codec.decode(&frame).unwrap()).and_then(|m| m.marshal());
            let actual = codec.deserialize(frame).and_then(|m| m.marshal());
            match (actual, expected) {
                (Ok(a), Ok(b)) => assert_eq!(a, b, "{codec:?}: {values:?}"),
                (Err(a), Err(b)) => assert!(a.message.ends_with(&b.message), "{codec:?}: {values:?}: {a}"),
                (a, b) => panic!("{codec:?}: {values:?}: {a:?} vs {b:?}"),
            }
        }
    }

    for fixture in [
        r#"[8,48,1,{},"wamp.error.test",[1],{"a":2}]"#,
        r#"[16,1,{},"topic",[1],{"a":2}]"#,
        r#"[36,1,2,{},[1],{"a":2}]"#,
        r#"[48,1,{},"proc",[1],{"a":2}]"#,
        r#"[68,1,2,{},[1],{"a":2}]"#,
        r#"[70,1,{},[1],{"a":2}]"#,
        r#"[50,1,{},[1],{"a":2}]"#,
    ] {
        let mut values: Vec<Value> = serde_json::from_str(fixture).unwrap();
        for end in 1..=values.len() {
            compare(&values[..end]);
        }
        for index in 1..values.len() {
            let original = values[index].clone();
            for field in [Value::Null, Value::Int(0), Value::Int(MAX_ID), Value::Int(MAX_ID + 1)] {
                values[index] = field;
                compare(&values);
            }
            values[index] = original;
        }
        values.push(Value::Null);
        compare(&values);
    }
}
