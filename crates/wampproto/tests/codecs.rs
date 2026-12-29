use wampproto::messages::types::{ByteArray, Value};
use wampproto::serializers::codec::Codec;

#[test]
fn codecs_preserve_wire_fields_without_message_normalization() {
    for fixture in [
        r#"[1,"realm",{"roles":{"subscriber":{}}}]"#,
        r#"[2,123,{"roles":{"broker":{}}}]"#,
        r#"[3,{},"wamp.error.not_authorized",["denied"],{"code":403}]"#,
        r#"[[42],{"color":"orange"}]"#,
    ] {
        let expected: Vec<Value> = serde_json::from_str(fixture).unwrap();
        for codec in Codec::ALL {
            let encoded = codec.encode(&expected).unwrap();
            assert_eq!(codec.decode::<Vec<Value>>(&encoded).unwrap(), expected);
        }
    }
}

#[test]
fn binary_codecs_preserve_bytes_unsigned_integers_and_float_types() {
    let expected = vec![
        Value::UInt(u64::MAX),
        Value::Float(1.0),
        Value::Bytes(ByteArray(vec![0, 255])),
    ];
    for codec in Codec::ALL.into_iter().filter(|c| c.is_binary()) {
        let payload = codec.encode(&expected).unwrap();
        assert_eq!(codec.decode::<Vec<Value>>(&payload).unwrap(), expected);
    }
}

#[cfg(feature = "json")]
#[test]
fn json_carries_bytes_as_nul_and_base64() {
    // The example in the WAMP spec's "Binary support in JSON".
    let bytes = Value::Bytes(ByteArray(hex::decode("10e3ff9053075c526f5fc06d4fe37cdb").unwrap()));
    let wire = br#"["\u0000EOP/kFMHXFJvX8BtT+N82w==","text"]"#;
    let values = vec![bytes, Value::Str("text".into())];
    assert_eq!(Codec::Json.encode(&values).unwrap(), wire);
    assert_eq!(Codec::Json.decode::<Vec<Value>>(wire).unwrap(), values);
    let unpadded = br#""\u0000AAEC/w""#;
    assert_eq!(
        Codec::Json.decode::<Value>(unpadded).unwrap(),
        Value::Bytes(ByteArray(vec![0, 1, 2, 255]))
    );

    // A NUL string that is not base64 stays a string, and so does any string in other formats.
    let text = Value::Str("\0not base64!".into());
    let encoded = Codec::Json.encode(&text).unwrap();
    assert_eq!(Codec::Json.decode::<Value>(&encoded).unwrap(), text);
}

#[cfg(feature = "json")]
#[test]
fn json_reads_nested_binary_keeps_other_strings_and_rejects_malformed_input() {
    use wampproto::HashMap;
    use wampproto::serializers::serializer::Serializer as _;
    let bytes = |b: &[u8]| Value::Bytes(ByteArray(b.to_vec()));
    let wire = br#"[["\u0000AQ==",[{"\u0000AQ==":"\u0000Ag=="}]],"","a\u0000AQ==",{"k":null}]"#;
    let values = vec![
        Value::List(vec![
            bytes(&[1]),
            Value::List(vec![Value::Dict(HashMap::from([("\0AQ==".into(), bytes(&[2]))]))]),
        ]),
        Value::Str(String::new()),
        Value::Str("a\0AQ==".into()),
        Value::Dict(HashMap::from([("k".into(), Value::Null)])),
    ];
    assert_eq!(Codec::Json.decode::<Vec<Value>>(wire).unwrap(), values);
    assert_eq!(
        Codec::Json
            .decode::<Vec<Value>>(&Codec::Json.encode(&values).unwrap())
            .unwrap(),
        values
    );

    // Whole messages, so the fields before the payload and the payload itself are read. A long
    // frame is read field by field, leaving its payload encoded.
    for pad in [0, 300] {
        let call = format!(
            r#"[48,1,{{"x":"\u0000AQ=="}},"com.example",["\u0000AAEC/w==",["\u0000"]],{{"k":{{"n":"\u0000Ag=="}},"pad":"{}"}}]"#,
            "a".repeat(pad)
        );
        let message = Codec::Json.deserialize(call.into_bytes()).unwrap().marshal().unwrap();
        assert_eq!(
            message,
            vec![
                Value::Int(48),
                Value::Int(1),
                Value::Dict(HashMap::from([("x".into(), bytes(&[1]))])),
                Value::Str("com.example".into()),
                Value::List(vec![bytes(&[0, 1, 2, 255]), Value::List(vec![bytes(&[])])]),
                Value::Dict(HashMap::from([
                    ("k".into(), Value::Dict(HashMap::from([("n".into(), bytes(&[2]))]))),
                    ("pad".into(), Value::Str("a".repeat(pad))),
                ])),
            ]
        );
    }

    for malformed in [
        &br#"["\u0000AQ==""#[..],
        br#"["\u0000AQ==",]"#,
        br#"{"\u0000AQ==":}"#,
        br#"["\u00"]"#,
        b"[\"\xff\"]",
        br#"[48,1,{},"com.example",["\u0000AQ=="],{}"#,
    ] {
        assert!(Codec::Json.decode::<Vec<Value>>(malformed).is_err(), "{malformed:?}");
        assert!(Codec::Json.deserialize(malformed.to_vec()).is_err(), "{malformed:?}");
    }
}

#[cfg(feature = "json")]
#[test]
fn json_writes_and_reads_rust_types_with_binary_fields() {
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    enum Variant {
        Unit,
        Newtype(ByteArray),
        Tuple(u16, ByteArray),
        Struct { data: ByteArray },
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Id(ByteArray);

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Record {
        name: String,
        some: Option<ByteArray>,
        none: Option<ByteArray>,
        id: Id,
        pair: (ByteArray, i8),
        variants: Vec<Variant>,
        value: Value,
    }

    let b = |v: &[u8]| ByteArray(v.to_vec());
    let record = Record {
        name: "\0AQ==".into(),
        some: Some(b(&[1])),
        none: None,
        id: Id(b(&[2])),
        pair: (b(&[3]), -1),
        variants: vec![
            Variant::Unit,
            Variant::Newtype(b(&[4])),
            Variant::Tuple(7, b(&[5])),
            Variant::Struct { data: b(&[6]) },
        ],
        value: Value::List(vec![Value::Bytes(b(&[7])), Value::Str("\0not base64!".into())]),
    };
    let wire = concat!(
        r#"{"name":"\u0000AQ==","some":"\u0000AQ==","none":null,"id":"\u0000Ag==","#,
        r#""pair":["\u0000Aw==",-1],"variants":["Unit",{"Newtype":"\u0000BA=="},"#,
        r#"{"Tuple":[7,"\u0000BQ=="]},{"Struct":{"data":"\u0000Bg=="}}],"#,
        r#""value":["\u0000Bw==","\u0000not base64!"]}"#
    );
    assert_eq!(String::from_utf8(Codec::Json.encode(&record).unwrap()).unwrap(), wire);
    // Only `Value` turns NUL strings back into bytes. A typed `ByteArray` reads the string's
    // own bytes, so it does not round-trip through JSON.
    let raw = |text: &str| ByteArray(text.as_bytes().to_vec());
    let expected = Record {
        some: Some(raw("\0AQ==")),
        id: Id(raw("\0Ag==")),
        pair: (raw("\0Aw=="), -1),
        variants: vec![
            Variant::Unit,
            Variant::Newtype(raw("\0BA==")),
            Variant::Tuple(7, raw("\0BQ==")),
            Variant::Struct { data: raw("\0Bg==") },
        ],
        ..record
    };
    assert_eq!(Codec::Json.decode::<Record>(wire.as_bytes()).unwrap(), expected);
}

#[cfg(feature = "json")]
#[test]
fn json_leaves_strings_of_other_types_alone() {
    #[derive(serde::Deserialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum Field {
        Text(String),
        Number(i32),
    }

    let value: serde_json::Value = Codec::Json.decode(br#"{"s":"\u0000AQ==","n":[1]}"#).unwrap();
    assert_eq!(value, serde_json::json!({"s": "\0AQ==", "n": [1]}));
    let field: Field = Codec::Json.decode(br#""\u0000AQ==""#).unwrap();
    assert_eq!(field, Field::Text("\0AQ==".into()));
    assert_eq!(Codec::Json.decode::<Field>(b"7").unwrap(), Field::Number(7));
}

#[cfg(feature = "json")]
#[test]
fn json_visitor_diagnostics_do_not_change_string_decoding() {
    use serde::de::{Deserialize, Deserializer, Error, Visitor};

    struct Text(String);
    impl<'de> Deserialize<'de> for Text {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Text;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a WAMP value")
                }
                fn visit_str<E: Error>(self, s: &str) -> Result<Text, E> {
                    Ok(Text(s.into()))
                }
            }
            d.deserialize_str(V)
        }
    }
    assert_eq!(Codec::Json.decode::<Text>(br#""\u0000AQ==""#).unwrap().0, "\0AQ==");
}

/// A visitor at the same path as `Value`'s, as in another crate named `wampproto`.
#[cfg(feature = "json")]
mod messages {
    pub mod types {
        pub struct ValueVisitor;

        impl serde::de::Visitor<'_> for ValueVisitor {
            type Value = String;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a WAMP value")
            }

            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<String, E> {
                Ok(s.into())
            }
        }
    }
}

#[cfg(feature = "json")]
#[test]
fn json_visitor_names_do_not_change_string_decoding() {
    struct Text(String);
    impl<'de> serde::Deserialize<'de> for Text {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_str(messages::types::ValueVisitor).map(Text)
        }
    }
    assert_eq!(Codec::Json.decode::<Text>(br#""\u0000AQ==""#).unwrap().0, "\0AQ==");
}

#[test]
fn binary_codecs_preserve_nul_prefixed_strings() {
    let text = Value::Str("\0AA==".into());
    for codec in Codec::ALL.into_iter().filter(|c| c.is_binary()) {
        let encoded = codec.encode(&text).unwrap();
        assert_eq!(codec.decode::<Value>(&encoded).unwrap(), text);
    }
}

#[test]
fn codecs_reject_truncated_and_trailing_data() {
    for codec in Codec::ALL {
        let valid = codec.encode(&[17, 1, 2]).unwrap();
        assert!(codec.decode::<Vec<Value>>(&valid[..valid.len() - 1]).is_err());
        let mut trailing = valid;
        trailing.push(0);
        assert!(codec.decode::<Vec<Value>>(&trailing).is_err());
    }
}

#[test]
fn binary_data_is_not_coerced_to_text_even_when_it_is_valid_utf8() {
    use wampproto::messages::types::{ByteArray, Value};
    use wampproto::serializers::codec::Codec;
    let values = vec![
        Value::Str("hello".into()),
        Value::Bytes(ByteArray(b"hello".to_vec())),
        Value::Bytes(ByteArray(Vec::new())),
        Value::Str(String::new()),
        Value::UInt(u64::MAX),
        Value::Int(-1),
    ];
    for codec in Codec::ALL.into_iter().filter(|c| c.is_binary()) {
        let encoded = codec.encode(&values).unwrap();
        let decoded: Vec<Value> = codec.decode(&encoded).unwrap();
        assert_eq!(decoded, values);
    }
}

#[cfg(feature = "json")]
#[test]
fn json_preserves_value_types() {
    let values: Vec<Value> = Codec::Json.decode(br#"[1,1.0,-1,"hello",null,true]"#).unwrap();
    assert_eq!(
        values,
        vec![
            Value::Int(1),
            Value::Float(1.0),
            Value::Int(-1),
            Value::Str("hello".into()),
            Value::Null,
            Value::Bool(true)
        ]
    );
}

#[cfg(feature = "msgpack")]
#[test]
fn language_profile_preserves_messagepack_signed_and_unsigned_integer_tags() {
    use wampproto::messages::types::UnsignedValue;
    let value = Value::List(vec![
        Value::Int(100),
        Value::UInt(100),
        Value::Dict(wampproto::HashMap::from([
            ("signed".into(), Value::Int(7)),
            ("unsigned".into(), Value::UInt(7)),
        ])),
    ]);
    let encoded = Codec::MsgPack.encode_preserving_integers(&value).unwrap();
    assert_eq!(encoded[0], 0x93);
    assert_eq!(encoded[1], 0xd3);
    assert_eq!(encoded[10], 0xcf);
    assert_eq!(Codec::MsgPack.decode::<UnsignedValue>(&encoded).unwrap().0, value);
    // The existing compact API and its default Rust integer convention remain available.
    let compact = Codec::MsgPack.encode(&Value::Int(100)).unwrap();
    assert_eq!(compact, vec![100]);
    assert_eq!(Codec::MsgPack.decode::<Value>(&compact).unwrap(), Value::Int(100));
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_rejects_every_trailing_marker_even_without_its_data() {
    for marker in 0..=u8::MAX {
        let bytes = [0x91, 1, marker];
        assert!(Codec::MsgPack.decode::<Vec<Value>>(&bytes).is_err(), "{marker:#x}");
    }
}

/// Values at each MessagePack width boundary, with binary data and nesting.
#[cfg(feature = "msgpack")]
fn msgpack_samples() -> Vec<Value> {
    let mut values = vec![Value::Null, Value::Bool(true), Value::Bool(false), Value::Float(-1.5)];
    let ints = [
        0,
        -1,
        -32,
        -33,
        -128,
        -129,
        -32768,
        -32769,
        i32::MIN.into(),
        i64::from(i32::MIN) - 1,
        i64::MIN,
    ];
    values.extend(ints.map(Value::Int));
    let uints = [
        0,
        127,
        128,
        255,
        256,
        65535,
        65536,
        u32::MAX.into(),
        u64::from(u32::MAX) + 1,
        u64::MAX,
    ];
    values.extend(uints.map(Value::UInt));
    for len in [0, 31, 32, 255, 256, 65536] {
        values.push(Value::Str("s".repeat(len)));
        values.push(Value::Bytes(ByteArray(vec![0xab; len])));
    }
    values.push(Value::Dict((0..20).map(|i| (i.to_string(), Value::Int(i))).collect()));
    values.push(Value::List(vec![Value::Dict(wampproto::HashMap::from([(
        "bytes".into(),
        Value::List(vec![Value::Bytes(ByteArray(vec![0, 255]))]),
    )]))]));
    values.push(Value::List(values.clone()));
    values
}

/// rmp_serde's reading of `bytes` as a whole message, refusing trailing data.
#[cfg(feature = "msgpack")]
fn rmp_decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    let mut decoder = rmp_serde::Deserializer::new(bytes);
    let value = T::deserialize(&mut decoder).ok()?;
    decoder.get_ref().is_empty().then_some(value)
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_writes_and_reads_what_rmp_serde_does() {
    for value in msgpack_samples() {
        let encoded = rmp_serde::to_vec(&value).unwrap();
        assert_eq!(Codec::MsgPack.encode(&value).unwrap(), encoded, "{value:?}");
        let expected: Value = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(Codec::MsgPack.decode::<Value>(&encoded).unwrap(), expected);
    }
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_writes_rust_types_as_rmp_serde_does() {
    use serde::{Serialize, Serializer};

    #[derive(Serialize)]
    enum Variant {
        Unit,
        Newtype(i8),
        Tuple(u16, bool),
        Struct { name: &'static str },
    }

    #[derive(Serialize)]
    struct Record {
        id: u32,
        missing: Option<String>,
        variants: Vec<Variant>,
        bytes: [u8; 3],
    }

    /// Filtered elements, a sequence or a map whose length is known only once written.
    struct Unsized(bool);

    impl Serialize for Unsized {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let evens = (0..40).filter(|i| i % 2 == 0);
            if self.0 {
                serializer.collect_map(evens.map(|i| (i, 'é')))
            } else {
                serializer.collect_seq(evens)
            }
        }
    }

    let record = Record {
        id: 70000,
        missing: None,
        variants: vec![
            Variant::Unit,
            Variant::Newtype(-5),
            Variant::Tuple(300, true),
            Variant::Struct { name: "x" },
        ],
        bytes: [1, 2, 3],
    };
    assert_eq!(
        Codec::MsgPack.encode(&record).unwrap(),
        rmp_serde::to_vec(&record).unwrap()
    );
    let unsized_values = [Unsized(false), Unsized(true)];
    assert_eq!(
        Codec::MsgPack.encode(&unsized_values).unwrap(),
        rmp_serde::to_vec(&unsized_values).unwrap()
    );
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_messages_with_binary_and_nested_payloads_match_rmp_serde() {
    use wampproto::messages::{call::Call, payload::Payload};
    use wampproto::serializers::serializer::Serializer;

    let nested = Value::List(vec![Value::Dict(wampproto::HashMap::from([(
        "bytes".into(),
        Value::List(vec![Value::Bytes(ByteArray(vec![1, 2]))]),
    )]))]);
    let args = vec![Value::Bytes(ByteArray(vec![7; 300])), nested.clone()];
    let kwargs = wampproto::HashMap::from([("nested".to_string(), nested)]);
    let call = Call {
        request_id: 1,
        options: wampproto::HashMap::new(),
        procedure: "example.echo".into(),
        payload: Payload::new(Some(args.clone()), Some(kwargs.clone())),
    };
    let options = wampproto::HashMap::<String, Value>::new();
    let frame = rmp_serde::to_vec(&(48, 1, options, "example.echo", &args, &kwargs)).unwrap();
    assert_eq!(Codec::MsgPack.serialize(&call).unwrap(), frame);

    // A frame this large keeps its payload encoded and reads it in place.
    let message = Codec::MsgPack.deserialize(frame.clone()).unwrap();
    let payload = message.payload().unwrap();
    assert_eq!(payload.codec(), Some(Codec::MsgPack));
    assert_eq!(payload.args().unwrap(), Some(args.as_slice()));
    assert_eq!(Codec::MsgPack.serialize(message.as_ref()).unwrap(), frame);
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_accepts_and_rejects_the_same_input_as_rmp_serde() {
    // Each marker, followed by too little data, enough data, or invalid UTF-8.
    let tails: [&[u8]; 6] = [&[], &[0], &[1, 0xff], &[0, 1, 0xa1], &[0; 4], &[0x7f; 9]];
    for marker in 0..=u8::MAX {
        for tail in tails {
            let bytes = [&[0x91, marker][..], tail].concat();
            assert_eq!(
                Codec::MsgPack.decode::<Vec<Value>>(&bytes).ok(),
                rmp_decode(&bytes),
                "{bytes:x?}"
            );
        }
    }
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_round_trips_128_bit_integers() {
    for value in [0, u64::MAX.into(), u128::from(u64::MAX) + 1, u128::MAX] {
        let encoded = Codec::MsgPack.encode(&value).unwrap();
        assert_eq!(Codec::MsgPack.decode::<u128>(&encoded).unwrap(), value);
    }
    for value in [
        i128::MIN,
        i128::from(i64::MIN) - 1,
        -1,
        0,
        i128::from(i64::MAX) + 1,
        i128::MAX,
    ] {
        let encoded = Codec::MsgPack.encode(&value).unwrap();
        assert_eq!(Codec::MsgPack.decode::<i128>(&encoded).unwrap(), value);
    }

    // Each marker, followed by too little data, 16 bytes, or a length and 16 bytes.
    let tails: [&[u8]; 4] = [&[], &[0x80; 8], &[0x80; 16], &[[16].as_slice(), &[0x80; 16]].concat()];
    for marker in 0..=u8::MAX {
        for tail in tails {
            let bytes = [&[marker][..], tail].concat();
            assert_eq!(
                Codec::MsgPack.decode::<i128>(&bytes).ok(),
                rmp_decode(&bytes),
                "{bytes:x?}"
            );
            assert_eq!(
                Codec::MsgPack.decode::<u128>(&bytes).ok(),
                rmp_decode(&bytes),
                "{bytes:x?}"
            );
        }
    }
}

#[cfg(feature = "msgpack")]
#[test]
fn msgpack_nesting_limit_matches_rmp_serde() {
    use wampproto::serializers::serializer::Serializer;

    // The limit is deeper than a debug build's default test stack.
    std::thread::Builder::new()
        .stack_size(256 << 20)
        .spawn(|| {
            // Padding keeps the CALL large enough to read its payload in place.
            let pad = "x".repeat(wampproto::serializers::frame::ENCODED_MIN);
            let options: wampproto::HashMap<_, _> = [("pad", pad)].into_iter().collect();
            let mut header = rmp_serde::to_vec(&(48, 1, options, "p")).unwrap();
            header[0] = 0x95;
            let mut accepted = Vec::new();
            for depth in 1020..1026 {
                let args = [vec![0x91; depth], vec![1]].concat();
                let whole = rmp_decode::<Vec<Value>>(&args).is_some();
                assert_eq!(
                    Codec::MsgPack.decode::<Vec<Value>>(&args).is_ok(),
                    whole,
                    "depth {depth}"
                );

                let frame = [header.as_slice(), &args].concat();
                let whole = rmp_decode::<Vec<Value>>(&frame).is_some();
                accepted.push(whole);
                let Ok(message) = Codec::MsgPack.deserialize(frame) else {
                    assert!(!whole, "message at depth {depth}");
                    continue;
                };
                let payload = message.payload().unwrap();
                assert_eq!(payload.codec(), Some(Codec::MsgPack));
                assert_eq!(payload.prepare(Codec::MsgPack).is_ok(), whole, "check at depth {depth}");
                assert_eq!(payload.args().is_ok(), whole, "payload at depth {depth}");
            }
            assert!(accepted.contains(&true) && accepted.contains(&false));
        })
        .unwrap()
        .join()
        .unwrap();
}
