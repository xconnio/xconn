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
        Value::Dict(std::collections::HashMap::from([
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
