use crate::HashMap;
use alloc::{
    string::{String, ToString},
    vec::Vec,
};
use core::fmt;
use core::ops::{Deref, DerefMut};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(transparent)]
pub struct ByteArray(#[serde(with = "serde_bytes")] pub Vec<u8>);

impl Deref for ByteArray {
    type Target = Vec<u8>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for ByteArray {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(untagged)]
pub enum Value {
    Null,
    Int(i64),
    UInt(u64),
    Float(f64),
    Bool(bool),
    Str(String),
    List(Vec<Value>),
    Dict(HashMap<String, Value>),
    Bytes(ByteArray),
}

impl Value {
    /// Size of a retained value and its contents, excluding spare container capacity.
    #[cfg(feature = "router")]
    pub(crate) fn retained_size(&self) -> usize {
        size_of::<Self>()
            + match self {
                Self::Str(text) => text.len(),
                Self::Bytes(bytes) => bytes.len(),
                Self::List(items) => items.iter().map(Self::retained_size).sum(),
                Self::Dict(entries) => Self::dict_size(entries),
                _ => 0,
            }
    }

    #[cfg(feature = "router")]
    pub(crate) fn dict_size(entries: &HashMap<String, Value>) -> usize {
        entries
            .iter()
            .map(|(k, v)| size_of::<String>() + k.len() + v.retained_size())
            .sum()
    }

    /// Returns roughly how many bytes the value takes encoded.
    pub fn size_hint(&self) -> usize {
        match self {
            Value::Str(text) => 5 + text.len(),
            Value::Bytes(bytes) => 5 + bytes.0.len(),
            Value::List(items) => 5 + items.iter().map(Value::size_hint).sum::<usize>(),
            Value::Dict(entries) => {
                5 + entries
                    .iter()
                    .map(|(key, value)| 5 + key.len() + value.size_hint())
                    .sum::<usize>()
            }
            Value::Null | Value::Int(_) | Value::UInt(_) | Value::Float(_) | Value::Bool(_) => 9,
        }
    }
}

// Match the deserializer's actual value kind. Untagged enum trial decoding can
// coerce valid-UTF-8 MessagePack bytes into strings and formats large errors for
// every unsuccessful variant; neither behavior belongs at the value boundary.
impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_value(deserializer, false)
    }
}

/// A language adapter can preserve unsigned wire integers without changing Rust's default Value convention.
pub struct UnsignedValue(pub Value);

impl<'de> Deserialize<'de> for UnsignedValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_value(deserializer, true).map(Self)
    }
}

struct ValueSeed {
    preserve_unsigned: bool,
}

impl<'de> serde::de::DeserializeSeed<'de> for ValueSeed {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserialize_value(deserializer, self.preserve_unsigned)
    }
}

/// The newtype name `Value` reads itself through. The JSON codec recognizes `Value` by it, as the
/// one type that reads WAMP's binary strings as bytes; other formats pass the newtype through.
pub(crate) const VALUE_TOKEN: &str = "$wampproto::private::Value";

fn deserialize_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
    preserve_unsigned: bool,
) -> Result<Value, D::Error> {
    struct ValueVisitor {
        preserve_unsigned: bool,
        /// Whether the value may still arrive inside the `VALUE_TOKEN` newtype.
        token: bool,
    }

    impl<'de> serde::de::Visitor<'de> for ValueVisitor {
        type Value = Value;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a WAMP value")
        }

        // Only the token's own newtype: a newtype in the data, such as a MessagePack extension
        // type, is refused.
        fn visit_newtype_struct<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
            if !self.token {
                let unexpected = serde::de::Unexpected::NewtypeStruct;
                return Err(serde::de::Error::invalid_type(unexpected, &self));
            }
            deserializer.deserialize_any(ValueVisitor { token: false, ..self })
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Value, E> {
            Ok(Value::Null)
        }

        fn visit_none<E: serde::de::Error>(self) -> Result<Value, E> {
            Ok(Value::Null)
        }

        fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Value, E> {
            Ok(Value::Bool(value))
        }

        fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Value, E> {
            Ok(Value::Int(value))
        }

        fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Value, E> {
            if self.preserve_unsigned {
                Ok(Value::UInt(value))
            } else {
                Ok(i64::try_from(value).map(Value::Int).unwrap_or(Value::UInt(value)))
            }
        }

        fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Value, E> {
            Ok(Value::Float(value))
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
            Ok(Value::Str(value.into()))
        }

        fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Value, E> {
            Ok(Value::Str(value))
        }

        fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Value, E> {
            Ok(Value::Bytes(ByteArray(value.into())))
        }

        // CBOR bignums (tags 2 and 3) arrive as 128-bit integers. Keep their
        // big-endian magnitude as bytes, as the CBOR decoder always has; a
        // negative bignum -1 - n carries n.
        fn visit_u128<E: serde::de::Error>(self, value: u128) -> Result<Value, E> {
            let bytes = value.to_be_bytes();
            let start = bytes.iter().position(|byte| *byte != 0).unwrap_or(bytes.len());
            Ok(Value::Bytes(ByteArray(bytes[start..].to_vec())))
        }

        fn visit_i128<E: serde::de::Error>(self, value: i128) -> Result<Value, E> {
            self.visit_u128(if value < 0 { !value } else { value } as u128)
        }

        // A CBOR tag arrives as an enum around the tagged value; drop the tag.
        fn visit_enum<A: serde::de::EnumAccess<'de>>(self, data: A) -> Result<Value, A::Error> {
            use serde::de::VariantAccess;
            let (_, value): (serde::de::IgnoredAny, _) = data.variant()?;
            value.newtype_variant_seed(ValueSeed {
                preserve_unsigned: self.preserve_unsigned,
            })
        }

        fn visit_byte_buf<E: serde::de::Error>(self, value: Vec<u8>) -> Result<Value, E> {
            Ok(Value::Bytes(ByteArray(value)))
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut sequence: A) -> Result<Value, A::Error> {
            let mut values = Vec::with_capacity(sequence.size_hint().unwrap_or(0).min(4096));

            while let Some(value) = sequence.next_element_seed(ValueSeed {
                preserve_unsigned: self.preserve_unsigned,
            })? {
                values.push(value);
            }

            Ok(Value::List(values))
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
            let mut values = HashMap::with_capacity(map.size_hint().unwrap_or(0).min(4096));

            while let Some(key) = map.next_key::<String>()? {
                let value = map.next_value_seed(ValueSeed {
                    preserve_unsigned: self.preserve_unsigned,
                })?;
                values.insert(key, value);
            }

            Ok(Value::Dict(values))
        }
    }

    let visitor = ValueVisitor {
        preserve_unsigned,
        token: true,
    };
    deserializer.deserialize_newtype_struct(VALUE_TOKEN, visitor)
}

impl Value {
    pub fn str<S: Into<String>>(s: S) -> Self {
        Value::Str(s.into())
    }

    pub fn int<N: Into<i64>>(n: N) -> Self {
        Value::Int(n.into())
    }

    pub fn float<N: Into<f64>>(n: N) -> Self {
        Value::Float(n.into())
    }

    pub fn bool(b: bool) -> Self {
        Value::Bool(b)
    }

    pub fn list<A: Into<Vec<Value>>>(a: A) -> Self {
        Value::List(a.into())
    }

    pub fn dict(o: HashMap<String, Value>) -> Self {
        Value::Dict(o)
    }
}

impl From<i64> for Value {
    fn from(val: i64) -> Self {
        Value::Int(val)
    }
}

impl From<f64> for Value {
    fn from(val: f64) -> Self {
        Value::Float(val)
    }
}

impl From<bool> for Value {
    fn from(val: bool) -> Self {
        Value::Bool(val)
    }
}

impl From<&str> for Value {
    fn from(val: &str) -> Self {
        Value::Str(val.to_string())
    }
}

impl From<String> for Value {
    fn from(val: String) -> Self {
        Value::Str(val)
    }
}

impl From<&[u8]> for Value {
    fn from(val: &[u8]) -> Self {
        Value::Bytes(ByteArray(val.to_vec()))
    }
}

impl<const N: usize> From<[u8; N]> for Value {
    fn from(val: [u8; N]) -> Self {
        Value::Bytes(ByteArray(val.to_vec()))
    }
}

impl From<Vec<u8>> for Value {
    fn from(val: Vec<u8>) -> Self {
        Value::Bytes(ByteArray(val.to_vec()))
    }
}

impl From<ByteArray> for Value {
    fn from(val: ByteArray) -> Self {
        Value::Bytes(val)
    }
}

#[derive(Clone, Debug)]
pub struct Error {
    pub message: String,
    /// The ABORT reason when this error refuses a session; `wamp.error.authentication_failed` if None.
    pub reason: Option<String>,
}

impl Error {
    pub fn new<T: Into<String>>(msg: T) -> Self {
        Error {
            message: msg.into(),
            reason: None,
        }
    }

    pub fn with_reason(reason: impl Into<String>, msg: impl Into<String>) -> Self {
        Error {
            message: msg.into(),
            reason: Some(reason.into()),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MyError: {}", self.message)
    }
}

impl core::error::Error for Error {}
