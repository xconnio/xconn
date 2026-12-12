//! The WAMP serializers: their ids, names and subprotocols, value encoding
//! shared with language bindings, and the message serializer for each.

use serde::{Serialize, de::DeserializeOwned};

use crate::messages::message::Message;
use crate::messages::types::Error;
use crate::serializers::helpers::to_message;
use crate::serializers::serializer::Serializer;

/// Discriminants are the serializer IDs of the RawSocket handshake and of `x_payload_serializer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Codec {
    Json = 1,
    MsgPack = 2,
    Cbor = 3,
}

impl Codec {
    pub const ALL: [Codec; 3] = [Codec::Json, Codec::Cbor, Codec::MsgPack];

    pub fn id(self) -> u8 {
        self as u8
    }

    pub fn from_id(id: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|codec| codec.id() == id)
    }

    /// `json`, `msgpack` or `cbor`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::MsgPack => "msgpack",
            Self::Cbor => "cbor",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|codec| codec.name() == name)
    }

    /// The WebSocket subprotocol, such as `wamp.2.json`.
    pub fn subprotocol(self) -> &'static str {
        match self {
            Self::Json => "wamp.2.json",
            Self::MsgPack => "wamp.2.msgpack",
            Self::Cbor => "wamp.2.cbor",
        }
    }

    pub fn from_subprotocol(subprotocol: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|codec| codec.subprotocol() == subprotocol)
    }

    pub fn is_binary(self) -> bool {
        self != Self::Json
    }
}

impl Serializer for Codec {
    fn codec(&self) -> Codec {
        *self
    }

    fn serialize(&self, message: &dyn Message) -> Result<Vec<u8>, Error> {
        let fields = message.wire();

        if *self == Self::Json && fields.iter().any(|field| field.contains_binary()) {
            return Err(Error::new("JSON does not support binary values"));
        }

        self.encode(&fields)
            .map_err(|_| Error::new(format!("failed to serialize message {:?}", message.message_type())))
    }

    fn deserialize(&self, payload: Vec<u8>) -> Result<Box<dyn Message>, Error> {
        let fields = self
            .decode(&payload)
            .map_err(|e| Error::new(format!("failed to deserialize message {e}")))?;
        to_message(fields)
    }
}

impl Codec {
    pub fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>, Error> {
        match self {
            Self::Json => serde_json::to_vec(value).map_err(|e| Error::new(e.to_string())),
            Self::MsgPack => rmp_serde::to_vec(value).map_err(|e| Error::new(e.to_string())),
            Self::Cbor => {
                let mut out = Vec::new();
                ciborium::into_writer(value, &mut out).map_err(|e| Error::new(e.to_string()))?;
                Ok(out)
            }
        }
    }

    pub fn decode<T: DeserializeOwned>(self, payload: &[u8]) -> Result<T, Error> {
        match self {
            Self::Json => serde_json::from_slice(payload).map_err(|e| Error::new(e.to_string())),
            Self::MsgPack => {
                let mut decoder = rmp_serde::Deserializer::new(std::io::Cursor::new(payload));
                let value = T::deserialize(&mut decoder).map_err(|e| Error::new(e.to_string()))?;

                if decoder.position() != payload.len() as u64 {
                    return Err(Error::new("trailing data after MessagePack value"));
                }

                Ok(value)
            }
            Self::Cbor => {
                let mut reader = payload;
                // serde_cbor's nesting limit; ciborium's default is twice as deep.
                let value = ciborium::de::from_reader_with_recursion_limit(&mut reader, 128)
                    .map_err(|e| Error::new(e.to_string()))?;

                if !reader.is_empty() {
                    return Err(Error::new("trailing data after CBOR value"));
                }

                Ok(value)
            }
        }
    }
}

impl Codec {
    /// Preserve host signed/unsigned integer types where MessagePack has distinct tags.
    /// Other formats retain their normal encoding. Default compact encoding is unchanged.
    pub fn encode_preserving_integers(self, value: &crate::messages::types::Value) -> Result<Vec<u8>, Error> {
        if !matches!(self, Self::MsgPack) {
            return self.encode(value);
        }

        use crate::messages::types::Value;

        fn write(out: &mut Vec<u8>, value: &Value, depth: usize) -> Result<(), Error> {
            if depth > 64 {
                return Err(Error::new("value nesting exceeds 64"));
            }

            match value {
                Value::Int(v) => rmp::encode::write_i64(out, *v).map_err(|e| Error::new(e.to_string()))?,
                Value::UInt(v) => rmp::encode::write_u64(out, *v).map_err(|e| Error::new(e.to_string()))?,
                Value::List(values) => {
                    rmp::encode::write_array_len(
                        out,
                        u32::try_from(values.len()).map_err(|_| Error::new("array too large"))?,
                    )
                    .map_err(|e| Error::new(e.to_string()))?;

                    for value in values {
                        write(out, value, depth + 1)?;
                    }
                }
                Value::Dict(values) => {
                    rmp::encode::write_map_len(
                        out,
                        u32::try_from(values.len()).map_err(|_| Error::new("dictionary too large"))?,
                    )
                    .map_err(|e| Error::new(e.to_string()))?;

                    for (key, value) in values {
                        rmp::encode::write_str(out, key).map_err(|e| Error::new(e.to_string()))?;
                        write(out, value, depth + 1)?;
                    }
                }
                _ => out.extend(Codec::MsgPack.encode(value)?),
            }

            Ok(())
        }

        let mut out = Vec::new();
        write(&mut out, value, 0)?;
        Ok(out)
    }
}
