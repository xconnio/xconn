//! Decode short RPCs directly, without an intermediate message array.
use super::codec::Codec;
use crate::messages::{
    call::Call, invocation::Invocation, message::Message, payload::Payload, result::Result_, schema::MAX_ID,
    types::Value, yield_::Yield,
};
use serde::{
    Deserialize, Deserializer,
    de::{self, SeqAccess, Visitor},
};
use std::{collections::HashMap, fmt};

/// Recognize the usual array and code prefixes. Other encodings of the same
/// message (such as JSON with whitespace) still go through the shared parser.
pub(super) fn is_rpc(codec: Codec, frame: &[u8]) -> bool {
    match codec {
        #[cfg(feature = "msgpack")]
        Codec::MsgPack => matches!(frame, [0x93..=0x96, 48 | 50 | 68 | 70, ..]),
        #[cfg(feature = "cbor")]
        Codec::Cbor => matches!(frame, [0x83..=0x86, 0x18, 48 | 50 | 68 | 70, ..]),
        #[cfg(feature = "json")]
        Codec::Json => matches!(frame.get(..4), Some(b"[48," | b"[50," | b"[68," | b"[70,")),
    }
}

pub(super) struct Rpc(pub Box<dyn Message>);

impl<'de> Deserialize<'de> for Rpc {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        decoder.deserialize_seq(RpcVisitor)
    }
}

struct RpcVisitor;

impl<'de> Visitor<'de> for RpcVisitor {
    type Value = Rpc;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a WAMP RPC array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Rpc, A::Error> {
        let code = seq.next_element::<i64>()?;
        let request_id = id(&mut seq)?;
        let message: Box<dyn Message> = match code {
            Some(48) => {
                let options = dict(&mut seq)?;
                let Some(Value::Str(procedure)) = seq.next_element()? else {
                    return Err(de::Error::custom("invalid procedure"));
                };
                Box::new(Call {
                    request_id,
                    options,
                    procedure,
                    payload: payload(&mut seq)?,
                })
            }
            Some(50) => Box::new(Result_ {
                request_id,
                details: dict(&mut seq)?,
                payload: payload(&mut seq)?,
            }),
            Some(68) => Box::new(Invocation {
                request_id,
                registration_id: id(&mut seq)?,
                details: dict(&mut seq)?,
                payload: payload(&mut seq)?,
            }),
            Some(70) => Box::new(Yield {
                request_id,
                options: dict(&mut seq)?,
                payload: payload(&mut seq)?,
            }),
            _ => return Err(de::Error::custom("invalid RPC code")),
        };
        Ok(Rpc(message))
    }
}

fn id<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<i64, A::Error> {
    match seq.next_element()? {
        Some(Value::Int(id @ 1..=MAX_ID)) => Ok(id),
        _ => Err(de::Error::custom("invalid ID")),
    }
}

fn dict<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<HashMap<String, Value>, A::Error> {
    match seq.next_element()? {
        Some(Value::Dict(dict)) => Ok(dict),
        _ => Err(de::Error::custom("invalid dictionary")),
    }
}

fn payload<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<Payload, A::Error> {
    let args = match seq.next_element()? {
        None => return Ok(Payload::default()),
        Some(Value::List(args)) => args,
        _ => return Err(de::Error::custom("invalid args")),
    };
    let kwargs = match seq.next_element()? {
        None => None,
        Some(Value::Dict(kwargs)) if seq.next_element::<Value>()?.is_none() => Some(kwargs),
        _ => return Err(de::Error::custom("invalid kwargs")),
    };
    Ok(Payload::new(Some(args), kwargs))
}
