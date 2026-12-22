//! Decode short payload messages directly, without an intermediate message array.
use super::codec::Codec;
use crate::HashMap;
use crate::messages::{
    call::Call, error::Error as ProtocolError, event::Event, invocation::Invocation, message::Message,
    payload::Payload, publish::Publish, result::Result_, schema::MAX_ID, types::Value, yield_::Yield,
};
use alloc::{boxed::Box, string::String};
use core::fmt;
use serde::{
    Deserialize, Deserializer,
    de::{self, SeqAccess, Visitor},
};

/// Recognize the usual array and code prefixes. Other encodings of the same
/// message (such as JSON with whitespace) still go through the shared parser.
pub(super) fn has_payload_prefix(codec: Codec, frame: &[u8]) -> bool {
    match codec {
        #[cfg(feature = "msgpack")]
        Codec::MsgPack => matches!(frame, [0x93..=0x97, 8 | 16 | 36 | 48 | 50 | 68 | 70, ..]),
        #[cfg(feature = "cbor")]
        Codec::Cbor => matches!(
            frame,
            [0x85..=0x87, 8, ..] | [0x84..=0x86, 16, ..] | [0x83..=0x86, 0x18, 36 | 48 | 50 | 68 | 70, ..]
        ),
        #[cfg(feature = "json")]
        Codec::Json => {
            frame.starts_with(b"[8,")
                || matches!(
                    frame.get(..4),
                    Some(b"[16," | b"[36," | b"[48," | b"[50," | b"[68," | b"[70,")
                )
        }
    }
}

pub(super) struct ShortMessage(pub Box<dyn Message>);

impl<'de> Deserialize<'de> for ShortMessage {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        decoder.deserialize_seq(ShortMessageVisitor)
    }
}

struct ShortMessageVisitor;

impl<'de> Visitor<'de> for ShortMessageVisitor {
    type Value = ShortMessage;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a WAMP message array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<ShortMessage, A::Error> {
        let code = seq.next_element::<i64>()?;
        if code == Some(8) {
            let Some(message_type @ Value::Int(_)) = seq.next_element()? else {
                return Err(de::Error::custom("invalid request type"));
            };
            return Ok(ShortMessage(Box::new(ProtocolError {
                message_type,
                request_id: id(&mut seq)?,
                options: dict(&mut seq)?,
                uri: string(&mut seq)?,
                payload: payload(&mut seq)?,
            })));
        }
        let request_id = id(&mut seq)?;
        let message: Box<dyn Message> = match code {
            Some(16) => Box::new(Publish {
                request_id,
                options: dict(&mut seq)?,
                topic: string(&mut seq)?,
                payload: payload(&mut seq)?,
            }),
            Some(36) => Box::new(Event {
                subscription_id: request_id,
                publication_id: id(&mut seq)?,
                details: dict(&mut seq)?,
                payload: payload(&mut seq)?,
            }),
            Some(48) => Box::new(Call {
                request_id,
                options: dict(&mut seq)?,
                procedure: string(&mut seq)?,
                payload: payload(&mut seq)?,
            }),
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
            _ => return Err(de::Error::custom("invalid message code")),
        };
        Ok(ShortMessage(message))
    }
}

#[inline(always)]
fn id<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<i64, A::Error> {
    match seq.next_element()? {
        Some(Value::Int(id @ 1..=MAX_ID)) => Ok(id),
        _ => Err(de::Error::custom("invalid ID")),
    }
}

#[inline(always)]
fn string<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<String, A::Error> {
    match seq.next_element()? {
        Some(Value::Str(value)) => Ok(value),
        _ => Err(de::Error::custom("invalid string")),
    }
}

#[inline(always)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_frames_decode_without_falling_back_to_the_shared_parser() {
        for fixture in [
            r#"[8,48,1,{},"wamp.error.test",[1],{"key":2}]"#,
            r#"[16,1,{},"topic",[1],{"key":2}]"#,
            r#"[36,1,2,{},[1],{"key":2}]"#,
        ] {
            let values: Vec<Value> = serde_json::from_str(fixture).unwrap();
            for codec in Codec::ALL {
                for len in values.len() - 2..=values.len() {
                    let fields = &values[..len];
                    let frame = codec.encode(&fields).unwrap();
                    assert!(has_payload_prefix(codec, &frame), "{codec:?}: {fields:?}");
                    let ShortMessage(message) = codec.decode(&frame).unwrap();
                    assert_eq!(message.marshal().unwrap(), fields);
                }
            }
        }
    }
}
