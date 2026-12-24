use super::frame::Format;
#[cfg(feature = "std")]
use super::frame::{self, Check, Header, Kind};
use crate::messages::types::{Error, Value};
use alloc::{string::ToString, vec::Vec};
use core::fmt;
#[cfg(feature = "std")]
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, DeserializeSeed, Visitor},
};
#[cfg(feature = "std")]
use std::io::Cursor;

#[cfg(not(feature = "std"))]
mod portable;

/// rmp_serde's nesting limit for a whole message. A payload element sits one level inside the
/// message array, so it is read with one level less.
const DEPTH: usize = 1024;

pub(crate) struct MsgPack;

fn error(e: impl fmt::Display) -> Error {
    Error::new(e.to_string())
}

// The borrowed decoder does not expose its position. deserialize_option reads just
// one marker, so even an incomplete trailing value is distinguishable from EOF.
#[cfg(feature = "std")]
fn at_end<'de>(decoder: impl Deserializer<'de, Error = rmp_serde::decode::Error>) -> bool {
    struct Marker;
    impl<'de> Visitor<'de> for Marker {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a MessagePack marker")
        }

        fn visit_none<E>(self) -> Result<(), E> {
            Ok(())
        }

        fn visit_some<D: Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
            Ok(())
        }
    }

    matches!(decoder.deserialize_option(Marker),
        Err(rmp_serde::decode::Error::InvalidMarkerRead(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof)
}

#[cfg(feature = "std")]
fn value(frame: &[u8], pos: &mut usize) -> Result<Value, Error> {
    let mut decoder = rmp_serde::Deserializer::new(Cursor::new(&frame[*pos..]));
    decoder.set_max_depth(DEPTH - 1);
    let value = Value::deserialize(&mut decoder).map_err(error)?;
    *pos += decoder.position() as usize;
    Ok(value)
}

#[cfg(feature = "std")]
impl Format for MsgPack {
    fn encode<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), Error> {
        rmp_serde::encode::write(out, value).map_err(error)
    }

    fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
        let mut decoder = rmp_serde::Deserializer::from_read_ref(bytes);
        let value = T::deserialize(&mut decoder).map_err(error)?;

        if !at_end(&mut decoder) {
            return Err(Error::new("trailing data after MessagePack value"));
        }

        Ok(value)
    }

    fn header(frame: &mut [u8]) -> Result<Option<Header>, Error> {
        let mut reader: &[u8] = frame;
        let Ok(len) = rmp::decode::read_array_len(&mut reader) else {
            return Ok(None);
        };
        // The borrowed deserializer hides its position. A slice reader lets us
        // locate the payload and reuse one decoder for all header fields.
        let mut decoder = rmp_serde::Deserializer::new(reader);
        decoder.set_max_depth(DEPTH - 1);
        let mut pos = frame.len() - reader.len();
        frame::binary_header(frame, len as usize, &mut pos, |frame, pos| {
            // Read topics and procedures directly without a temporary string buffer.
            let value = if let Ok((text, rest)) = rmp::decode::read_str_from_slice(*decoder.get_ref()) {
                *decoder.get_mut() = rest;
                Value::Str(text.into())
            } else {
                Value::deserialize(&mut decoder).map_err(error)?
            };
            *pos = frame.len() - decoder.get_ref().len();
            Ok(value)
        })
    }

    fn elements(bytes: &[u8], count: usize) -> Result<Vec<Value>, Error> {
        frame::binary_elements(bytes, count, value)
    }

    fn check(bytes: &[u8], count: usize) -> Result<(), Error> {
        let mut decoder = rmp_serde::Deserializer::from_read_ref(bytes);
        decoder.set_max_depth(DEPTH - 1);
        for &kind in Kind::payload(count)? {
            Check(kind).deserialize(&mut decoder).map_err(error)?;
        }

        if at_end(&mut decoder) {
            Ok(())
        } else {
            Err(Error::new("trailing data after message"))
        }
    }

    fn begin(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
        let len = u32::try_from(len).map_err(|_| Error::new("message too long"))?;
        rmp::encode::write_array_len(out, len).map(|_| ()).map_err(error)
    }
}

/// Keep `Int` and `UInt` apart, where the default encoding writes non-negative integers alike.
pub(crate) fn encode_preserving_integers(value: &Value) -> Result<Vec<u8>, Error> {
    fn write(out: &mut Vec<u8>, value: &Value, depth: usize) -> Result<(), Error> {
        if depth > 64 {
            return Err(Error::new("value nesting exceeds 64"));
        }

        match value {
            Value::Int(v) => rmp::encode::write_i64(out, *v).map_err(error)?,
            Value::UInt(v) => rmp::encode::write_u64(out, *v).map_err(error)?,
            Value::List(values) => {
                rmp::encode::write_array_len(
                    out,
                    u32::try_from(values.len()).map_err(|_| Error::new("array too large"))?,
                )
                .map_err(error)?;

                for value in values {
                    write(out, value, depth + 1)?;
                }
            }
            Value::Dict(values) => {
                rmp::encode::write_map_len(
                    out,
                    u32::try_from(values.len()).map_err(|_| Error::new("dictionary too large"))?,
                )
                .map_err(error)?;

                for (key, value) in values {
                    rmp::encode::write_str(out, key).map_err(error)?;
                    write(out, value, depth + 1)?;
                }
            }
            _ => MsgPack::encode(out, value)?,
        }

        Ok(())
    }

    let mut out = Vec::new();
    write(&mut out, value, 0)?;
    Ok(out)
}
