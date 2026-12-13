//! JSON.
use super::frame::{self, Check, Format, Header, Kind};
use crate::messages::{
    schema::WireValue,
    types::{Error, Value, decoding_json},
};
use serde::{
    Serialize,
    de::{self, DeserializeOwned, DeserializeSeed, Deserializer, SeqAccess, Visitor},
};
use std::fmt;

pub(crate) struct Json;

fn error(e: impl fmt::Display) -> Error {
    Error::new(e.to_string())
}

/// Writes binary values as WAMP does in JSON: a string of NUL followed by the bytes in base64.
struct BinaryFormatter;

impl serde_json::ser::Formatter for BinaryFormatter {
    fn write_byte_array<W: ?Sized + std::io::Write>(&mut self, writer: &mut W, value: &[u8]) -> std::io::Result<()> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        writer.write_all(b"\"\\u0000")?;
        writer.write_all(STANDARD.encode(value).as_bytes())?;
        writer.write_all(b"\"")
    }
}

impl Format for Json {
    fn encode<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), Error> {
        value
            .serialize(&mut serde_json::Serializer::with_formatter(out, BinaryFormatter))
            .map_err(error)
    }

    fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
        decoding_json(|| serde_json::from_slice(bytes).map_err(error))
    }

    /// The payload's elements are not counted: it runs from after the fields before it to the
    /// message's closing bracket.
    fn header(frame: &[u8]) -> Result<Option<Header>, Error> {
        decoding_json(|| {
            let mut pos = whitespace(frame, 0);

            if frame.get(pos) != Some(&b'[') {
                return Ok(None);
            }

            let mut values = Vec::new();
            let mut index = usize::MAX;
            pos += 1;

            while values.len() < index {
                pos = whitespace(frame, pos);
                let mut stream = serde_json::Deserializer::from_slice(&frame[pos..]).into_iter::<Value>();
                let Some(Ok(value)) = stream.next() else {
                    return Ok(None);
                };
                pos += stream.byte_offset();

                if values.is_empty() {
                    match WireValue::integer(&value).and_then(frame::payload_index) {
                        Some(i) => index = i,
                        None => return Ok(None),
                    }
                }

                values.push(value);
                pos = whitespace(frame, pos);

                match frame.get(pos) {
                    Some(b',') => pos += 1,
                    Some(b']') if values.len() == index && whitespace(frame, pos + 1) == frame.len() => {
                        return Ok(Some(Header {
                            values,
                            start: 0,
                            end: 0,
                            count: 0,
                        }));
                    }
                    _ => return Ok(None),
                }
            }

            // The payload runs to the message's closing bracket.
            let mut end = frame.len();

            while end > pos && matches!(frame[end - 1], b' ' | b'\t' | b'\n' | b'\r') {
                end -= 1;
            }

            let start = whitespace(frame, pos);

            // An empty payload after a comma is invalid: the full decoder reports it.
            if end <= start + 1 || frame[end - 1] != b']' {
                return Ok(None);
            }

            Ok(Some(Header {
                values,
                start,
                end: end - 1,
                count: 0,
            }))
        })
    }

    fn elements(bytes: &[u8], _: usize) -> Result<Vec<Value>, Error> {
        decoding_json(|| serde_json::from_slice(&wrap(bytes)).map_err(error))
    }

    fn check(bytes: &[u8], _: usize) -> Result<(), Error> {
        let wrapped = wrap(bytes);
        let mut decoder = serde_json::Deserializer::from_slice(&wrapped);
        Elements.deserialize(&mut decoder).map_err(error)?;
        decoder.end().map_err(error)
    }

    fn begin(out: &mut Vec<u8>, _: usize) -> Result<(), Error> {
        out.push(b'[');
        Ok(())
    }

    fn separate(out: &mut Vec<u8>) {
        out.push(b',');
    }

    fn finish(out: &mut Vec<u8>) {
        out.push(b']');
    }
}

fn wrap(bytes: &[u8]) -> Vec<u8> {
    let mut wrapped = Vec::with_capacity(bytes.len() + 2);
    wrapped.push(b'[');
    wrapped.extend_from_slice(bytes);
    wrapped.push(b']');
    wrapped
}

fn whitespace(frame: &[u8], mut pos: usize) -> usize {
    while matches!(frame.get(pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        pos += 1;
    }

    pos
}

/// The JSON payload, wrapped in brackets: args, then optional kwargs.
struct Elements;

impl<'de> DeserializeSeed<'de> for Elements {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Elements {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("payload elements")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<(), A::Error> {
        for kind in [Kind::List, Kind::Dict] {
            if sequence.next_element_seed(Check(kind))?.is_none() {
                return Ok(());
            }
        }

        match sequence.next_element_seed(Check(Kind::Any))? {
            Some(_) => Err(de::Error::custom("too many payload fields")),
            None => Ok(()),
        }
    }
}
