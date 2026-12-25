use super::frame::{self, Check, Format, Header, Kind};
use crate::messages::{
    schema::WireValue,
    types::{Error, Value},
};
use alloc::{string::ToString, vec::Vec};
use binary::Binary;
use core::fmt;
use serde::{
    Serialize,
    de::{self, DeserializeOwned, DeserializeSeed, Deserializer, SeqAccess, Visitor},
};

mod binary;

pub(crate) struct Json;

fn error(e: impl fmt::Display) -> Error {
    Error::new(e.to_string())
}

impl Format for Json {
    fn encode<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), Error> {
        #[cfg(feature = "std")]
        return serde_json::to_writer(out, &Binary(value)).map_err(error);
        #[cfg(not(feature = "std"))]
        {
            out.extend(serde_json::to_vec(&Binary(value)).map_err(error)?);
            Ok(())
        }
    }

    fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
        serde_json::from_slice::<Binary<T>>(bytes)
            .map(|binary| binary.0)
            .map_err(error)
    }

    /// The payload's elements are not counted: it runs from after the fields before it to the
    /// message's closing bracket.
    fn header(frame: &mut [u8]) -> Result<Option<Header>, Error> {
        let mut pos = whitespace(frame, 0);

        if frame.get(pos) != Some(&b'[') {
            return Ok(None);
        }

        let mut values = Vec::new();
        let mut index = usize::MAX;
        pos += 1;

        while values.len() < index {
            pos = whitespace(frame, pos);
            let mut stream = serde_json::Deserializer::from_slice(&frame[pos..]).into_iter::<Binary<Value>>();
            let Some(Ok(Binary(value))) = stream.next() else {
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

        // Reuse the last byte of the consumed header and the closing bracket to
        // decode the payload as an array without copying it.
        frame[start - 1] = b'[';
        Ok(Some(Header {
            values,
            start: start - 1,
            end,
            count: 0,
        }))
    }

    fn elements(bytes: &[u8], _: usize) -> Result<Vec<Value>, Error> {
        Self::decode(bytes)
    }

    fn check(bytes: &[u8], _: usize) -> Result<(), Error> {
        let mut decoder = serde_json::Deserializer::from_slice(bytes);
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
