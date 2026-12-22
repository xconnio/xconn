use super::frame::{self, Check, Format, Header, Kind};
use crate::messages::types::{Error, Value};
use alloc::{string::ToString, vec::Vec};
use core::fmt;
use serde::{
    Deserialize, Serialize,
    de::DeserializeOwned,
    de::{DeserializeSeed, Deserializer},
};

/// serde_cbor's nesting limit for a whole message; ciborium's default is twice as deep. A payload
/// element sits one level inside the message array, so it is read with one level less.
const DEPTH: usize = 128;

pub(crate) struct Cbor;

fn error(e: impl fmt::Display) -> Error {
    Error::new(e.to_string())
}

fn value(frame: &[u8], pos: &mut usize) -> Result<Value, Error> {
    let mut reader = &frame[*pos..];
    let value = ciborium::de::from_reader_with_recursion_limit(&mut reader, DEPTH - 1).map_err(error)?;
    *pos = frame.len() - reader.len();
    Ok(value)
}

impl Format for Cbor {
    fn encode<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), Error> {
        ciborium::into_writer(value, out).map_err(error)
    }

    fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
        let mut reader = bytes;
        let value = ciborium::de::from_reader_with_recursion_limit(&mut reader, DEPTH).map_err(error)?;

        if !reader.is_empty() {
            return Err(Error::new("trailing data after CBOR value"));
        }

        Ok(value)
    }

    fn header(frame: &mut [u8]) -> Result<Option<Header>, Error> {
        let be = |n: usize| -> Option<usize> {
            let bytes = frame.get(1..1 + n)?;
            usize::try_from(bytes.iter().fold(0u64, |acc, b| (acc << 8) | u64::from(*b))).ok()
        };
        // Indefinite-length arrays are left to the full decoder.
        let (len, mut pos) = match frame.first() {
            Some(b @ 0x80..=0x97) => (Some(usize::from(b & 0x1f)), 1),
            Some(0x98) => (be(1), 2),
            Some(0x99) => (be(2), 3),
            Some(0x9a) => (be(4), 5),
            Some(0x9b) => (be(8), 9),
            _ => (None, 0),
        };
        let Some(len) = len else {
            return Ok(None);
        };
        frame::binary_header(frame, len, &mut pos, value)
    }

    fn elements(bytes: &[u8], count: usize) -> Result<Vec<Value>, Error> {
        frame::binary_elements(bytes, count, value)
    }

    fn check(bytes: &[u8], count: usize) -> Result<(), Error> {
        let mut reader = bytes;

        for &kind in Kind::payload(count)? {
            let checked: Checked =
                ciborium::de::from_reader_with_recursion_limit(&mut reader, DEPTH - 1).map_err(error)?;
            checked.expect(kind)?;
        }

        if reader.is_empty() {
            Ok(())
        } else {
            Err(Error::new("trailing data after message"))
        }
    }

    fn begin(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
        array_len(out, len);
        Ok(())
    }
}

fn array_len(out: &mut Vec<u8>, len: usize) {
    match len {
        0..=23 => out.push(0x80 | len as u8),
        24..=0xff => out.extend_from_slice(&[0x98, len as u8]),
        0x100..=0xffff => {
            out.push(0x99);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(0x9a);
            out.extend_from_slice(&(len as u32).to_be_bytes());
        }
        _ => {
            out.push(0x9b);
            out.extend_from_slice(&(len as u64).to_be_bytes());
        }
    }
}

/// One checked value, for decoders that only take a `Deserialize` type.
struct Checked(Kind);

impl Checked {
    fn expect(self, kind: Kind) -> Result<(), Error> {
        kind.mismatch::<serde::de::value::Error>(self.0)
            .map_err(|e| Error::new(e.to_string()))
    }
}

impl<'de> Deserialize<'de> for Checked {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Check(Kind::Any).deserialize(deserializer).map(Checked)
    }
}
