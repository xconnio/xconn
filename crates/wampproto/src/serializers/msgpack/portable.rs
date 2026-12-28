//! MessagePack without std: a serde layer on rmp that writes and reads what rmp_serde does.
use super::{DEPTH, MsgPack, error};
use crate::messages::types::{Error, Value};
use crate::serializers::frame::{self, Check, Format, Header, Kind};
use alloc::vec::Vec;
use core::fmt::Display;
use rmp::{Marker, encode};
use serde::de::{self, DeserializeOwned, DeserializeSeed, Error as _, Visitor, value::SeqDeserializer};
use serde::ser::{self, Serialize};
use serde::{Deserialize, de::value::Error as SerdeError};

fn fail(message: impl Display) -> SerdeError {
    SerdeError::custom(message)
}

fn value(frame: &[u8], pos: &mut usize) -> Result<Value, Error> {
    let mut decoder = Decoder::new(&frame[*pos..], DEPTH - 1);
    let value = Value::deserialize(&mut decoder).map_err(error)?;
    *pos = frame.len() - decoder.input.len();
    Ok(value)
}

impl Format for MsgPack {
    fn encode<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), Error> {
        value.serialize(&mut Encoder { out }).map_err(error)
    }

    fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
        let mut decoder = Decoder::new(bytes, DEPTH);
        let value = T::deserialize(&mut decoder).map_err(error)?;

        if !decoder.input.is_empty() {
            return Err(Error::new("trailing data after MessagePack value"));
        }

        Ok(value)
    }

    fn header(frame: &mut [u8]) -> Result<Option<Header>, Error> {
        let mut reader: &[u8] = frame;
        let Ok(len) = rmp::decode::read_array_len(&mut reader) else {
            return Ok(None);
        };
        let mut pos = frame.len() - reader.len();
        frame::binary_header(frame, len as usize, &mut pos, value)
    }

    fn elements(bytes: &[u8], count: usize) -> Result<Vec<Value>, Error> {
        frame::binary_elements(bytes, count, value)
    }

    fn check(bytes: &[u8], count: usize) -> Result<(), Error> {
        let mut decoder = Decoder::new(bytes, DEPTH - 1);
        for &kind in Kind::payload(count)? {
            Check(kind).deserialize(&mut decoder).map_err(error)?;
        }

        if decoder.input.is_empty() {
            Ok(())
        } else {
            Err(Error::new("trailing data after message"))
        }
    }

    fn begin(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
        let len = u32::try_from(len).map_err(|_| Error::new("message too long"))?;
        encode::write_array_len(out, len).map(|_| ()).map_err(error)
    }
}

/// Reads one value from the front of `input`, as rmp_serde's slice decoder does.
struct Decoder<'de> {
    input: &'de [u8],
    /// Arrays and maps that may still open; reaching zero fails like rmp_serde's depth limit.
    depth: usize,
}

impl<'de> Decoder<'de> {
    fn new(input: &'de [u8], depth: usize) -> Self {
        Self { input, depth }
    }

    fn take(&mut self, len: usize) -> Result<&'de [u8], SerdeError> {
        if len > self.input.len() {
            return Err(fail("unexpected end of MessagePack data"));
        }
        let (taken, rest) = self.input.split_at(len);
        self.input = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], SerdeError> {
        let mut bytes = [0; N];
        bytes.copy_from_slice(self.take(N)?);
        Ok(bytes)
    }

    /// A big-endian length of `size` bytes.
    fn len(&mut self, size: usize) -> Result<usize, SerdeError> {
        Ok(self.take(size)?.iter().fold(0, |len, &b| (len << 8) | usize::from(b)))
    }

    fn marker(&mut self) -> Result<Marker, SerdeError> {
        self.take(1).map(|b| Marker::from_u8(b[0]))
    }

    fn peek(&self) -> Option<Marker> {
        self.input.first().map(|&b| Marker::from_u8(b))
    }

    fn nested<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T, SerdeError>) -> Result<T, SerdeError> {
        self.depth -= 1;
        if self.depth == 0 {
            return Err(fail("depth limit exceeded"));
        }
        let result = read(self);
        self.depth += 1;
        result
    }

    fn any<V: Visitor<'de>>(&mut self, visitor: V, allow_bytes: bool) -> Result<V::Value, SerdeError> {
        match self.marker()? {
            Marker::Null => visitor.visit_unit(),
            Marker::True => visitor.visit_bool(true),
            Marker::False => visitor.visit_bool(false),
            Marker::FixPos(v) => visitor.visit_u8(v),
            Marker::FixNeg(v) => visitor.visit_i8(v),
            Marker::U8 => visitor.visit_u8(self.array::<1>()?[0]),
            Marker::U16 => visitor.visit_u16(u16::from_be_bytes(self.array()?)),
            Marker::U32 => visitor.visit_u32(u32::from_be_bytes(self.array()?)),
            Marker::U64 => visitor.visit_u64(u64::from_be_bytes(self.array()?)),
            Marker::I8 => visitor.visit_i8(i8::from_be_bytes(self.array()?)),
            Marker::I16 => visitor.visit_i16(i16::from_be_bytes(self.array()?)),
            Marker::I32 => visitor.visit_i32(i32::from_be_bytes(self.array()?)),
            Marker::I64 => visitor.visit_i64(i64::from_be_bytes(self.array()?)),
            Marker::F32 => visitor.visit_f32(f32::from_be_bytes(self.array()?)),
            Marker::F64 => visitor.visit_f64(f64::from_be_bytes(self.array()?)),
            Marker::FixStr(len) => self.str(usize::from(len), visitor),
            Marker::Str8 => self.len(1).and_then(|len| self.str(len, visitor)),
            Marker::Str16 => self.len(2).and_then(|len| self.str(len, visitor)),
            Marker::Str32 => self.len(4).and_then(|len| self.str(len, visitor)),
            Marker::Bin8 => self.len(1).and_then(|len| self.bin(len, visitor, allow_bytes)),
            Marker::Bin16 => self.len(2).and_then(|len| self.bin(len, visitor, allow_bytes)),
            Marker::Bin32 => self.len(4).and_then(|len| self.bin(len, visitor, allow_bytes)),
            Marker::FixArray(len) => self.seq(usize::from(len), visitor),
            Marker::Array16 => self.len(2).and_then(|len| self.seq(len, visitor)),
            Marker::Array32 => self.len(4).and_then(|len| self.seq(len, visitor)),
            Marker::FixMap(len) => self.map(usize::from(len), visitor),
            Marker::Map16 => self.len(2).and_then(|len| self.map(len, visitor)),
            Marker::Map32 => self.len(4).and_then(|len| self.map(len, visitor)),
            // WAMP values have no extension types; rmp_serde's are refused by every WAMP visitor.
            _ => Err(fail("unsupported MessagePack type")),
        }
    }

    /// A 128-bit integer from any integer, or from the 16 bytes the encoder writes, as rmp_serde
    /// reads it.
    fn int128(&mut self) -> Result<i128, SerdeError> {
        Ok(match self.marker()? {
            Marker::FixPos(v) => v.into(),
            Marker::FixNeg(v) => v.into(),
            Marker::U8 => self.array::<1>()?[0].into(),
            Marker::U16 => u16::from_be_bytes(self.array()?).into(),
            Marker::U32 => u32::from_be_bytes(self.array()?).into(),
            Marker::U64 => u64::from_be_bytes(self.array()?).into(),
            Marker::I8 => i8::from_be_bytes(self.array()?).into(),
            Marker::I16 => i16::from_be_bytes(self.array()?).into(),
            Marker::I32 => i32::from_be_bytes(self.array()?).into(),
            Marker::I64 => i64::from_be_bytes(self.array()?).into(),
            Marker::Bin8 if self.len(1)? == 16 => i128::from_be_bytes(self.array()?),
            _ => return Err(fail("expected a 128-bit integer")),
        })
    }

    /// Invalid UTF-8 is offered as bytes, as rmp_serde does.
    fn str<V: Visitor<'de>>(&mut self, len: usize, visitor: V) -> Result<V::Value, SerdeError> {
        let bytes = self.take(len)?;
        match core::str::from_utf8(bytes) {
            Ok(text) => visitor.visit_borrowed_str(text),
            Err(e) => visitor.visit_borrowed_bytes(bytes).map_err(|_: SerdeError| fail(e)),
        }
    }

    fn bin<V: Visitor<'de>>(&mut self, len: usize, visitor: V, allow_bytes: bool) -> Result<V::Value, SerdeError> {
        let bytes = self.take(len)?;
        if allow_bytes {
            visitor.visit_borrowed_bytes(bytes)
        } else {
            visitor.visit_seq(SeqDeserializer::new(bytes.iter().copied()))
        }
    }

    fn seq<V: Visitor<'de>>(&mut self, len: usize, visitor: V) -> Result<V::Value, SerdeError> {
        self.nested(|decoder| {
            let mut access = Access { decoder, left: len };
            let value = visitor.visit_seq(&mut access)?;
            match access.left {
                0 => Ok(value),
                _ => Err(SerdeError::invalid_length(len, &"fewer elements")),
            }
        })
    }

    fn map<V: Visitor<'de>>(&mut self, len: usize, visitor: V) -> Result<V::Value, SerdeError> {
        self.nested(|decoder| {
            let mut access = Access { decoder, left: len };
            let value = visitor.visit_map(&mut access)?;
            match access.left {
                0 => Ok(value),
                _ => Err(SerdeError::invalid_length(len, &"fewer entries")),
            }
        })
    }
}

impl<'de> de::Deserializer<'de> for &mut Decoder<'de> {
    type Error = SerdeError;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        self.any(visitor, true)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        if self.peek() == Some(Marker::Null) {
            self.take(1)?;
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(self, _: &'static str, visitor: V) -> Result<V::Value, SerdeError> {
        // Unit structs are written as an empty array.
        match self.peek() {
            Some(Marker::Null | Marker::FixArray(0)) => {
                self.take(1)?;
                visitor.visit_unit()
            }
            _ => self.any(visitor, true),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _: &'static str, visitor: V) -> Result<V::Value, SerdeError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        self.any(visitor, false)
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, _: usize, visitor: V) -> Result<V::Value, SerdeError> {
        self.any(visitor, false)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: usize,
        visitor: V,
    ) -> Result<V::Value, SerdeError> {
        self.any(visitor, false)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, SerdeError> {
        self.any(visitor, false)
    }

    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        visitor.visit_i128(self.int128()?)
    }

    // rmp_serde reads it as an i128, so negative integers wrap.
    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, SerdeError> {
        visitor.visit_u128(self.int128()? as u128)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string
        bytes byte_buf unit map enum identifier ignored_any
    }
}

/// The elements of an array, or the entries of a map.
struct Access<'a, 'de> {
    decoder: &'a mut Decoder<'de>,
    left: usize,
}

impl<'de> de::SeqAccess<'de> for Access<'_, 'de> {
    type Error = SerdeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>, SerdeError> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        seed.deserialize(&mut *self.decoder).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.left)
    }
}

impl<'de> de::MapAccess<'de> for Access<'_, 'de> {
    type Error = SerdeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, SerdeError> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        seed.deserialize(&mut *self.decoder).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, SerdeError> {
        seed.deserialize(&mut *self.decoder)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.left)
    }
}

/// Writes values in rmp_serde's default encoding: compact integers, and structs as arrays.
struct Encoder<'a> {
    out: &'a mut Vec<u8>,
}

fn written<T, E: Display>(result: Result<T, E>) -> Result<(), SerdeError> {
    result.map(drop).map_err(fail)
}

fn len32(len: usize) -> Result<u32, SerdeError> {
    u32::try_from(len).map_err(|_| fail("length exceeds u32"))
}

impl<'a> Encoder<'a> {
    fn array(&mut self, len: usize) -> Result<Compound<'_, 'a>, SerdeError> {
        written(encode::write_array_len(self.out, len32(len)?))?;
        Ok(Compound::known(self))
    }

    /// A map of one entry from the variant name to its data, as rmp_serde writes enum variants.
    fn variant(&mut self, variant: &str) -> Result<(), SerdeError> {
        written(encode::write_map_len(self.out, 1))?;
        written(encode::write_str(self.out, variant))
    }
}

impl<'s, 'a> ser::Serializer for &'s mut Encoder<'a> {
    type Ok = ();
    type Error = SerdeError;
    type SerializeSeq = Compound<'s, 'a>;
    type SerializeTuple = Compound<'s, 'a>;
    type SerializeTupleStruct = Compound<'s, 'a>;
    type SerializeTupleVariant = Compound<'s, 'a>;
    type SerializeMap = Compound<'s, 'a>;
    type SerializeStruct = Compound<'s, 'a>;
    type SerializeStructVariant = Compound<'s, 'a>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_bool(self, v: bool) -> Result<(), SerdeError> {
        written(encode::write_bool(self.out, v))
    }

    fn serialize_i8(self, v: i8) -> Result<(), SerdeError> {
        self.serialize_i64(v.into())
    }

    fn serialize_i16(self, v: i16) -> Result<(), SerdeError> {
        self.serialize_i64(v.into())
    }

    fn serialize_i32(self, v: i32) -> Result<(), SerdeError> {
        self.serialize_i64(v.into())
    }

    fn serialize_i64(self, v: i64) -> Result<(), SerdeError> {
        written(encode::write_sint(self.out, v))
    }

    fn serialize_i128(self, v: i128) -> Result<(), SerdeError> {
        self.serialize_bytes(&v.to_be_bytes())
    }

    fn serialize_u8(self, v: u8) -> Result<(), SerdeError> {
        self.serialize_u64(v.into())
    }

    fn serialize_u16(self, v: u16) -> Result<(), SerdeError> {
        self.serialize_u64(v.into())
    }

    fn serialize_u32(self, v: u32) -> Result<(), SerdeError> {
        self.serialize_u64(v.into())
    }

    fn serialize_u64(self, v: u64) -> Result<(), SerdeError> {
        written(encode::write_uint(self.out, v))
    }

    fn serialize_u128(self, v: u128) -> Result<(), SerdeError> {
        self.serialize_bytes(&v.to_be_bytes())
    }

    fn serialize_f32(self, v: f32) -> Result<(), SerdeError> {
        written(encode::write_f32(self.out, v))
    }

    fn serialize_f64(self, v: f64) -> Result<(), SerdeError> {
        written(encode::write_f64(self.out, v))
    }

    fn serialize_char(self, v: char) -> Result<(), SerdeError> {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, v: &str) -> Result<(), SerdeError> {
        written(encode::write_str(self.out, v))
    }

    fn serialize_bytes(self, v: &[u8]) -> Result<(), SerdeError> {
        written(encode::write_bin(self.out, v))
    }

    fn serialize_none(self) -> Result<(), SerdeError> {
        self.serialize_unit()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), SerdeError> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), SerdeError> {
        written(encode::write_nil(self.out))
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<(), SerdeError> {
        written(encode::write_array_len(self.out, 0))
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, variant: &'static str) -> Result<(), SerdeError> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, value: &T) -> Result<(), SerdeError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), SerdeError> {
        self.variant(variant)?;
        value.serialize(self)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Compound<'s, 'a>, SerdeError> {
        match len {
            Some(len) => self.array(len),
            None => Ok(Compound::unknown(self, false)),
        }
    }

    fn serialize_tuple(self, len: usize) -> Result<Compound<'s, 'a>, SerdeError> {
        self.array(len)
    }

    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Compound<'s, 'a>, SerdeError> {
        self.array(len)
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Compound<'s, 'a>, SerdeError> {
        self.variant(variant)?;
        self.array(len)
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Compound<'s, 'a>, SerdeError> {
        match len {
            Some(len) => {
                written(encode::write_map_len(self.out, len32(len)?))?;
                Ok(Compound::known(self))
            }
            None => Ok(Compound::unknown(self, true)),
        }
    }

    fn serialize_struct(self, _: &'static str, len: usize) -> Result<Compound<'s, 'a>, SerdeError> {
        self.array(len)
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Compound<'s, 'a>, SerdeError> {
        self.variant(variant)?;
        self.array(len)
    }
}

/// The elements of a sequence or map. Without a known length, the header is inserted once all
/// elements are written, so it is as compact as rmp_serde's.
struct Compound<'s, 'a> {
    encoder: &'s mut Encoder<'a>,
    /// Where the elements began, their count and whether they are map entries.
    unknown: Option<(usize, usize, bool)>,
}

impl<'s, 'a> Compound<'s, 'a> {
    fn known(encoder: &'s mut Encoder<'a>) -> Self {
        Self { encoder, unknown: None }
    }

    fn unknown(encoder: &'s mut Encoder<'a>, map: bool) -> Self {
        let start = encoder.out.len();
        Self {
            encoder,
            unknown: Some((start, 0, map)),
        }
    }

    fn element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        if let Some((_, count, _)) = &mut self.unknown {
            *count += 1;
        }
        value.serialize(&mut *self.encoder)
    }

    fn end(self) -> Result<(), SerdeError> {
        let Some((start, count, map)) = self.unknown else {
            return Ok(());
        };
        let mut header = Vec::new();
        if map {
            written(encode::write_map_len(&mut header, len32(count)?))?;
        } else {
            written(encode::write_array_len(&mut header, len32(count)?))?;
        }
        self.encoder.out.splice(start..start, header);
        Ok(())
    }
}

impl ser::SerializeSeq for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        self.element(value)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}

impl ser::SerializeTuple for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        self.element(value)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}

impl ser::SerializeTupleStruct for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        self.element(value)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}

impl ser::SerializeTupleVariant for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        self.element(value)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}

impl ser::SerializeMap for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), SerdeError> {
        self.element(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), SerdeError> {
        value.serialize(&mut *self.encoder)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}

impl ser::SerializeStruct for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, _: &'static str, value: &T) -> Result<(), SerdeError> {
        self.element(value)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}

impl ser::SerializeStructVariant for Compound<'_, '_> {
    type Ok = ();
    type Error = SerdeError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, _: &'static str, value: &T) -> Result<(), SerdeError> {
        self.element(value)
    }

    fn end(self) -> Result<(), SerdeError> {
        Compound::end(self)
    }
}
