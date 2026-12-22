//! Read and forward messages without decoding or rewriting positional and keyword arguments.
//! Each codec implements `Format` for its wire representation.
use super::{codec::Codec, helpers::to_message};
#[cfg(any(feature = "msgpack", feature = "cbor"))]
use crate::messages::schema::WireValue;
use crate::messages::{
    message::{Field, Message},
    payload::{Parts, Payload},
    types::{Error, Value},
};
use alloc::{boxed::Box, vec::Vec};
use core::{fmt, marker::PhantomData};
use serde::{
    Serialize,
    de::{
        self, DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
    },
};

/// Frames shorter than this are decoded whole: copying their payload through saves less than
/// reading the header field by field costs.
pub const ENCODED_MIN: usize = 256;

/// One wire format, for `Codec` and for messages whose payload stays encoded.
pub(crate) trait Format {
    fn encode<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), Error>;

    /// Decode one value that fills `bytes`.
    fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error>;

    /// A message's fields before its payload, and where the payload lies. `None` leaves the
    /// frame to `decode`: messages without a payload, and shapes `decode` should report.
    /// On success the format may reuse header bytes to make the payload decodable in place.
    fn header(frame: &mut [u8]) -> Result<Option<Header>, Error>;

    /// The payload elements `header` located.
    fn elements(bytes: &[u8], count: usize) -> Result<Vec<Value>, Error>;

    /// Accept exactly what `elements` accepts, with args a list and kwargs a dictionary,
    /// without building values.
    fn check(bytes: &[u8], count: usize) -> Result<(), Error>;

    /// Start a message of `len` elements.
    fn begin(out: &mut Vec<u8>, len: usize) -> Result<(), Error>;

    /// Between two elements.
    fn separate(_out: &mut Vec<u8>) {}

    /// After the last element.
    fn finish(_out: &mut Vec<u8>) {}
}

/// Run `$body` with `$format` naming the `Format` of `$codec`.
macro_rules! dispatch {
    ($codec:expr, $format:ident => $body:expr) => {
        match $codec {
            #[cfg(feature = "json")]
            $crate::serializers::codec::Codec::Json => {
                type $format = $crate::serializers::json::Json;
                $body
            }
            #[cfg(feature = "msgpack")]
            $crate::serializers::codec::Codec::MsgPack => {
                type $format = $crate::serializers::msgpack::MsgPack;
                $body
            }
            #[cfg(feature = "cbor")]
            $crate::serializers::codec::Codec::Cbor => {
                type $format = $crate::serializers::cbor::Cbor;
                $body
            }
        }
    };
}
pub(crate) use dispatch;

/// Wire elements before args, counting the message code, for messages that carry a payload.
pub(super) fn payload_index(code: i64) -> Option<usize> {
    match code {
        48 | 68 | 16 | 36 => Some(4),
        70 | 50 => Some(3),
        8 => Some(5),
        _ => None,
    }
}

pub(crate) struct Header {
    pub(super) values: Vec<Value>,
    pub(super) start: usize,
    pub(super) end: usize,
    /// Payload elements in `start..end`, where the format counts them.
    pub(super) count: usize,
}

pub(crate) fn read(codec: Codec, frame: Vec<u8>) -> Result<Box<dyn Message>, Error> {
    dispatch!(codec, F => read_as::<F>(codec, frame))
}

fn read_as<F: Format>(codec: Codec, mut frame: Vec<u8>) -> Result<Box<dyn Message>, Error> {
    if frame.len() < ENCODED_MIN {
        if super::short::has_payload_prefix(codec, &frame)
            && let Ok(super::short::ShortMessage(message)) = F::decode(&frame)
        {
            return Ok(message);
        }
        // Use the shared parser for detailed errors on malformed frames.
        return to_message(F::decode(&frame)?);
    }

    let Some(header) = F::header(&mut frame)? else {
        return to_message(F::decode(&frame)?);
    };
    let mut message = to_message(header.values)?;

    if header.start < header.end
        && let Some(payload) = message.payload_mut()
    {
        *payload = Payload::encoded(codec, frame, header.start..header.end, header.count);
    }

    Ok(message)
}

/// The fields of a binary format's message array of `len` elements, read with `value` from `pos`.
#[cfg(any(feature = "cbor", feature = "msgpack"))]
pub(super) fn binary_header(
    frame: &[u8],
    len: usize,
    pos: &mut usize,
    mut value: impl FnMut(&[u8], &mut usize) -> Result<Value, Error>,
) -> Result<Option<Header>, Error> {
    if len == 0 {
        return Ok(None);
    }

    let code = value(frame, pos)?;
    let Some(index) = WireValue::integer(&code).and_then(payload_index) else {
        return Ok(None);
    };

    // Too short or too long: the full decoder reports it.
    if len < index || len > index + 2 {
        return Ok(None);
    }

    let mut values = Vec::with_capacity(index);
    values.push(code);

    for _ in 1..index {
        values.push(value(frame, pos)?);
    }

    if len == index && *pos != frame.len() {
        return Err(Error::new("trailing data after message"));
    }

    // Payload elements missing: the full decoder reports it.
    if len > index && *pos == frame.len() {
        return Ok(None);
    }

    Ok(Some(Header {
        values,
        start: *pos,
        end: frame.len(),
        count: len - index,
    }))
}

/// Decode payload elements into args and kwargs, as `Fields::args` and `Fields::kwargs` accept them.
pub(crate) fn decode(codec: Codec, bytes: &[u8], count: usize) -> Result<Parts, Error> {
    let values = dispatch!(codec, F => F::elements(bytes, count))?;
    let mut values = values.into_iter();
    let args = match values.next() {
        Some(Value::List(args)) => Some(args),
        None => None,
        _ => return Err(Error::new("payload args must be an array")),
    };
    let kwargs = match values.next() {
        Some(Value::Dict(kwargs)) => Some(kwargs),
        None => None,
        _ => return Err(Error::new("payload kwargs must be a dictionary")),
    };

    if values.next().is_some() {
        return Err(Error::new("too many payload fields"));
    }

    Ok((args, kwargs))
}

#[cfg(any(feature = "cbor", feature = "msgpack"))]
pub(super) fn binary_elements(
    bytes: &[u8],
    count: usize,
    value: fn(&[u8], &mut usize) -> Result<Value, Error>,
) -> Result<Vec<Value>, Error> {
    let mut pos = 0;
    let values = (0..count)
        .map(|_| value(bytes, &mut pos))
        .collect::<Result<Vec<_>, _>>()?;

    if pos != bytes.len() {
        return Err(Error::new("trailing data after message"));
    }

    Ok(values)
}

/// Accept exactly what `decode` accepts, without building values.
pub(crate) fn check(codec: Codec, bytes: &[u8], count: usize) -> Result<(), Error> {
    dispatch!(codec, F => F::check(bytes, count))
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Kind {
    Any,
    List,
    Dict,
}

impl Kind {
    #[cfg(any(feature = "cbor", feature = "msgpack"))]
    pub(super) fn payload(count: usize) -> Result<&'static [Kind], Error> {
        match count {
            1 => Ok(&[Kind::List]),
            2 => Ok(&[Kind::List, Kind::Dict]),
            _ => Err(Error::new("too many payload fields")),
        }
    }

    pub(super) fn mismatch<E: de::Error>(self, found: Kind) -> Result<(), E> {
        match (self, found) {
            (Kind::Any, _) | (Kind::List, Kind::List) | (Kind::Dict, Kind::Dict) => Ok(()),
            (Kind::List, _) => Err(E::custom("payload args must be an array")),
            _ => Err(E::custom("payload kwargs must be a dictionary")),
        }
    }
}

/// Walks one value the way `Value`'s deserializer does, requiring `Kind` at the top.
pub(super) struct Check(pub(super) Kind);

impl<'de> DeserializeSeed<'de> for Check {
    type Value = Kind;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Kind, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Check {
    type Value = Kind;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a WAMP value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Kind, E> {
        self.0.mismatch(Kind::Any).map(|_| Kind::Any)
    }

    fn visit_none<E: de::Error>(self) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_i128<E: de::Error>(self, _: i128) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_u128<E: de::Error>(self, _: u128) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_bytes<E: de::Error>(self, _: &[u8]) -> Result<Kind, E> {
        self.visit_unit()
    }

    fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Kind, A::Error> {
        let (_, value): (de::IgnoredAny, _) = data.variant()?;
        value.newtype_variant_seed(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Kind, A::Error> {
        self.0.mismatch(Kind::List)?;
        while sequence.next_element_seed(Check(Kind::Any))?.is_some() {}
        Ok(Kind::List)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Kind, A::Error> {
        self.0.mismatch(Kind::Dict)?;

        while map.next_key_seed(Key)?.is_some() {
            map.next_value_seed(Check(Kind::Any))?;
        }

        Ok(Kind::Dict)
    }
}

/// A dictionary key, accepted as `String` accepts it.
struct Key;

impl<'de> DeserializeSeed<'de> for Key {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_string(self)
    }
}

impl<'de> Visitor<'de> for Key {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_bytes<E: de::Error>(self, value: &[u8]) -> Result<(), E> {
        core::str::from_utf8(value)
            .map(|_| ())
            .map_err(|_| E::invalid_value(de::Unexpected::Bytes(value), &self))
    }
}

/// Serialize wire fields; a payload still in this codec's encoding is copied unchanged.
pub(crate) fn write(codec: Codec, fields: &[Field]) -> Result<Vec<u8>, Error> {
    dispatch!(codec, F => write_as::<F>(codec, fields))
}

fn write_as<F: Format>(codec: Codec, fields: &[Field]) -> Result<Vec<u8>, Error> {
    // Leave room for a typical header in addition to any bytes forwarded unchanged.
    let mut capacity = 128;
    let mut elements = fields.len();
    let mut has_payload = false;
    for field in fields {
        if let Field::Payload(payload) = field {
            let (count, bytes) = payload.wire_size(codec)?;
            elements = elements - 1 + count;
            capacity += bytes;
            has_payload = true;
        }
    }

    let mut writer = Writer::<F> {
        out: Vec::with_capacity(capacity),
        written: 0,
        format: PhantomData,
    };

    if !has_payload {
        F::encode(&mut writer.out, fields)?;
        return Ok(writer.out);
    }

    F::begin(&mut writer.out, elements)?;

    for field in fields {
        let Field::Payload(payload) = field else {
            writer.value(field)?;
            continue;
        };

        if let Some(bytes) = payload.bytes_for(codec)? {
            writer.raw(bytes);
            continue;
        }

        let (args, kwargs) = payload.parts_ref()?;

        match (args, kwargs) {
            (Some(args), _) => writer.value(args)?,
            (None, Some(_)) => writer.value(&[] as &[Value])?,
            (None, None) => {}
        }

        if let Some(kwargs) = kwargs {
            writer.value(kwargs)?;
        }
    }

    F::finish(&mut writer.out);
    Ok(writer.out)
}

struct Writer<F> {
    out: Vec<u8>,
    written: usize,
    format: PhantomData<F>,
}

impl<F: Format> Writer<F> {
    fn separate(&mut self) {
        if self.written > 0 {
            F::separate(&mut self.out);
        }

        self.written += 1;
    }

    /// Payload elements copied from a message in the same encoding.
    fn raw(&mut self, bytes: &[u8]) {
        self.separate();
        self.out.extend_from_slice(bytes);
    }

    fn value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        self.separate();
        F::encode(&mut self.out, value)
    }
}
