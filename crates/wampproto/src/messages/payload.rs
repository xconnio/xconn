//! Message args and kwargs.
use super::{
    message::{Field, Wire},
    types::{ByteArray, Error, Value},
};
use crate::serializers::{NONE_SERIALIZER_ID, codec::Codec, frame, payload};
use std::{
    collections::HashMap,
    fmt,
    ops::Range,
    sync::{Arc, OnceLock},
};

pub type Parts = (Option<Vec<Value>>, Option<HashMap<String, Value>>);
pub(crate) type PartsRef<'a> = (Option<&'a [Value]>, Option<&'a HashMap<String, Value>>);

/// The args and kwargs of a CALL, INVOCATION, YIELD, RESULT, ERROR, PUBLISH or EVENT.
///
/// A received payload stays in the bytes it arrived in. It is decoded only when read or sent
/// in another encoding, and copied unchanged when sent in its own; clones share that work.
///
/// A payload from a static serializer also keeps the serializer ID its sender declared with
/// `x_payload_serializer`, so static peers can be given the original bytes.
#[derive(Clone, Debug, Default)]
pub struct Payload {
    repr: Repr,
    serializer: Option<u8>,
    /// The estimated size of a payload built from values, once asked for.
    values_size: OnceLock<usize>,
}

#[derive(Clone, Debug)]
enum Repr {
    Values {
        args: Option<Vec<Value>>,
        kwargs: Option<HashMap<String, Value>>,
    },
    Encoded(Arc<Encoded>),
}

impl Default for Repr {
    fn default() -> Self {
        Self::Values {
            args: None,
            kwargs: None,
        }
    }
}

struct Encoded {
    codec: Codec,
    frame: Vec<u8>,
    range: Range<usize>,
    count: usize,
    /// The bytes are one array of the payload elements, as static serializers send them,
    /// rather than elements of a message.
    wrapped: bool,
    parts: OnceLock<Result<Parts, Error>>,
    checked: OnceLock<Result<(), Error>>,
}

impl fmt::Debug for Encoded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Encoded")
            .field("codec", &self.codec)
            .field("len", &self.range.len())
            .finish()
    }
}

impl Encoded {
    fn decode_bytes(&self) -> &[u8] {
        &self.frame[self.range.clone()]
    }

    fn bytes(&self) -> &[u8] {
        // The JSON header parser encloses the payload in an array for decoding only.
        let bytes = self.decode_bytes();
        #[cfg(feature = "json")]
        if self.codec == Codec::Json && !self.wrapped {
            return &bytes[1..bytes.len() - 1];
        }
        bytes
    }

    fn decode(&self) -> Result<Parts, Error> {
        if self.wrapped {
            return payload::decode(self.codec.id(), self.bytes()).map(|p| (p.args, p.kwargs));
        }

        frame::decode(self.codec, self.decode_bytes(), self.count)
    }

    /// Whether the bytes can be copied unchanged into a message in `codec`.
    fn copies_to(&self, codec: Codec) -> bool {
        self.codec == codec && !self.wrapped
    }

    fn parts(&self) -> Result<&Parts, Error> {
        self.parts.get_or_init(|| self.decode()).as_ref().map_err(Clone::clone)
    }

    fn check(&self) -> Result<(), Error> {
        self.checked
            .get_or_init(|| match self.parts.get() {
                Some(parts) => parts.as_ref().map(|_| ()).map_err(Clone::clone),
                None if self.wrapped => self.parts().map(|_| ()),
                None => frame::check(self.codec, self.decode_bytes(), self.count),
            })
            .clone()
    }
}

impl Payload {
    pub fn new(args: Option<Vec<Value>>, kwargs: Option<HashMap<String, Value>>) -> Self {
        Self {
            repr: Repr::Values { args, kwargs },
            serializer: None,
            values_size: OnceLock::new(),
        }
    }

    fn from_encoded(codec: Codec, frame: Vec<u8>, range: Range<usize>, count: usize, wrapped: bool) -> Self {
        Self {
            repr: Repr::Encoded(Arc::new(Encoded {
                codec,
                frame,
                range,
                count,
                wrapped,
                parts: OnceLock::new(),
                checked: OnceLock::new(),
            })),
            serializer: None,
            values_size: OnceLock::new(),
        }
    }

    pub(crate) fn encoded(codec: Codec, frame: Vec<u8>, range: Range<usize>, count: usize) -> Self {
        Self::from_encoded(codec, frame, range, count, false)
    }

    /// Retain only the payload bytes, without pinning the original frame or its decode cache.
    #[cfg(feature = "router")]
    pub(crate) fn history_copy(&self) -> Self {
        let Repr::Encoded(encoded) = &self.repr else {
            return self.clone();
        };
        let bytes = encoded.decode_bytes().to_vec();
        let range = 0..bytes.len();
        let mut copy = Self::from_encoded(encoded.codec, bytes, range, encoded.count, encoded.wrapped);
        copy.serializer = self.serializer;
        copy
    }

    /// Heap storage retained by a history copy. Its decoded parts are never cached.
    #[cfg(feature = "router")]
    pub(crate) fn history_size(&self) -> usize {
        match &self.repr {
            Repr::Encoded(encoded) => size_of::<Encoded>() + encoded.range.len(),
            Repr::Values { args, kwargs } => {
                args.iter().flatten().map(Value::retained_size).sum::<usize>()
                    + kwargs.as_ref().map_or(0, Value::dict_size)
            }
        }
    }

    /// A static serializer's payload: `data` encoded by serializer `id`, or one binary
    /// argument for `NONE_SERIALIZER_ID`. It is decoded when first read.
    pub fn from_serializer(id: u8, data: Vec<u8>) -> Result<Self, Error> {
        let mut payload = if id == NONE_SERIALIZER_ID {
            Self::new(Some(vec![Value::Bytes(ByteArray(data))]), None)
        } else {
            let codec = Codec::from_id(id).ok_or_else(|| Error::new("unknown payload serializer"))?;
            let len = data.len();
            Self::from_encoded(codec, data, 0..len, 0, true)
        };
        payload.serializer = Some(id);
        Ok(payload)
    }

    /// The serializer ID a static serializer's payload was declared with.
    pub fn serializer(&self) -> Option<u8> {
        self.serializer
    }

    /// A static serializer's payload as it was received.
    pub fn serialized(&self) -> Option<&[u8]> {
        self.serializer?;

        match &self.repr {
            Repr::Encoded(encoded) => Some(encoded.bytes()),
            Repr::Values { args: Some(args), .. } => match args.as_slice() {
                [Value::Bytes(bytes)] => Some(&bytes.0),
                _ => None,
            },
            Repr::Values { .. } => None,
        }
    }

    /// The encoding the payload arrived in, while it is kept encoded.
    pub fn codec(&self) -> Option<Codec> {
        match &self.repr {
            Repr::Values { .. } => None,
            Repr::Encoded(encoded) => Some(encoded.codec),
        }
    }

    /// False only when an encoded payload's bytes do not contain `text`, so a reader looking
    /// for it can skip decoding. Text spelled with escapes is not found.
    pub fn may_contain(&self, text: &str) -> bool {
        match &self.repr {
            Repr::Values { .. } => true,
            Repr::Encoded(encoded) => memchr::memmem::find(encoded.bytes(), text.as_bytes()).is_some(),
        }
    }

    pub(crate) fn parts_ref(&self) -> Result<PartsRef<'_>, Error> {
        match &self.repr {
            Repr::Values { args, kwargs } => Ok((args.as_deref(), kwargs.as_ref())),
            Repr::Encoded(encoded) => {
                let (args, kwargs) = encoded.parts()?;
                Ok((args.as_deref(), kwargs.as_ref()))
            }
        }
    }

    pub fn args(&self) -> Result<Option<&[Value]>, Error> {
        self.parts_ref().map(|(args, _)| args)
    }

    pub fn kwargs(&self) -> Result<Option<&HashMap<String, Value>>, Error> {
        self.parts_ref().map(|(_, kwargs)| kwargs)
    }

    pub fn into_parts(self) -> Result<Parts, Error> {
        match self.repr {
            Repr::Values { args, kwargs } => Ok((args, kwargs)),
            Repr::Encoded(encoded) => match Arc::try_unwrap(encoded) {
                Ok(mut encoded) => encoded.parts.take().unwrap_or_else(|| encoded.decode()),
                Err(shared) => shared.parts.get().cloned().unwrap_or_else(|| shared.decode()),
            },
        }
    }

    /// Owned copies of args and kwargs, for readers that only borrow the message.
    pub fn to_parts(&self) -> Result<Parts, Error> {
        match &self.repr {
            Repr::Values { args, kwargs } => Ok((args.clone(), kwargs.clone())),
            Repr::Encoded(encoded) => match encoded.parts.get() {
                Some(parts) => parts.clone(),
                None => encoded.decode(),
            },
        }
    }

    /// Make sure the payload can be sent in `codec`: check it before it is copied unchanged,
    /// or decode it for another encoding. Either result is kept for later sends.
    pub fn prepare(&self, codec: Codec) -> Result<(), Error> {
        match &self.repr {
            Repr::Values { .. } => Ok(()),
            Repr::Encoded(encoded) if encoded.copies_to(codec) => encoded.check(),
            Repr::Encoded(encoded) => encoded.parts().map(|_| ()),
        }
    }

    /// Returns the approximate encoded size of the payload: its size as received, or an estimate
    /// for one built from values.
    pub fn size_hint(&self) -> usize {
        match &self.repr {
            Repr::Encoded(encoded) => encoded.bytes().len(),
            Repr::Values { args, kwargs } => *self.values_size.get_or_init(|| {
                let args: usize = args.iter().flatten().map(Value::size_hint).sum();
                let kwargs: usize = kwargs.iter().flatten().map(|(k, v)| k.len() + v.size_hint()).sum();
                args + kwargs
            }),
        }
    }

    /// The payload's bytes when `codec` can copy them unchanged.
    pub(crate) fn bytes_for(&self, codec: Codec) -> Result<Option<&[u8]>, Error> {
        match &self.repr {
            Repr::Encoded(encoded) if encoded.copies_to(codec) => encoded.check().map(|_| Some(encoded.bytes())),
            _ => Ok(None),
        }
    }

    /// Number of wire elements and bytes that can be copied unchanged.
    pub(crate) fn wire_size(&self, codec: Codec) -> Result<(usize, usize), Error> {
        if let Repr::Encoded(encoded) = &self.repr
            && encoded.copies_to(codec)
        {
            return Ok((encoded.count, encoded.bytes().len()));
        }

        let (args, kwargs) = self.parts_ref()?;
        Ok((
            usize::from(args.is_some() || kwargs.is_some()) + usize::from(kwargs.is_some()),
            0,
        ))
    }

    pub(crate) fn push_wire<'a>(&'a self, wire: &mut Wire<'a>) {
        match &self.repr {
            Repr::Values { args, kwargs } => super::message::push_payload(wire, args, kwargs),
            Repr::Encoded(_) => wire.push(Field::Payload(self)),
        }
    }
}

impl PartialEq for Payload {
    fn eq(&self, other: &Self) -> bool {
        matches!((self.parts_ref(), other.parts_ref()), (Ok(a), Ok(b)) if a == b)
    }
}

#[cfg(all(test, feature = "router", feature = "json"))]
mod tests {
    use super::*;

    #[test]
    fn history_copy_releases_frame_and_cached_values() {
        let mut frame = vec![0; 128 * 1024];
        let start = frame.len();
        frame.extend_from_slice(b"[[42]]");
        let payload = Payload::encoded(Codec::Json, frame, start..start + 6, 0);
        let expected = payload.args().unwrap();
        let copy = payload.history_copy();
        let Repr::Encoded(encoded) = &copy.repr else {
            panic!("expected encoded payload")
        };
        assert_eq!(encoded.frame.len(), 6);
        assert_eq!(encoded.bytes(), b"[42]");
        assert_eq!(payload.history_size(), copy.history_size());
        assert!(encoded.parts.get().is_none());
        assert_eq!(copy.args().unwrap(), expected);
    }
}
