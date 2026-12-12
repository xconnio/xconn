//! Message args and kwargs, and RPC messages that keep an original payload for a static serializer.
use super::{
    message::{Field, Message},
    schema,
    types::{Error, Value},
};
use crate::serializers::{
    codec::Codec,
    frame,
    helpers::to_message,
    payload::{OpaquePayload, contains_binary},
};
use std::{
    any::Any,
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
#[derive(Clone, Debug, Default)]
pub struct Payload(Repr);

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
    fn bytes(&self) -> &[u8] {
        &self.frame[self.range.clone()]
    }

    fn decode(&self) -> Result<Parts, Error> {
        frame::decode(self.codec, self.bytes(), self.count)
    }

    fn parts(&self) -> Result<&Parts, Error> {
        self.parts.get_or_init(|| self.decode()).as_ref().map_err(Clone::clone)
    }

    fn check(&self) -> Result<(), Error> {
        self.checked
            .get_or_init(|| match self.parts.get() {
                Some(parts) => parts.as_ref().map(|_| ()).map_err(Clone::clone),
                None => frame::check(self.codec, self.bytes(), self.count),
            })
            .clone()
    }
}

impl Payload {
    pub fn new(args: Option<Vec<Value>>, kwargs: Option<HashMap<String, Value>>) -> Self {
        Self(Repr::Values { args, kwargs })
    }

    pub(crate) fn encoded(codec: Codec, frame: Vec<u8>, range: Range<usize>, count: usize) -> Self {
        Self(Repr::Encoded(Arc::new(Encoded {
            codec,
            frame,
            range,
            count,
            parts: OnceLock::new(),
            checked: OnceLock::new(),
        })))
    }

    /// The encoding the payload arrived in, while it is kept encoded.
    pub fn codec(&self) -> Option<Codec> {
        match &self.0 {
            Repr::Values { .. } => None,
            Repr::Encoded(encoded) => Some(encoded.codec),
        }
    }

    /// False only when an encoded payload's bytes do not contain `text`, so a reader looking
    /// for it can skip decoding. Text spelled with escapes is not found.
    pub fn may_contain(&self, text: &str) -> bool {
        match &self.0 {
            Repr::Values { .. } => true,
            Repr::Encoded(encoded) => memchr::memmem::find(encoded.bytes(), text.as_bytes()).is_some(),
        }
    }

    pub(crate) fn parts_ref(&self) -> Result<PartsRef<'_>, Error> {
        match &self.0 {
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
        match self.0 {
            Repr::Values { args, kwargs } => Ok((args, kwargs)),
            Repr::Encoded(encoded) => match Arc::try_unwrap(encoded) {
                Ok(encoded) => match encoded.parts.into_inner() {
                    Some(parts) => parts,
                    None => frame::decode(encoded.codec, &encoded.frame[encoded.range], encoded.count),
                },
                Err(shared) => Self(Repr::Encoded(shared)).to_parts(),
            },
        }
    }

    /// Owned copies of args and kwargs, for readers that only borrow the message.
    pub fn to_parts(&self) -> Result<Parts, Error> {
        match &self.0 {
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
        match &self.0 {
            Repr::Values { .. } => Ok(()),
            Repr::Encoded(encoded) if encoded.codec == codec => encoded.check(),
            Repr::Encoded(encoded) => encoded.parts().map(|_| ()),
        }
    }

    /// The payload's bytes when `codec` can copy them unchanged.
    pub(crate) fn bytes_for(&self, codec: Codec) -> Result<Option<&[u8]>, Error> {
        match &self.0 {
            Repr::Encoded(encoded) if encoded.codec == codec => encoded.check().map(|_| Some(encoded.bytes())),
            _ => Ok(None),
        }
    }

    /// Wire elements the payload takes in `codec`.
    pub(crate) fn wire_len(&self, codec: Codec) -> Result<usize, Error> {
        if let Repr::Encoded(encoded) = &self.0
            && encoded.codec == codec
        {
            return Ok(encoded.count);
        }

        let (args, kwargs) = self.parts_ref()?;
        Ok(usize::from(args.is_some() || kwargs.is_some()) + usize::from(kwargs.is_some()))
    }

    pub(crate) fn contains_binary(&self) -> Result<bool, Error> {
        if self.codec() == Some(Codec::Json) {
            return Ok(false);
        }

        let (args, kwargs) = self.parts_ref()?;
        Ok(args.is_some_and(|args| args.iter().any(contains_binary))
            || kwargs.is_some_and(|kwargs| kwargs.values().any(contains_binary)))
    }

    pub(crate) fn push_wire<'a>(&'a self, wire: &mut Vec<Field<'a>>) {
        match &self.0 {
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

pub struct PayloadMessage {
    inner: Box<dyn Message>,
    payload: OpaquePayload,
}

impl PayloadMessage {
    pub fn new(message: Box<dyn Message>, payload: OpaquePayload) -> Result<Self, Error> {
        let code =
            schema::WireValue::integer(&message.message_type()).ok_or_else(|| Error::new("invalid message type"))?;
        let metadata = match code {
            48 | 70 => "options",
            50 | 68 => "details",
            _ => return Err(Error::new("opaque payload is only supported for RPC messages")),
        };
        let spec = schema::schema(code).unwrap();
        let mut fields = spec
            .parse(&Value::List(message.marshal()?))
            .map_err(|e| Error::new(e.join("; ")))?;
        let mut details = match fields.remove(metadata) {
            Some(Value::Dict(d)) => d,
            _ => HashMap::new(),
        };
        details.insert(
            "x_payload_serializer".into(),
            Value::Int(i64::from(payload.serializer())),
        );
        fields.insert(metadata.into(), Value::Dict(details));
        fields.insert(
            "args".into(),
            payload.decoded().args.clone().map(Value::List).unwrap_or(Value::Null),
        );
        fields.insert(
            "kwargs".into(),
            payload.decoded().kwargs.clone().map(Value::Dict).unwrap_or(Value::Null),
        );
        let Value::List(wire) = spec.marshal(&Value::Null, &fields) else {
            unreachable!()
        };
        Ok(Self {
            inner: to_message(wire)?,
            payload,
        })
    }
}

impl Message for PayloadMessage {
    fn as_any(&self) -> &dyn Any {
        self.inner.as_any()
    }

    /// The opaque payload is dropped; take it with `opaque_payload` first.
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self.inner.into_any()
    }

    fn message_type(&self) -> Value {
        self.inner.message_type()
    }

    fn wire(&self) -> Vec<Field<'_>> {
        self.inner.wire()
    }

    fn opaque_payload(&self) -> Option<&OpaquePayload> {
        Some(&self.payload)
    }

    fn parse(_: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        Err(Error::new("opaque payload requires host-provided bytes"))
    }
}
