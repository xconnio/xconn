use crate::messages;

use messages::payload::Payload;
use messages::types::{Error, Value};
use serde::Serialize;
use std::any::Any;
use std::collections::HashMap;

pub trait Message: Send {
    fn as_any(&self) -> &dyn Any;

    /// Lets an owner downcast and move the message's fields out.
    fn into_any(self: Box<Self>) -> Box<dyn Any>;

    fn message_type(&self) -> Value;

    fn opaque_payload(&self) -> Option<&crate::serializers::payload::OpaquePayload> {
        None
    }

    /// Args and kwargs, for messages that carry them.
    fn payload(&self) -> Option<&Payload> {
        None
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        None
    }

    /// The message's wire fields, borrowed; serializers encode these directly.
    fn wire(&self) -> Vec<Field<'_>>;

    /// Fails only when a payload kept encoded does not decode.
    fn marshal(&self) -> Result<Vec<Value>, Error> {
        let mut values = Vec::new();

        for field in self.wire() {
            match field {
                Field::Int(value) => values.push(Value::Int(value)),
                Field::Str(value) => values.push(Value::Str(value.into())),
                Field::List(list) => values.push(Value::List(list.to_vec())),
                Field::Dict(dict) => values.push(Value::Dict(dict.clone())),
                Field::Value(value) => values.push(value.clone()),
                Field::Owned(value) => values.push(value),
                Field::Payload(payload) => {
                    let (args, kwargs) = payload.to_parts()?;

                    match (args, kwargs) {
                        (Some(args), kwargs) => {
                            values.push(Value::List(args));
                            values.extend(kwargs.map(Value::Dict));
                        }
                        (None, Some(kwargs)) => values.extend([Value::List(Vec::new()), Value::Dict(kwargs)]),
                        (None, None) => {}
                    }
                }
            }
        }

        Ok(values)
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error>
    where
        Self: Sized;
}

/// One wire field. It serializes exactly like the `Value` it stands for; a `Payload` field
/// stands for the args and kwargs of a payload kept encoded, and only serializers write it.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Field<'a> {
    Int(i64),
    Str(&'a str),
    List(&'a [Value]),
    Dict(&'a HashMap<String, Value>),
    Value(&'a Value),
    Owned(Value),
    #[serde(skip)]
    Payload(&'a Payload),
}

impl Field<'_> {
    pub fn contains_binary(&self) -> Result<bool, Error> {
        use crate::serializers::payload::contains_binary;

        Ok(match self {
            Self::Int(_) | Self::Str(_) => false,
            Self::List(values) => values.iter().any(contains_binary),
            Self::Dict(values) => values.values().any(contains_binary),
            Self::Value(value) => contains_binary(value),
            Self::Owned(value) => contains_binary(value),
            Self::Payload(payload) => payload.contains_binary()?,
        })
    }
}

/// Append args and kwargs as the schema lays them out: args are sent empty when only kwargs exist.
pub(crate) fn push_payload<'a>(
    wire: &mut Vec<Field<'a>>,
    args: &'a Option<Vec<Value>>,
    kwargs: &'a Option<HashMap<String, Value>>,
) {
    match (args, kwargs) {
        (Some(args), _) => wire.push(Field::List(args)),
        (None, Some(_)) => wire.push(Field::List(&[])),
        (None, None) => {}
    }

    if let Some(kwargs) = kwargs {
        wire.push(Field::Dict(kwargs));
    }
}
