use crate::messages;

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

    /// The message's wire fields, borrowed; serializers encode these directly.
    fn wire(&self) -> Vec<Field<'_>>;

    fn marshal(&self) -> Vec<Value> {
        self.wire().iter().map(Field::to_value).collect()
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error>
    where
        Self: Sized;
}

/// One wire field. It serializes exactly like the `Value` it stands for.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Field<'a> {
    Int(i64),
    Str(&'a str),
    List(&'a [Value]),
    Dict(&'a HashMap<String, Value>),
    Value(&'a Value),
    Owned(Value),
}

impl Field<'_> {
    pub fn to_value(&self) -> Value {
        match self {
            Self::Int(value) => Value::Int(*value),
            Self::Str(value) => Value::Str((*value).into()),
            Self::List(values) => Value::List(values.to_vec()),
            Self::Dict(values) => Value::Dict((*values).clone()),
            Self::Value(value) => (*value).clone(),
            Self::Owned(value) => value.clone(),
        }
    }

    pub fn contains_binary(&self) -> bool {
        use crate::serializers::payload::contains_binary;

        match self {
            Self::Int(_) | Self::Str(_) => false,
            Self::List(values) => values.iter().any(contains_binary),
            Self::Dict(values) => values.values().any(contains_binary),
            Self::Value(value) => contains_binary(value),
            Self::Owned(value) => contains_binary(value),
        }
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
