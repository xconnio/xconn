use crate::messages;
use std::any::Any;
use std::collections::HashMap;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_CHALLENGE: Value = Value::Int(4);
pub const MESSAGE_NAME_CHALLENGE: &str = "CHALLENGE";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_CHALLENGE,
};

#[derive(Debug)]
pub struct Challenge {
    pub auth_method: String,
    pub extra: HashMap<String, Value>,
}

impl Message for Challenge {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_CHALLENGE
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![Field::Int(4), Field::Str(&self.auth_method), Field::Dict(&self.extra)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Challenge {
            auth_method: fields.str()?,
            extra: fields.dict()?,
        }))
    }
}
