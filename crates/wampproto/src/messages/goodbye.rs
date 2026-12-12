use crate::messages;
use std::any::Any;
use std::collections::HashMap;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_GOODBYE: Value = Value::Int(6);
pub const MESSAGE_NAME_GOODBYE: &str = "GOODBYE";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_GOODBYE,
};

#[derive(Debug)]
pub struct Goodbye {
    pub details: HashMap<String, Value>,
    pub reason: String,
}

impl Message for Goodbye {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_GOODBYE
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![Field::Int(6), Field::Dict(&self.details), Field::Str(&self.reason)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Goodbye {
            details: fields.dict()?,
            reason: fields.str()?,
        }))
    }
}
