use crate::messages;
use std::any::Any;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_UNREGISTER: Value = Value::Int(66);
pub const MESSAGE_NAME_UNREGISTER: &str = "UNREGISTER";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_UNREGISTER,
};

#[derive(Debug)]
pub struct Unregister {
    pub request_id: i64,
    pub registration_id: i64,
}

impl Message for Unregister {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_UNREGISTER
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![
            Field::Int(66),
            Field::Int(self.request_id),
            Field::Int(self.registration_id),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Unregister {
            request_id: fields.int()?,
            registration_id: fields.int()?,
        }))
    }
}
