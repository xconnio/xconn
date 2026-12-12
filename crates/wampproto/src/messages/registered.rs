use crate::messages;
use std::any::Any;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_REGISTERED: Value = Value::Int(65);
pub const MESSAGE_NAME_REGISTERED: &str = "REGISTERED";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_REGISTERED,
};

#[derive(Debug)]
pub struct Registered {
    pub request_id: i64,
    pub registration_id: i64,
}

impl Message for Registered {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_REGISTERED
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![
            Field::Int(65),
            Field::Int(self.request_id),
            Field::Int(self.registration_id),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Registered {
            request_id: fields.int()?,
            registration_id: fields.int()?,
        }))
    }
}
