use crate::messages;
use messages::message::{Field, Message};
use messages::payload::Payload;
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;

pub const MESSAGE_TYPE_INVOCATION: Value = Value::Int(68);
pub const MESSAGE_NAME_INVOCATION: &str = "INVOCATION";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 6,
    name: MESSAGE_NAME_INVOCATION,
};

#[derive(Debug)]
pub struct Invocation {
    pub request_id: i64,
    pub registration_id: i64,
    pub details: HashMap<String, Value>,
    pub payload: Payload,
}

impl Message for Invocation {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_INVOCATION
    }

    fn payload(&self) -> Option<&Payload> {
        Some(&self.payload)
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        Some(&mut self.payload)
    }

    fn wire(&self) -> Vec<Field<'_>> {
        let mut wire = vec![
            Field::Int(68),
            Field::Int(self.request_id),
            Field::Int(self.registration_id),
            Field::Dict(&self.details),
        ];
        self.payload.push_wire(&mut wire);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Invocation {
            request_id: fields.int()?,
            registration_id: fields.int()?,
            details: fields.dict()?,
            payload: fields.payload()?,
        }))
    }
}
