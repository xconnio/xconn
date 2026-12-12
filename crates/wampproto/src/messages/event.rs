use crate::messages;
use messages::message::{Field, Message};
use messages::payload::Payload;
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;

pub const MESSAGE_TYPE_EVENT: Value = Value::Int(36);
pub const MESSAGE_NAME_EVENT: &str = "EVENT";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 6,
    name: MESSAGE_NAME_EVENT,
};

#[derive(Debug)]
pub struct Event {
    pub subscription_id: i64,
    pub publication_id: i64,
    pub details: HashMap<String, Value>,
    pub payload: Payload,
}

impl Message for Event {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_EVENT
    }

    fn payload(&self) -> Option<&Payload> {
        Some(&self.payload)
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        Some(&mut self.payload)
    }

    fn wire(&self) -> Vec<Field<'_>> {
        let mut wire = vec![
            Field::Int(36),
            Field::Int(self.subscription_id),
            Field::Int(self.publication_id),
            Field::Dict(&self.details),
        ];
        self.payload.push_wire(&mut wire);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Event {
            subscription_id: fields.int()?,
            publication_id: fields.int()?,
            details: fields.dict()?,
            payload: fields.payload()?,
        }))
    }
}
