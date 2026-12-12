use crate::messages;
use messages::message::{Field, Message};
use messages::payload::Payload;
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;

pub const MESSAGE_TYPE_YIELD: Value = Value::Int(70);
pub const MESSAGE_NAME_YIELD: &str = "YIELD";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 5,
    name: MESSAGE_NAME_YIELD,
};

#[derive(Debug)]
pub struct Yield {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub payload: Payload,
}

impl Message for Yield {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_YIELD
    }

    fn payload(&self) -> Option<&Payload> {
        Some(&self.payload)
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        Some(&mut self.payload)
    }

    fn wire(&self) -> Vec<Field<'_>> {
        let mut wire = vec![Field::Int(70), Field::Int(self.request_id), Field::Dict(&self.options)];
        self.payload.push_wire(&mut wire);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Yield {
            request_id: fields.int()?,
            options: fields.dict()?,
            payload: fields.payload()?,
        }))
    }
}
