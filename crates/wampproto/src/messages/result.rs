use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;
use messages::message::{Field, Message, Wire};
use messages::payload::Payload;
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_RESULT: Value = Value::Int(50);
pub const MESSAGE_NAME_RESULT: &str = "RESULT";

#[derive(Debug)]
pub struct Result_ {
    pub request_id: i64,
    pub details: HashMap<String, Value>,
    pub payload: Payload,
}

impl Message for Result_ {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_RESULT
    }

    fn payload(&self) -> Option<&Payload> {
        Some(&self.payload)
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        Some(&mut self.payload)
    }

    fn wire(&self) -> Wire<'_> {
        let mut wire = smallvec::smallvec![Field::Int(50), Field::Int(self.request_id), Field::Dict(&self.details)];
        self.payload.push_wire(&mut wire);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_RESULT, data)?;
        Ok(Box::new(Result_ {
            request_id: fields.int()?,
            details: fields.dict()?,
            payload: fields.payload()?,
        }))
    }
}
