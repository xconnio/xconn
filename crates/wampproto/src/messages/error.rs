use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;
use messages::message::{Field, Message, Wire};
use messages::payload::Payload;
use messages::types::{Error as XError, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_ERROR: Value = Value::Int(8);
pub const MESSAGE_NAME_ERROR: &str = "ERROR";

#[derive(Debug)]
pub struct Error {
    pub message_type: Value,
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub uri: String,
    pub payload: Payload,
}

impl Message for Error {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_ERROR
    }

    fn payload(&self) -> Option<&Payload> {
        Some(&self.payload)
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        Some(&mut self.payload)
    }

    fn wire(&self) -> Wire<'_> {
        let mut wire = smallvec::smallvec![
            Field::Int(8),
            Field::Value(&self.message_type),
            Field::Int(self.request_id),
            Field::Dict(&self.options),
            Field::Str(&self.uri),
        ];
        self.payload.push_wire(&mut wire);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, XError> {
        let mut fields = Fields::parse(MESSAGE_NAME_ERROR, data)?;
        Ok(Box::new(Error {
            message_type: Value::Int(fields.int()?),
            request_id: fields.int()?,
            options: fields.dict()?,
            uri: fields.str()?,
            payload: fields.payload()?,
        }))
    }
}
