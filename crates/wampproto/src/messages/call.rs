use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;
use messages::message::{Field, Message, Wire};
use messages::payload::Payload;
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_CALL: Value = Value::Int(48);
pub const MESSAGE_NAME_CALL: &str = "CALL";

#[derive(Debug)]
pub struct Call {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub procedure: String,
    pub payload: Payload,
}

impl Message for Call {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_CALL
    }

    fn payload(&self) -> Option<&Payload> {
        Some(&self.payload)
    }

    fn payload_mut(&mut self) -> Option<&mut Payload> {
        Some(&mut self.payload)
    }

    fn wire(&self) -> Wire<'_> {
        let mut wire = smallvec::smallvec![
            Field::Int(48),
            Field::Int(self.request_id),
            Field::Dict(&self.options),
            Field::Str(&self.procedure),
        ];
        self.payload.push_wire(&mut wire);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_CALL, data)?;
        Ok(Box::new(Call {
            request_id: fields.int()?,
            options: fields.dict()?,
            procedure: fields.str()?,
            payload: fields.payload()?,
        }))
    }
}
