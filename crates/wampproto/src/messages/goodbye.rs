use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_GOODBYE: Value = Value::Int(6);
pub const MESSAGE_NAME_GOODBYE: &str = "GOODBYE";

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

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![Field::Int(6), Field::Dict(&self.details), Field::Str(&self.reason)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_GOODBYE, data)?;
        Ok(Box::new(Goodbye {
            details: fields.dict()?,
            reason: fields.str()?,
        }))
    }
}
