use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;
use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_SUBSCRIBE: Value = Value::Int(32);
pub const MESSAGE_NAME_SUBSCRIBE: &str = "SUBSCRIBE";

#[derive(Debug)]
pub struct Subscribe {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub topic: String,
}

impl Message for Subscribe {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_SUBSCRIBE
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![
            Field::Int(32),
            Field::Int(self.request_id),
            Field::Dict(&self.options),
            Field::Str(&self.topic),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_SUBSCRIBE, data)?;
        Ok(Box::new(Subscribe {
            request_id: fields.int()?,
            options: fields.dict()?,
            topic: fields.str()?,
        }))
    }
}
