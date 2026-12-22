use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_CHALLENGE: Value = Value::Int(4);
pub const MESSAGE_NAME_CHALLENGE: &str = "CHALLENGE";

#[derive(Debug)]
pub struct Challenge {
    pub auth_method: String,
    pub extra: HashMap<String, Value>,
}

impl Message for Challenge {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_CHALLENGE
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![Field::Int(4), Field::Str(&self.auth_method), Field::Dict(&self.extra)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_CHALLENGE, data)?;
        Ok(Box::new(Challenge {
            auth_method: fields.str()?,
            extra: fields.dict()?,
        }))
    }
}
