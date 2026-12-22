use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_AUTHENTICATE: Value = Value::Int(5);
pub const MESSAGE_NAME_AUTHENTICATE: &str = "AUTHENTICATE";

#[derive(Debug)]
pub struct Authenticate {
    pub signature: String,
    pub extra: HashMap<String, Value>,
}

impl Message for Authenticate {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_AUTHENTICATE
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![Field::Int(5), Field::Str(&self.signature), Field::Dict(&self.extra)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_AUTHENTICATE, data)?;
        Ok(Box::new(Authenticate {
            signature: fields.str()?,
            extra: fields.dict()?,
        }))
    }
}
