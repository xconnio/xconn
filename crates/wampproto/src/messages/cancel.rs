use crate::HashMap;
use crate::messages;
use alloc::{boxed::Box, string::String, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_CANCEL: Value = Value::Int(49);
pub const MESSAGE_NAME_CANCEL: &str = "CANCEL";

#[derive(Debug)]
pub struct Cancel {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
}

impl Message for Cancel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_CANCEL
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![Field::Int(49), Field::Int(self.request_id), Field::Dict(&self.options)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_CANCEL, data)?;
        Ok(Box::new(Cancel {
            request_id: fields.int()?,
            options: fields.dict()?,
        }))
    }
}
