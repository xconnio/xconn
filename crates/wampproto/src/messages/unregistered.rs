use crate::messages;
use alloc::{boxed::Box, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_UNREGISTERED: Value = Value::Int(67);
pub const MESSAGE_NAME_UNREGISTERED: &str = "UNREGISTERED";

#[derive(Debug)]
pub struct Unregistered {
    pub request_id: i64,
}

impl Message for Unregistered {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_UNREGISTERED
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![Field::Int(67), Field::Int(self.request_id)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_UNREGISTERED, data)?;
        Ok(Box::new(Unregistered {
            request_id: fields.int()?,
        }))
    }
}
