use crate::messages;
use alloc::{boxed::Box, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_UNREGISTER: Value = Value::Int(66);
pub const MESSAGE_NAME_UNREGISTER: &str = "UNREGISTER";

#[derive(Debug)]
pub struct Unregister {
    pub request_id: i64,
    pub registration_id: i64,
}

impl Message for Unregister {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_UNREGISTER
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![
            Field::Int(66),
            Field::Int(self.request_id),
            Field::Int(self.registration_id),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_UNREGISTER, data)?;
        Ok(Box::new(Unregister {
            request_id: fields.int()?,
            registration_id: fields.int()?,
        }))
    }
}
