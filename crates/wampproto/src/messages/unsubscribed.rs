use crate::messages;
use alloc::{boxed::Box, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_UNSUBSCRIBED: Value = Value::Int(35);
pub const MESSAGE_NAME_UNSUBSCRIBED: &str = "UNSUBSCRIBED";

#[derive(Debug)]
pub struct Unsubscribed {
    pub request_id: i64,
}

impl Message for Unsubscribed {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_UNSUBSCRIBED
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![Field::Int(35), Field::Int(self.request_id)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_UNSUBSCRIBED, data)?;
        Ok(Box::new(Unsubscribed {
            request_id: fields.int()?,
        }))
    }
}
