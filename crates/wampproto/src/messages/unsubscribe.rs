use crate::messages;
use alloc::{boxed::Box, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_UNSUBSCRIBE: Value = Value::Int(34);
pub const MESSAGE_NAME_UNSUBSCRIBE: &str = "UNSUBSCRIBE";

#[derive(Debug)]
pub struct Unsubscribe {
    pub request_id: i64,
    pub subscription_id: i64,
}

impl Message for Unsubscribe {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_UNSUBSCRIBE
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![
            Field::Int(34),
            Field::Int(self.request_id),
            Field::Int(self.subscription_id),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_UNSUBSCRIBE, data)?;
        Ok(Box::new(Unsubscribe {
            request_id: fields.int()?,
            subscription_id: fields.int()?,
        }))
    }
}
