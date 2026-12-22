use crate::messages;
use alloc::{boxed::Box, vec::Vec};
use core::any::Any;

use messages::message::{Field, Message, Wire};
use messages::types::{Error, Value};
use messages::validator::Fields;

pub const MESSAGE_TYPE_PUBLISHED: Value = Value::Int(17);
pub const MESSAGE_NAME_PUBLISHED: &str = "PUBLISHED";

#[derive(Debug)]
pub struct Published {
    pub request_id: i64,
    pub publication_id: i64,
}

impl Message for Published {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_PUBLISHED
    }

    fn wire(&self) -> Wire<'_> {
        smallvec::smallvec![
            Field::Int(17),
            Field::Int(self.request_id),
            Field::Int(self.publication_id),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = Fields::parse(MESSAGE_NAME_PUBLISHED, data)?;
        Ok(Box::new(Published {
            request_id: fields.int()?,
            publication_id: fields.int()?,
        }))
    }
}
