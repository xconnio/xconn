use crate::messages;
use std::any::Any;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_UNSUBSCRIBED: Value = Value::Int(35);
pub const MESSAGE_NAME_UNSUBSCRIBED: &str = "UNSUBSCRIBED";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 2,
    max_length: 2,
    name: MESSAGE_NAME_UNSUBSCRIBED,
};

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

    fn wire(&self) -> Vec<Field<'_>> {
        vec![Field::Int(35), Field::Int(self.request_id)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Unsubscribed {
            request_id: fields.int()?,
        }))
    }
}
