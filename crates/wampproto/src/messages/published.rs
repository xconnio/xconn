use crate::messages;
use std::any::Any;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_PUBLISHED: Value = Value::Int(17);
pub const MESSAGE_NAME_PUBLISHED: &str = "PUBLISHED";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_PUBLISHED,
};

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

    fn wire(&self) -> Vec<Field<'_>> {
        vec![
            Field::Int(17),
            Field::Int(self.request_id),
            Field::Int(self.publication_id),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Published {
            request_id: fields.int()?,
            publication_id: fields.int()?,
        }))
    }
}
