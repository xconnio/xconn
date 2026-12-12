use crate::messages;
use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;

pub const MESSAGE_TYPE_SUBSCRIBE: Value = Value::Int(32);
pub const MESSAGE_NAME_SUBSCRIBE: &str = "SUBSCRIBE";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 4,
    name: MESSAGE_NAME_SUBSCRIBE,
};

#[derive(Debug)]
pub struct Subscribe {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub topic: String,
}

impl Message for Subscribe {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_SUBSCRIBE
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![
            Field::Int(32),
            Field::Int(self.request_id),
            Field::Dict(&self.options),
            Field::Str(&self.topic),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Subscribe {
            request_id: fields.int()?,
            options: fields.dict()?,
            topic: fields.str()?,
        }))
    }
}
