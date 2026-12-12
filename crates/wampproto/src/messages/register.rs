use crate::messages;
use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;

pub const MESSAGE_TYPE_REGISTER: Value = Value::Int(64);
pub const MESSAGE_NAME_REGISTER: &str = "REGISTER";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 4,
    name: MESSAGE_NAME_REGISTER,
};

#[derive(Debug)]
pub struct Register {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub procedure: String,
}

impl Message for Register {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_REGISTER
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![
            Field::Int(64),
            Field::Int(self.request_id),
            Field::Dict(&self.options),
            Field::Str(&self.procedure),
        ]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Register {
            request_id: fields.int()?,
            options: fields.dict()?,
            procedure: fields.str()?,
        }))
    }
}
