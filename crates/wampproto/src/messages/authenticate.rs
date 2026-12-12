use crate::messages;
use std::any::Any;
use std::collections::HashMap;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_AUTHENTICATE: Value = Value::Int(5);
pub const MESSAGE_NAME_AUTHENTICATE: &str = "AUTHENTICATE";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_AUTHENTICATE,
};

#[derive(Debug)]
pub struct Authenticate {
    pub signature: String,
    pub extra: HashMap<String, Value>,
}

impl Message for Authenticate {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_AUTHENTICATE
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![Field::Int(5), Field::Str(&self.signature), Field::Dict(&self.extra)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Authenticate {
            signature: fields.str()?,
            extra: fields.dict()?,
        }))
    }
}
