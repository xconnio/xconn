use crate::messages;
use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;
use std::option::Option;

pub const MESSAGE_TYPE_ABORT: Value = Value::Int(3);
pub const MESSAGE_NAME_ABORT: &str = "ABORT";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 5,
    name: MESSAGE_NAME_ABORT,
};

#[derive(Debug)]
pub struct Abort {
    pub details: HashMap<String, Value>,
    pub reason: String,
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

impl Message for Abort {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_ABORT
    }

    fn wire(&self) -> Vec<Field<'_>> {
        let mut wire = vec![Field::Int(3), Field::Dict(&self.details), Field::Str(&self.reason)];
        crate::messages::message::push_payload(&mut wire, &self.args, &self.kwargs);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Abort {
            details: fields.dict()?,
            reason: fields.str()?,
            args: fields.args()?,
            kwargs: fields.kwargs()?,
        }))
    }
}
