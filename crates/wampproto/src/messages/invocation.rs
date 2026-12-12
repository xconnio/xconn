use crate::messages;
use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;
use std::option::Option;

pub const MESSAGE_TYPE_INVOCATION: Value = Value::Int(68);
pub const MESSAGE_NAME_INVOCATION: &str = "INVOCATION";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 6,
    name: MESSAGE_NAME_INVOCATION,
};

#[derive(Debug)]
pub struct Invocation {
    pub request_id: i64,
    pub registration_id: i64,
    pub details: HashMap<String, Value>,
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

impl Message for Invocation {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_INVOCATION
    }

    fn wire(&self) -> Vec<Field<'_>> {
        let mut wire = vec![
            Field::Int(68),
            Field::Int(self.request_id),
            Field::Int(self.registration_id),
            Field::Dict(&self.details),
        ];
        crate::messages::message::push_payload(&mut wire, &self.args, &self.kwargs);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Invocation {
            request_id: fields.int()?,
            registration_id: fields.int()?,
            details: fields.dict()?,
            args: fields.args()?,
            kwargs: fields.kwargs()?,
        }))
    }
}
