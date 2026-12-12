use crate::messages;
use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;
use std::option::Option;

pub const MESSAGE_TYPE_PUBLISH: Value = Value::Int(16);
pub const MESSAGE_NAME_PUBLISH: &str = "PUBLISH";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 6,
    name: MESSAGE_NAME_PUBLISH,
};

#[derive(Debug)]
pub struct Publish {
    pub request_id: i64,
    pub options: HashMap<String, Value>,
    pub topic: String,
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

impl Message for Publish {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_PUBLISH
    }

    fn wire(&self) -> Vec<Field<'_>> {
        let mut wire = vec![
            Field::Int(16),
            Field::Int(self.request_id),
            Field::Dict(&self.options),
            Field::Str(&self.topic),
        ];
        crate::messages::message::push_payload(&mut wire, &self.args, &self.kwargs);
        wire
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Publish {
            request_id: fields.int()?,
            options: fields.dict()?,
            topic: fields.str()?,
            args: fields.args()?,
            kwargs: fields.kwargs()?,
        }))
    }
}
