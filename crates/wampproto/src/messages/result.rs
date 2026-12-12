use crate::messages;
use messages::message::Message;
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;
use std::option::Option;

pub const MESSAGE_TYPE_RESULT: Value = Value::Int(50);
pub const MESSAGE_NAME_RESULT: &str = "RESULT";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 5,
    name: MESSAGE_NAME_RESULT,
};

#[derive(Debug)]
pub struct Result_ {
    pub request_id: i64,
    pub details: HashMap<String, Value>,
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

impl Message for Result_ {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_RESULT
    }

    fn marshal(&self) -> Vec<Value> {
        crate::messages::schema::marshal_values(
            50,
            [
                ("request_id", Value::Int(self.request_id)),
                ("details", Value::Dict(self.details.clone())),
                ("args", self.args.clone().map(Value::List).unwrap_or(Value::Null)),
                ("kwargs", self.kwargs.clone().map(Value::Dict).unwrap_or(Value::Null)),
            ],
        )
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Result_ {
            request_id: fields.int()?,
            details: fields.dict()?,
            args: fields.args()?,
            kwargs: fields.kwargs()?,
        }))
    }
}
