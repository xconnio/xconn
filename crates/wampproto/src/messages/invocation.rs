use crate::messages;
use messages::message::Message;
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

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_INVOCATION
    }

    fn marshal(&self) -> Vec<Value> {
        crate::messages::schema::marshal_values(
            68,
            [
                ("request_id", Value::Int(self.request_id)),
                ("registration_id", Value::Int(self.registration_id)),
                ("details", Value::Dict(self.details.clone())),
                ("args", self.args.clone().map(Value::List).unwrap_or(Value::Null)),
                ("kwargs", self.kwargs.clone().map(Value::Dict).unwrap_or(Value::Null)),
            ],
        )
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
