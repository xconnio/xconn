use crate::messages;
use messages::message::Message;
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;
use std::any::Any;
use std::collections::HashMap;
use std::option::Option;

pub const MESSAGE_TYPE_EVENT: Value = Value::Int(36);
pub const MESSAGE_NAME_EVENT: &str = "EVENT";

const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 4,
    max_length: 6,
    name: MESSAGE_NAME_EVENT,
};

#[derive(Debug)]
pub struct Event {
    pub subscription_id: i64,
    pub publication_id: i64,
    pub details: HashMap<String, Value>,
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

impl Message for Event {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_EVENT
    }

    fn marshal(&self) -> Vec<Value> {
        crate::messages::schema::marshal_values(
            36,
            [
                ("subscription_id", Value::Int(self.subscription_id)),
                ("publication_id", Value::Int(self.publication_id)),
                ("details", Value::Dict(self.details.clone())),
                ("args", self.args.clone().map(Value::List).unwrap_or(Value::Null)),
                ("kwargs", self.kwargs.clone().map(Value::Dict).unwrap_or(Value::Null)),
            ],
        )
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        Ok(Box::new(Event {
            subscription_id: fields.int()?,
            publication_id: fields.int()?,
            details: fields.dict()?,
            args: fields.args()?,
            kwargs: fields.kwargs()?,
        }))
    }
}
