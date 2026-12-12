use crate::messages;
use std::any::Any;
use std::collections::HashMap;

use messages::message::{Field, Message};
use messages::types::{Error, Value};
use messages::validator::ValidationSpec;

pub const MESSAGE_TYPE_WELCOME: Value = Value::Int(2);
pub const MESSAGE_NAME_WELCOME: &str = "WELCOME";

pub const VALIDATION_SPEC: ValidationSpec = ValidationSpec {
    min_length: 3,
    max_length: 3,
    name: MESSAGE_NAME_WELCOME,
};

#[derive(Debug)]
pub struct Welcome {
    pub session_id: i64,
    pub realm: String,
    pub authid: String,
    pub auth_role: String,
    pub details: HashMap<String, Value>,
}

impl Message for Welcome {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn message_type(&self) -> Value {
        MESSAGE_TYPE_WELCOME
    }

    fn wire(&self) -> Vec<Field<'_>> {
        vec![Field::Int(2), Field::Int(self.session_id), Field::Dict(&self.details)]
    }

    fn parse(data: Vec<Value>) -> Result<Box<dyn Message>, Error> {
        let mut fields = VALIDATION_SPEC.fields(data)?;
        let session_id = fields.int()?;
        let details = fields.dict()?;

        let text = |key: &str, required: bool| match details.get(key) {
            Some(Value::Str(s)) => Ok(s.clone()),
            // Some routers omit realm from WELCOME; the one sent in HELLO applies.
            None => Ok(String::new()),
            Some(Value::Null) if !required => Ok(String::new()),
            Some(v) => Err(Error::new(format!("Invalid type for '{key}': {v:?}"))),
        };
        let realm = text("realm", true)?;
        let authid = text("authid", false)?;
        let auth_role = text("authrole", false)?;

        Ok(Box::new(Welcome {
            session_id,
            realm,
            authid,
            auth_role,
            details,
        }))
    }
}
