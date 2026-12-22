use crate::HashMap;
use crate::messages::types::{Error, Value};
use alloc::{format, string::String, vec::Vec};

/// Moves the fields of a validated message out in wire order.
pub(super) struct Fields {
    values: alloc::vec::IntoIter<Value>,
    name: &'static str,
}

impl Fields {
    pub fn parse(name: &'static str, data: Vec<Value>) -> Result<Self, Error> {
        let schema = super::schema::named(name).ok_or_else(|| Error::new(format!("unknown message {name}")))?;
        schema.validate(&data).map_err(|errors| Error::new(errors.join("; ")))?;
        let mut values = data.into_iter();
        values.next();
        Ok(Self { values, name })
    }

    fn err_invalid_message(&self) -> Error {
        Error::new(format!("{} received invalid message format", self.name))
    }

    pub fn int(&mut self) -> Result<i64, Error> {
        match self.values.next() {
            Some(Value::Int(value)) => Ok(value),
            _ => Err(self.err_invalid_message()),
        }
    }

    pub fn str(&mut self) -> Result<String, Error> {
        match self.values.next() {
            Some(Value::Str(value)) => Ok(value),
            _ => Err(self.err_invalid_message()),
        }
    }

    pub fn dict(&mut self) -> Result<HashMap<String, Value>, Error> {
        match self.values.next() {
            Some(Value::Dict(value)) => Ok(value),
            _ => Err(self.err_invalid_message()),
        }
    }

    pub fn args(&mut self) -> Result<Option<Vec<Value>>, Error> {
        match self.values.next() {
            Some(Value::List(value)) => Ok(Some(value)),
            None => Ok(None),
            _ => Err(self.err_invalid_message()),
        }
    }

    pub fn kwargs(&mut self) -> Result<Option<HashMap<String, Value>>, Error> {
        match self.values.next() {
            Some(Value::Dict(value)) => Ok(Some(value)),
            None => Ok(None),
            _ => Err(self.err_invalid_message()),
        }
    }

    pub fn payload(&mut self) -> Result<crate::messages::payload::Payload, Error> {
        Ok(crate::messages::payload::Payload::new(self.args()?, self.kwargs()?))
    }
}
