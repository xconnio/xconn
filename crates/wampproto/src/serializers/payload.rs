//! Payload envelopes shared by language bindings and static serializers.
use super::codec::Codec;
use crate::messages::types::{ByteArray, Error, Value};
use std::collections::HashMap;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Payload {
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

fn codec(id: u8) -> Result<Codec, Error> {
    Codec::from_id(id).ok_or_else(|| Error::new("unknown payload serializer"))
}

pub fn encode(id: u8, payload: &Payload) -> Result<Option<Vec<u8>>, Error> {
    let args = payload.args.as_deref().unwrap_or_default();
    let kwargs = payload.kwargs.as_ref();

    if args.is_empty() && kwargs.is_none_or(HashMap::is_empty) {
        return Ok(None);
    }

    if id == 0 {
        return match args {
            [Value::Bytes(v)] if kwargs.is_none_or(HashMap::is_empty) => Ok(Some(v.0.clone())),
            _ => Err(Error::new("serializer 0 requires one binary argument")),
        };
    }

    let mut fields = vec![Value::List(args.to_vec())];

    if let Some(kwargs) = kwargs.filter(|v| !v.is_empty()) {
        fields.push(Value::Dict(kwargs.clone()));
    }

    Ok(Some(codec(id)?.encode(&Value::List(fields))?))
}

pub fn decode(id: u8, data: &[u8]) -> Result<Payload, Error> {
    if id == 0 {
        return Ok(Payload {
            args: Some(vec![Value::Bytes(ByteArray(data.to_vec()))]),
            kwargs: None,
        });
    }

    let fields: Vec<Value> = codec(id)?.decode(data)?;

    if fields.len() > 2 {
        return Err(Error::new("too many payload fields"));
    }

    let mut fields = fields.into_iter();
    let args = match fields.next() {
        Some(Value::List(v)) => Some(v),
        None => None,
        _ => return Err(Error::new("payload args must be an array")),
    };
    let kwargs = match fields.next() {
        Some(Value::Dict(v)) => Some(v),
        None => None,
        _ => return Err(Error::new("payload kwargs must be a dictionary")),
    };
    Ok(Payload { args, kwargs })
}
