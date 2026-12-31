//! Requests that a router sends to a subscription guard.
use crate::{
    HashMap,
    messages::{schema::MAX_ID, types::Value},
};
use alloc::string::String;

/// A request that a subscription guard decides on. The router supplies the identity, so the
/// requesting session cannot forge it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SubscriptionGuardRequest {
    /// The exact topic.
    pub topic: String,
    pub session_id: i64,
    pub authid: String,
    pub authrole: String,
}

impl SubscriptionGuardRequest {
    /// Read the request from the keyword arguments of an invocation. Returns `None` if a field is
    /// missing, has another type or is not a valid session ID.
    pub fn from_kwargs(mut kwargs: HashMap<String, Value>) -> Option<Self> {
        let session_id = match kwargs.remove("session")? {
            Value::Int(id) => id,
            Value::UInt(id) => i64::try_from(id).ok()?,
            _ => return None,
        };
        if !(1..=MAX_ID).contains(&session_id) {
            return None;
        }
        let mut text = |key: &str| match kwargs.remove(key) {
            Some(Value::Str(text)) => Some(text),
            _ => None,
        };
        Some(Self {
            topic: text("topic")?,
            session_id,
            authid: text("authid")?,
            authrole: text("authrole")?,
        })
    }
}
