use std::collections::HashMap;

pub type EventFn = fn(Event);
pub type RegisterFn = fn(Invocation) -> RpcResult;

#[derive(Debug)]
pub(crate) struct SubscribeRequest {
    pub(super) topic: String,
    pub(super) options: HashMap<String, Value>,
    pub(super) callback: EventFn,
}

impl SubscribeRequest {
    pub fn new<S: Into<String>>(topic: S, callback: EventFn) -> Self {
        Self {
            topic: topic.into(),
            options: Default::default(),
            callback,
        }
    }

    pub fn with_option<T: Into<Value>>(mut self, key: &str, value: T) -> Self {
        self.options.insert(key.to_string(), value.into());
        self
    }

    pub fn with_options(mut self, options: HashMap<String, Value>) -> Self {
        self.options = options;
        self
    }
}

#[derive(Debug)]
pub(crate) struct RegisterRequest {
    pub(super) procedure: String,
    pub(super) options: HashMap<String, Value>,
    pub(super) callback: RegisterFn,
}

impl RegisterRequest {
    pub fn new<S: Into<String>>(procedure: S, callback: RegisterFn) -> Self {
        Self {
            procedure: procedure.into(),
            options: Default::default(),
            callback,
        }
    }

    pub fn with_option<T: Into<Value>>(mut self, key: &str, value: T) -> Self {
        self.options.insert(key.to_string(), value.into());
        self
    }

    pub fn with_options(mut self, options: HashMap<String, Value>) -> Self {
        self.options = options;
        self
    }
}

use crate::RpcResult;
pub use crate::common::types::*;
