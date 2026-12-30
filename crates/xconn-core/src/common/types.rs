use std::collections::HashMap;
use std::fmt;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, Weak};
pub use wampproto::history::HistoricalEvent;
use wampproto::messages::call::Call;
use wampproto::messages::payload::Payload;
use wampproto::messages::publish::Publish;
pub use wampproto::messages::types::Value;
pub use wampproto::serializers::{codec::Codec, serializer::Serializer};

#[derive(Debug)]
pub struct Error {
    pub message: String,
    pub application: Option<WampError>,
}

impl Error {
    pub fn application(error: WampError) -> Self {
        Self {
            message: error.uri.clone(),
            application: Some(error),
        }
    }

    pub fn new<T: Into<String>>(msg: T) -> Self {
        Error {
            message: msg.into(),
            application: None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for Error {}

#[derive(Debug, Clone)]
pub struct SessionDetails {
    id: i64,
    realm: String,
    authid: String,
    auth_role: String,
    auth_method: String,
    auth_extra: HashMap<String, Value>,
    roles: Arc<HashMap<String, Value>>,
    created_at: String,
}

/// Sessions with the same router get equal roles, so each shares the previous session's copy.
fn shared_roles(roles: &HashMap<String, Value>) -> Arc<HashMap<String, Value>> {
    static LAST: Mutex<Weak<HashMap<String, Value>>> = Mutex::new(Weak::new());
    let mut last = LAST.lock().unwrap_or_else(|err| err.into_inner());
    if let Some(shared) = last.upgrade().filter(|shared| **shared == *roles) {
        return shared;
    }

    let roles = Arc::new(roles.clone());
    *last = Arc::downgrade(&roles);
    roles
}

impl SessionDetails {
    pub fn new(id: i64, realm: String, authid: String, auth_role: String) -> Self {
        Self {
            id,
            realm,
            authid,
            auth_role,
            auth_method: String::new(),
            auth_extra: HashMap::new(),
            roles: Arc::default(),
            created_at: String::new(),
        }
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn realm(&self) -> String {
        self.realm.clone()
    }

    pub fn authid(&self) -> String {
        self.authid.clone()
    }

    pub fn auth_role(&self) -> String {
        self.auth_role.clone()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct OutgoingRequest {
    uri: String,
    pub(crate) options: HashMap<String, Value>,
    pub(crate) args: Option<Vec<Value>>,
    pub(crate) kwargs: Option<HashMap<String, Value>>,
}

impl OutgoingRequest {
    pub fn new<S: Into<String>>(uri: S) -> Self {
        Self {
            uri: uri.into(),
            args: Default::default(),
            kwargs: Default::default(),
            options: Default::default(),
        }
    }

    pub(crate) fn option(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.options.insert(key.to_owned(), value.into());
        self
    }

    pub(crate) fn into_call(self, request_id: i64) -> Call {
        Call {
            request_id,
            options: self.options,
            procedure: self.uri,
            payload: Payload::new(self.args, self.kwargs),
        }
    }

    pub(crate) fn into_publish(self, request_id: i64) -> Publish {
        Publish {
            request_id,
            options: self.options,
            topic: self.uri,
            payload: Payload::new(self.args, self.kwargs),
        }
    }
}

#[derive(Debug, Clone)]
pub struct _IncomingRequest {
    pub args: Vec<Value>,
    pub kwargs: HashMap<String, Value>,
    pub details: HashMap<String, Value>,
}

pub type Invocation = _IncomingRequest;
pub type Event = _IncomingRequest;

/// A payload shared by invocation replies and received RPC results.
#[derive(Debug, Default)]
pub struct Result {
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
    pub details: HashMap<String, Value>,
    pub error: Option<WampError>,
}

impl Result {
    pub fn is_progress(&self) -> bool {
        self.details.get("progress") == Some(&Value::Bool(true))
    }

    pub fn new(args: Vec<Value>, kwargs: HashMap<String, Value>) -> Self {
        Self {
            args: Some(args),
            kwargs: Some(kwargs),
            ..Default::default()
        }
    }

    pub fn args(args: Vec<Value>) -> Self {
        Self {
            args: Some(args),
            ..Default::default()
        }
    }

    pub fn arg(value: impl Into<Value>) -> Self {
        Self::args(vec![value.into()])
    }

    pub fn kwargs(kwargs: HashMap<String, Value>) -> Self {
        Self {
            kwargs: Some(kwargs),
            ..Default::default()
        }
    }

    pub fn kwarg(key: &str, value: impl Into<Value>) -> Self {
        Self::kwargs(HashMap::from([(key.to_owned(), value.into())]))
    }

    pub fn error(uri: &str) -> Self {
        Self {
            error: Some(WampError {
                uri: uri.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
}

#[derive(Debug, Default)]
pub struct SubscribeResponse {
    pub subscription_id: i64,
    pub error: Option<WampError>,
}

#[derive(Debug, Default)]
pub struct WampError {
    pub uri: String,
    pub args: Option<Vec<Value>>,
    pub kwargs: Option<HashMap<String, Value>>,
}

#[derive(Debug, Default)]
pub struct PublishResponse {
    pub error: Option<WampError>,
}

#[derive(Debug, Default)]
pub struct RegisterResponse {
    pub registration_id: i64,
    pub error: Option<WampError>,
}

impl From<wampproto::messages::types::Error> for Error {
    fn from(value: wampproto::messages::types::Error) -> Self {
        Self::new(value.message)
    }
}

impl SessionDetails {
    pub fn from_protocol(details: &wampproto::types::SessionDetails) -> Self {
        Self {
            id: details.id,
            realm: details.realm.clone(),
            authid: details.authid.clone(),
            auth_role: details.auth_role.clone(),
            auth_method: details.auth_method.clone(),
            auth_extra: details.auth_extra.clone(),
            roles: shared_roles(&details.roles),
            created_at: details.created_at.clone(),
        }
    }

    pub fn auth_method(&self) -> &str {
        &self.auth_method
    }

    pub fn auth_extra(&self) -> &HashMap<String, Value> {
        &self.auth_extra
    }

    pub fn roles(&self) -> &HashMap<String, Value> {
        &self.roles
    }

    pub fn created_at(&self) -> &str {
        &self.created_at
    }
}

impl Result {
    /// Leave a progressive invocation open without producing a final reply.
    pub fn no_result() -> Self {
        Self::error("io.xconn.no_result")
    }
}

/// Options for an owned progressive RPC. Zero timeout disables the deadline.
#[derive(Debug, Clone, Copy)]
pub struct StreamOptions {
    pub progressive_input: bool,
    /// Request intermediate results in addition to the final result.
    pub progressive_results: bool,
    pub buffer_size: usize,
    pub timeout: Option<std::time::Duration>,
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            progressive_input: false,
            progressive_results: true,
            buffer_size: 32,
            timeout: None,
        }
    }
}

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
    pub(crate) fn from_kwargs(mut kwargs: HashMap<String, Value>) -> Option<Self> {
        let session_id = match kwargs.remove("session")? {
            Value::Int(id) => id,
            Value::UInt(id) => i64::try_from(id).ok()?,
            _ => return None,
        };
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
