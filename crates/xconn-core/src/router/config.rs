use super::{HISTORY, PROBE};
use crate::guard;
use std::{collections::HashMap, sync::Arc};
use wampproto::{
    authenticators::server::{AnonymousAuthenticator, AuthRequest, AuthResponse, ServerAuthenticator},
    messages::{
        call::Call,
        message::Message,
        publish::Publish,
        register::Register,
        subscribe::Subscribe,
        types::{Error as AuthenticationError, Value},
    },
    types::SessionDetails,
};

pub use wampproto::broker::{EventHistory, HistoryRule};
pub use wampproto::routing::MatchPolicy;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Action {
    Publish,
    Subscribe,
    Register,
    Call,
    History,
    Probe,
    /// Decide who may subscribe. Granting it to any role makes a guard's approval a requirement
    /// for every subscriber to the topics it covers. [`Permission::all`] leaves it out, and the
    /// authorizer cannot grant it.
    Guard,
}

pub struct AuthorizationRequest<'a> {
    pub action: Action,
    pub uri: &'a str,
    pub matching: MatchPolicy,
    pub(super) message: &'a dyn Message,
}

impl<'a> AuthorizationRequest<'a> {
    pub(super) fn from_message(message: &'a dyn Message) -> Option<(Self, i64)> {
        let any = message.as_any();
        let (action, uri, id, policy) = if let Some(m) = any.downcast_ref::<Publish>() {
            (Action::Publish, &m.topic, m.request_id, None)
        } else if let Some(m) = any.downcast_ref::<Subscribe>() {
            (Action::Subscribe, &m.topic, m.request_id, m.options.get("match"))
        } else if let Some(m) = any.downcast_ref::<Call>() {
            if m.procedure == HISTORY || m.procedure == PROBE {
                return None;
            }
            (Action::Call, &m.procedure, m.request_id, None)
        } else {
            let m = any.downcast_ref::<Register>()?;
            (Action::Register, &m.procedure, m.request_id, m.options.get("match"))
        };
        // The broker and dealer reject unknown policies before installing a pattern.
        let matching = match policy {
            Some(Value::Str(value)) => MatchPolicy::parse(value).unwrap_or(MatchPolicy::Exact),
            _ => MatchPolicy::Exact,
        };
        Some((
            Self {
                action,
                uri,
                matching,
                message,
            },
            id,
        ))
    }

    /// The topic pattern of a guard's procedure, which follows other rules than ordinary ones.
    pub(super) fn guard_pattern(&self) -> Option<&'a str> {
        matches!(self.action, Action::Register | Action::Call)
            .then(|| self.uri.strip_prefix(guard::PROCEDURE))
            .flatten()
    }

    pub(super) fn allowed_by(&self, roles: &HashMap<String, Vec<Permission>>, role: &str) -> bool {
        roles.get(role).is_some_and(|rules| {
            rules
                .iter()
                .any(|p| p.allows_pattern(self.action, self.uri, self.matching))
        })
    }

    /// The original message, for policies that inspect options or arguments.
    pub fn message(&self) -> &dyn Message {
        self.message
    }
}

pub type AuthenticationFactory = Arc<dyn Fn() -> Box<dyn ServerAuthenticator> + Send + Sync>;
/// The router calls the authorizer only when no role permission grants access.
pub type Authorizer = Arc<dyn Fn(&SessionDetails, &AuthorizationRequest<'_>) -> bool + Send + Sync>;

/// A realm authentication policy that can call services without blocking the router.
#[async_trait::async_trait]
pub trait AsyncAuthenticator: Send + Sync {
    /// Allowed methods for the identity proposed in HELLO.
    fn methods(&self, realm: &str, authid: &str) -> Vec<String>;

    async fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, AuthenticationError>;
}

/// Handle network join requests for unknown realms.
#[async_trait::async_trait]
pub trait RealmResolver: AsyncAuthenticator {
    /// Return false to reject the join with `no_such_realm`.
    fn handles(&self, realm: &str) -> bool;

    /// After authentication, add the realm with [`Router::add_realm`](super::Router::add_realm) or reject the join.
    async fn resolve(&self, details: &SessionDetails) -> Result<(), AuthenticationError>;
}

/// The hook runs under the realm lock. Defer calls back into the router.
pub type LeaveHook = Arc<dyn Fn(&SessionDetails) + Send + Sync>;

#[derive(Clone, Debug)]
pub struct Permission {
    pub uri: String,
    pub matching: MatchPolicy,
    pub(super) actions: Vec<Action>,
}

impl Permission {
    pub fn new(uri: impl Into<String>, matching: MatchPolicy) -> Self {
        Self {
            uri: uri.into(),
            matching,
            actions: Vec::new(),
        }
    }

    pub fn exact(uri: impl Into<String>) -> Self {
        Self::new(uri, MatchPolicy::Exact)
    }

    pub fn prefix(uri: impl Into<String>) -> Self {
        Self::new(uri, MatchPolicy::Prefix)
    }

    pub fn wildcard(uri: impl Into<String>) -> Self {
        Self::new(uri, MatchPolicy::Wildcard)
    }

    /// Add actions to this permission. New permissions grant no actions.
    pub fn allow(mut self, actions: impl IntoIterator<Item = Action>) -> Self {
        for action in actions {
            if !self.actions.contains(&action) {
                self.actions.push(action);
            }
        }
        self
    }

    /// Every action but [`Action::Guard`], on every URI.
    pub fn all() -> Self {
        Self::prefix("").allow([
            Action::Publish,
            Action::Subscribe,
            Action::Register,
            Action::Call,
            Action::History,
            Action::Probe,
        ])
    }

    pub fn allows(&self, action: Action, uri: &str) -> bool {
        self.allows_pattern(action, uri, MatchPolicy::Exact)
    }

    pub(super) fn allows_pattern(&self, action: Action, uri: &str, policy: MatchPolicy) -> bool {
        self.actions.contains(&action) && self.matching.covers(&self.uri, policy, uri)
    }
}

#[derive(Clone)]
pub struct RealmConfig {
    pub authentication: AuthenticationFactory,
    pub roles: HashMap<String, Vec<Permission>>,
    pub authorizer: Option<Authorizer>,
    pub meta_api: bool,
    pub disclose_caller: bool,
    pub disclose_publisher: bool,
    /// Topics whose events are kept for `io.xconn.history` and `wamp.subscription.get_events`.
    /// Disabled by default.
    pub event_history: EventHistory,
}

impl Default for RealmConfig {
    fn default() -> Self {
        Self {
            authentication: Arc::new(|| Box::new(AnonymousAuthenticator)),
            roles: HashMap::from([
                ("anonymous".into(), vec![Permission::all()]),
                ("trusted".into(), vec![Permission::all()]),
            ]),
            authorizer: None,
            meta_api: false,
            disclose_caller: false,
            disclose_publisher: false,
            event_history: EventHistory::default(),
        }
    }
}
