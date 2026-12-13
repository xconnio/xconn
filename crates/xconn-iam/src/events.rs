use crate::model::{Account, Principal, Resource, Role};
use crate::service::{DEFAULT_PREFIX, account_value, principal_value};
use async_trait::async_trait;
use std::collections::HashMap;
use xconn::{Value, session::Session};

/// Called after a change is stored. Implementations should not fail the change, so
/// nothing is returned.
#[async_trait]
pub trait Events: Send + Sync {
    async fn principal_added(&self, _account: &Account, _principal: &Principal) {}
    async fn principal_removed(&self, _account: &Account, _principal: &Principal) {}
    /// `principals` are the keys the account had.
    async fn account_deleted(&self, _account: &Account, _principals: &[Principal]) {}
    async fn resource_updated(&self, _old: &Resource, _new: &Resource) {}
    /// Also for each resource an account owned when it is deleted.
    async fn resource_deleted(&self, _resource: &Resource) {}
    /// `role` is None when the access was revoked.
    async fn access_changed(&self, _resource: &Resource, _account: &Account, _role: Option<Role>) {}
}

pub(crate) struct NoEvents;

impl Events for NoEvents {}

/// Publishes changes under the service's root prefix:
///
/// | Topic | Arguments |
/// | --- | --- |
/// | `<root>.principal.on_add` | email, principal |
/// | `<root>.principal.on_remove` | email, principal |
/// | `<root>.account.on_delete` | account, principals |
/// | `<root>.resource.on_delete` | `{id, authid}` |
pub struct EventPublisher {
    session: Session,
    prefix: String,
}

impl EventPublisher {
    pub fn new(session: Session, prefix: Option<&str>) -> Self {
        Self {
            session,
            prefix: prefix.unwrap_or(DEFAULT_PREFIX).into(),
        }
    }

    async fn publish(&self, topic: &str, args: Vec<Value>) {
        let _ = self
            .session
            .publish(&format!("{}.{topic}", self.prefix))
            .args(args)
            .await;
    }
}

#[async_trait]
impl Events for EventPublisher {
    async fn principal_added(&self, account: &Account, principal: &Principal) {
        let args = vec![Value::Str(account.email.clone()), principal_value(principal)];
        self.publish("principal.on_add", args).await;
    }

    async fn principal_removed(&self, account: &Account, principal: &Principal) {
        let args = vec![Value::Str(account.email.clone()), principal_value(principal)];
        self.publish("principal.on_remove", args).await;
    }

    async fn account_deleted(&self, account: &Account, principals: &[Principal]) {
        let principals = Value::List(principals.iter().map(principal_value).collect());
        self.publish("account.on_delete", vec![account_value(account), principals])
            .await;
    }

    async fn resource_deleted(&self, resource: &Resource) {
        let resource = Value::Dict(HashMap::from([
            ("id".into(), Value::Str(resource.id.to_string())),
            ("authid".into(), Value::Str(resource.authid.clone())),
        ]));
        self.publish("resource.on_delete", vec![resource]).await;
    }
}
