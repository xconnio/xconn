use crate::model::{OtpPurpose, Role};
use async_trait::async_trait;
use std::collections::HashMap;
use xconn::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Message {
    Code {
        to: String,
        code: String,
        purpose: OtpPurpose,
    },
    Invite {
        to: String,
        inviter: String,
        resource: String,
        role: Role,
    },
}

/// A code is stored before it is sent, so a failed delivery still counts toward the send limits;
/// an invite that fails to send is dropped.
#[async_trait]
pub trait Sender: Send + Sync {
    async fn send(&self, message: Message) -> Result<(), String>;
}

/// Sends by calling a WAMP procedure with `[to, code, purpose]`, or for an invite
/// `[to, null, "invite"]` with keywords `inviter`, `resource` and `role`; whoever registers
/// it delivers the message.
pub struct ProcedureSender {
    session: xconn::session::Session,
    procedure: String,
    timeout: std::time::Duration,
}

impl ProcedureSender {
    pub fn new(session: xconn::session::Session, procedure: impl Into<String>) -> Self {
        Self {
            session,
            procedure: procedure.into(),
            timeout: std::time::Duration::from_secs(30),
        }
    }

    /// How long to wait for the procedure; 30 seconds by default.
    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[async_trait]
impl Sender for ProcedureSender {
    async fn send(&self, message: Message) -> Result<(), String> {
        let call = self.session.call(&self.procedure);
        let call = match message {
            Message::Code { to, code, purpose } => call.args(vec![to.into(), code.into(), purpose.as_str().into()]),
            Message::Invite {
                to,
                inviter,
                resource,
                role,
            } => call
                .args(vec![to.into(), Value::Null, "invite".into()])
                .kwargs(HashMap::from([
                    ("inviter".to_owned(), inviter.into()),
                    ("resource".to_owned(), resource.into()),
                    ("role".to_owned(), role.as_str().into()),
                ])),
        };
        let call = call.send();
        let reply = tokio::time::timeout(self.timeout, call)
            .await
            .map_err(|_| format!("{} did not answer in time", self.procedure))?
            .map_err(|error| error.to_string())?;
        match reply.error {
            Some(error) => Err(error.uri),
            None => Ok(()),
        }
    }
}
