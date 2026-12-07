use crate::model::OtpPurpose;
use async_trait::async_trait;

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Message {
    Code {
        to: String,
        code: String,
        purpose: OtpPurpose,
    },
}

/// A code is stored before it is sent, so a failed delivery still counts toward the send limits.
#[async_trait]
pub trait Sender: Send + Sync {
    async fn send(&self, message: Message) -> Result<(), String>;
}

/// Sends by calling a WAMP procedure with `[to, code, purpose]`; whoever registers it
/// delivers the message.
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
        let Message::Code { to, code, purpose } = message;
        let args = vec![to.into(), code.into(), purpose.as_str().into()];
        let call = self.session.call(&self.procedure).args(args).send();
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
