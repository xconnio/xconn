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
