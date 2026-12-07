//! Storage the service runs on. Implement these traits to use your own storage.
//!
//! Updates are compare-and-set: a record carries the `version` it was read at,
//! and the update fails with [`StoreError::Conflict`] if the stored version
//! differs. On success the store saves it as `version + 1`.
#[cfg(feature = "memory")]
mod memory;

#[cfg(feature = "memory")]
pub use memory::MemoryStore;

use crate::error::StoreError;
use crate::model::{Account, OtpPurpose, OtpState};
use async_trait::async_trait;
use uuid::Uuid;

#[async_trait]
pub trait AccountStore: Send + Sync {
    /// Conflict if the email is taken.
    async fn insert_account(&self, account: &Account) -> Result<(), StoreError>;
    async fn account_by_id(&self, id: Uuid) -> Result<Option<Account>, StoreError>;
    async fn account_by_email(&self, email: &str) -> Result<Option<Account>, StoreError>;
    async fn update_account(&self, account: &Account) -> Result<(), StoreError>;
    /// Deletes the account and everything that belongs to it.
    async fn delete_account(&self, id: Uuid) -> Result<(), StoreError>;

    async fn otp_state(&self, account_id: Uuid, purpose: OtpPurpose) -> Result<Option<OtpState>, StoreError>;
    /// Version 0 inserts the state: Conflict if it exists, NotFound if the account doesn't.
    async fn update_otp_state(&self, state: &OtpState) -> Result<(), StoreError>;
}
