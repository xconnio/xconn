//! Storage the service runs on. Implement these traits to use your own storage.
//!
//! Updates are compare-and-set: a record carries the `version` it was read at,
//! and the update fails with [`StoreError::Conflict`] if the stored version
//! differs. On success the store saves it as `version + 1`.
#[cfg(feature = "memory")]
mod memory;

#[cfg(feature = "memory")]
pub use memory::MemoryStore;

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "sqlite")]
mod sqlite;

#[cfg(feature = "postgres")]
pub use postgres::{DEFAULT_SCHEMA, PgStore};
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteStore;

use crate::error::StoreError;
use crate::model::{Account, OtpPurpose, OtpState, Principal};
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
    /// Version 0 inserts the state: Conflict if it exists. NotFound if the account doesn't
    /// exist, or a later version names a state that doesn't.
    async fn update_otp_state(&self, state: &OtpState) -> Result<(), StoreError>;
}

#[async_trait]
pub trait PrincipalStore: Send + Sync {
    /// Conflict if the public key is taken, or the device ID within the account. NotFound if
    /// the account doesn't exist.
    async fn insert_principal(&self, principal: &Principal) -> Result<(), StoreError>;
    async fn principal_by_key(&self, public_key: &str) -> Result<Option<Principal>, StoreError>;
    async fn principals(&self, account_id: Uuid) -> Result<Vec<Principal>, StoreError>;
    /// Swaps `old_id` for `new` in one step. Conflict as for insert, ignoring `old_id`.
    /// NotFound if `old_id` or `new`'s account is gone.
    async fn replace_principal(&self, old_id: Uuid, new: &Principal) -> Result<(), StoreError>;
    async fn delete_principal(&self, id: Uuid) -> Result<(), StoreError>;
}

/// Everything the service stores.
pub trait Store: AccountStore + PrincipalStore {}

impl<T: AccountStore + PrincipalStore> Store for T {}
