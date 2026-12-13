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
use crate::model::{Access, Account, Invite, OtpPurpose, OtpState, Principal, Resource, Role};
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
    /// Version zero inserts a new state and returns `Conflict` if one exists. Return `NotFound`
    /// for a missing account or an update to a missing state.
    async fn update_otp_state(&self, state: &OtpState) -> Result<(), StoreError>;
}

#[async_trait]
pub trait PrincipalStore: Send + Sync {
    /// Conflict if the public key is taken, or the device ID within the account. NotFound if
    /// the account does not exist.
    async fn insert_principal(&self, principal: &Principal) -> Result<(), StoreError>;
    async fn principal_by_key(&self, public_key: &str) -> Result<Option<Principal>, StoreError>;
    async fn principals(&self, account_id: Uuid) -> Result<Vec<Principal>, StoreError>;
    /// Swaps `old_id` for `new` in one step. Conflict as for insert, ignoring `old_id`.
    /// NotFound if `old_id` or `new`'s account is gone.
    async fn replace_principal(&self, old_id: Uuid, new: &Principal) -> Result<(), StoreError>;
    async fn delete_principal(&self, id: Uuid) -> Result<(), StoreError>;
}

#[async_trait]
pub trait ResourceStore: Send + Sync {
    /// Stores `resource` and its owner's `access` in one step. Conflict if its authid, key or
    /// realm is taken, or its name among the owner's resources. NotFound if the owner does not exist.
    async fn insert_resource(&self, resource: &Resource, owner: &Access) -> Result<(), StoreError>;
    async fn resource_by_id(&self, id: Uuid) -> Result<Option<Resource>, StoreError>;
    async fn resource_by_realm(&self, realm: &str) -> Result<Option<Resource>, StoreError>;
    async fn resource_by_authid(&self, authid: &str) -> Result<Option<Resource>, StoreError>;
    /// The resources `account_id` has access to, with its role, oldest first.
    async fn resources_for(&self, account_id: Uuid) -> Result<Vec<(Resource, Role)>, StoreError>;
    /// Apply the same uniqueness checks as `insert_resource`.
    async fn update_resource(&self, resource: &Resource) -> Result<(), StoreError>;
    async fn delete_resource(&self, id: Uuid) -> Result<(), StoreError>;

    async fn access(&self, resource_id: Uuid, account_id: Uuid) -> Result<Option<Access>, StoreError>;
    /// Oldest first.
    async fn accesses(&self, resource_id: Uuid) -> Result<Vec<Access>, StoreError>;
    /// Inserts or replaces. NotFound if the resource or account does not exist.
    async fn put_access(&self, access: &Access) -> Result<(), StoreError>;
    async fn delete_access(&self, resource_id: Uuid, account_id: Uuid) -> Result<(), StoreError>;
}

#[async_trait]
pub trait InviteStore: Send + Sync {
    /// Conflict if the email is already invited to the resource. NotFound if the resource or
    /// inviter does not exist.
    async fn insert_invite(&self, invite: &Invite) -> Result<(), StoreError>;
    async fn invite(&self, id: Uuid) -> Result<Option<Invite>, StoreError>;
    /// Oldest first.
    async fn invites_to(&self, email: &str) -> Result<Vec<Invite>, StoreError>;
    /// Oldest first.
    async fn invites_from(&self, inviter_id: Uuid) -> Result<Vec<Invite>, StoreError>;
    async fn delete_invite(&self, id: Uuid) -> Result<(), StoreError>;
    /// Deletes the invite and stores `access` in one step. NotFound if the invite, resource or
    /// account is gone.
    async fn accept_invite(&self, id: Uuid, access: &Access) -> Result<(), StoreError>;
}

/// Storage interfaces required by the IAM service.
pub trait Store: AccountStore + PrincipalStore + ResourceStore + InviteStore {}

impl<T: AccountStore + PrincipalStore + ResourceStore + InviteStore> Store for T {}
