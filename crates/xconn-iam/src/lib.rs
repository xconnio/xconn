//! Accounts, credentials and resource access, served as WAMP procedures.
//!
//! [`Iam`] holds the logic and runs on any [`store::Store`];
//! [`IamService`] registers it on a session. Delivering codes is left to a
//! [`Sender`] the application supplies.
pub mod error;
mod events;
mod iam;
mod invites;
pub mod model;
mod otp;
mod password;
mod resources;
mod sender;
mod service;
pub mod store;

pub use error::{IamError, StoreError};
pub use events::{EventPublisher, Events};
pub use iam::{Clock, Config, Iam, IssuedKeys, PrincipalRef};
pub use otp::OtpPolicy;
pub use password::PasswordPolicy;
pub use resources::ResourceRef;
pub use sender::{Message, ProcedureSender, Sender};
pub use service::{
    DEFAULT_PREFIX, IamService, Roles, access_value, account_value, invite_value, principal_value, resource_value,
};

fn random_bytes<const N: usize>() -> Result<[u8; N], IamError> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|error| IamError::new(error::INTERNAL_ERROR, error.to_string()))?;
    Ok(bytes)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && left.iter().zip(right).fold(0, |diff, (a, b)| diff | (a ^ b)) == 0
}
