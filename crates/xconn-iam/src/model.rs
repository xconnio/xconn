use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Milliseconds since the Unix epoch.
pub type Timestamp = i64;

/// The latest time stored: 9999-12-31T23:59:59.999Z, the end of what every store represents.
pub const MAX_TIME: Timestamp = 253_402_300_799_999;

/// `duration` after `time`, capped at [`MAX_TIME`] so a huge policy duration neither
/// wraps into the past nor exceeds what a store can hold.
pub(crate) fn after(time: Timestamp, duration: Duration) -> Timestamp {
    let duration = Timestamp::try_from(duration.as_millis()).unwrap_or(Timestamp::MAX);
    time.saturating_add(duration).min(MAX_TIME)
}

pub fn now() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as Timestamp)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Account {
    pub id: Uuid,
    /// Lowercased, so lookups ignore case.
    pub email: String,
    pub name: String,
    /// None for an account that only signs in with keys.
    pub password: Option<Password>,
    pub verified_at: Option<Timestamp>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub version: i64,
}

impl Account {
    pub fn is_verified(&self) -> bool {
        self.verified_at.is_some()
    }
}

/// A WAMP-CRA secret: clients derive the same key from the password, salt and iterations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Password {
    pub hash: String,
    pub salt: String,
    pub iterations: u32,
    pub key_length: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OtpPurpose {
    Verify,
    Login,
    PasswordReset,
}

impl OtpPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Verify => "verify",
            Self::Login => "login",
            Self::PasswordReset => "password_reset",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "verify" => Some(Self::Verify),
            "login" => Some(Self::Login),
            "password_reset" => Some(Self::PasswordReset),
            _ => None,
        }
    }
}

/// A key an account signs in with using WAMP-cryptosign. A device is a principal with a `device_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub id: Uuid,
    pub account_id: Uuid,
    /// An Ed25519 public key as 64 lowercase hex characters.
    pub public_key: String,
    pub device_id: Option<String>,
    pub name: Option<String>,
    pub created_at: Timestamp,
    /// When the key this one was rotated from was first issued; caps its renewals.
    pub issued_at: Timestamp,
    /// None: never expires.
    pub expires_at: Option<Timestamp>,
    /// The role a key granted for one purpose signs in with instead of the account's. Such a key
    /// acts only within that role's permissions and is never admitted to resource realms.
    pub role: Option<String>,
}

impl Principal {
    pub fn is_expired(&self, now: Timestamp) -> bool {
        self.expires_at.is_some_and(|expires_at| now >= expires_at)
    }
}

/// One per purpose, so requesting a reset code cannot replace a verification code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtpState {
    pub account_id: Uuid,
    pub purpose: OtpPurpose,
    /// Unsalted SHA-256: it keeps a code from being read off the store at a glance,
    /// not from being brute-forced. The lifetime and attempt limit protect it.
    pub code_hash: Option<String>,
    pub expires_at: Option<Timestamp>,
    pub last_sent_at: Option<Timestamp>,
    pub send_count: u32,
    pub window_started_at: Option<Timestamp>,
    pub verify_attempts: u32,
    pub version: i64,
}

impl OtpState {
    pub fn new(account_id: Uuid, purpose: OtpPurpose) -> Self {
        Self {
            account_id,
            purpose,
            code_hash: None,
            expires_at: None,
            last_sent_at: None,
            send_count: 0,
            window_started_at: None,
            verify_attempts: 0,
            version: 0,
        }
    }
}

/// Something accounts get access to, such as a machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resource {
    pub id: Uuid,
    pub owner_id: Uuid,
    /// Unique among the owner's resources.
    pub name: String,
    /// The resource's own identity when it connects.
    pub authid: String,
    pub public_key: String,
    pub realm: String,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
    pub version: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Role {
    Owner,
    Admin,
    Member,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Admin => "admin",
            Self::Member => "member",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "owner" => Some(Self::Owner),
            "admin" => Some(Self::Admin),
            "member" => Some(Self::Member),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Access {
    pub resource_id: Uuid,
    pub account_id: Uuid,
    pub role: Role,
    pub created_at: Timestamp,
}

/// An offer of a role on a resource to an email, which need not have an account yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invite {
    pub id: Uuid,
    pub resource_id: Uuid,
    pub inviter_id: Uuid,
    pub email: String,
    pub role: Role,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
}

impl Invite {
    pub fn is_expired(&self, now: Timestamp) -> bool {
        self.expires_at <= now
    }
}
