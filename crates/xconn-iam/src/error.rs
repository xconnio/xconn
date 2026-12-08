use std::fmt;

pub const USER_EXISTS: &str = "io.xconn.error.user_exists";
pub const USER_NOT_FOUND: &str = "io.xconn.error.user_not_found";
pub const USER_NOT_VERIFIED: &str = "io.xconn.error.user_not_verified";
pub const USER_ALREADY_VERIFIED: &str = "io.xconn.error.user_already_verified";
pub const USER_NOT_AUTHORIZED: &str = "io.xconn.error.user_not_authorized";
pub const OTP_INVALID: &str = "io.xconn.error.user_otp_invalid";
pub const OTP_COOLDOWN: &str = "io.xconn.error.user_otp_cooldown";
pub const OTP_LIMIT_EXCEEDED: &str = "io.xconn.error.user_otp_limit_exceeded";
pub const OTP_TOO_MANY_ATTEMPTS: &str = "io.xconn.error.user_otp_too_many_attempts";
pub const PRINCIPAL_EXISTS: &str = "io.xconn.error.principal_exists";
pub const PRINCIPAL_EXPIRED: &str = "io.xconn.error.principal_expired";
pub const PRINCIPAL_NOT_FOUND: &str = "io.xconn.error.principal_not_found";
pub const RESOURCE_EXISTS: &str = "io.xconn.error.resource_exists";
pub const RESOURCE_NOT_FOUND: &str = "io.xconn.error.resource_not_found";
pub const RESOURCE_OFFLINE: &str = "io.xconn.error.resource_offline";
pub const ACCESS_NOT_FOUND: &str = "io.xconn.error.access_not_found";
pub const USER_ALREADY_MEMBER: &str = "io.xconn.error.user_already_member";
pub const INVITATION_ALREADY_SENT: &str = "io.xconn.error.invitation_already_sent";
pub const INVITATION_NOT_FOUND: &str = "io.xconn.error.invitation_not_found";
pub const INVITATION_EXPIRED: &str = "io.xconn.error.invitation_expired";
pub const NOTIFICATION_FAILED: &str = "io.xconn.error.notification_failed";
pub const INTERNAL_ERROR: &str = "io.xconn.error.internal_error";
pub const INVALID_ARGUMENT: &str = "wamp.error.invalid_argument";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IamError {
    pub uri: &'static str,
    pub message: String,
}

impl IamError {
    pub fn new(uri: &'static str, message: impl Into<String>) -> Self {
        Self {
            uri,
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(INVALID_ARGUMENT, message)
    }
}

impl fmt::Display for IamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.uri, self.message)
    }
}

impl std::error::Error for IamError {}

/// `Conflict`: a unique value is taken, or the record changed since it was read
/// (the service retries the latter).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    Conflict,
    NotFound,
    Backend(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict => f.write_str("conflict"),
            Self::NotFound => f.write_str("not found"),
            Self::Backend(message) => write!(f, "storage failed: {message}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl From<StoreError> for IamError {
    fn from(error: StoreError) -> Self {
        Self::new(INTERNAL_ERROR, error.to_string())
    }
}
