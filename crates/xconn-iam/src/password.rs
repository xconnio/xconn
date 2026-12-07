use crate::error::{INTERNAL_ERROR, IamError};
use crate::model::Password;
use base64::{Engine, engine::general_purpose::STANDARD};
use xconn::wampproto::authenticators::wampcra::derive_wamp_cra_key;

#[derive(Clone, Debug)]
pub struct PasswordPolicy {
    /// PBKDF2 iterations for passwords set from now on; each password keeps its own.
    pub iterations: u32,
    pub key_length: u32,
    /// Counted in UTF-16 code units, as browsers count them.
    pub min_length: usize,
    pub require_uppercase: bool,
    /// A character that is not an ASCII letter or digit.
    pub require_symbol: bool,
}

impl Default for PasswordPolicy {
    fn default() -> Self {
        Self {
            iterations: 600_000,
            key_length: 32,
            min_length: 8,
            require_uppercase: true,
            require_symbol: true,
        }
    }
}

impl PasswordPolicy {
    pub fn check_strength(&self, password: &str) -> Result<(), IamError> {
        if password.encode_utf16().count() < self.min_length
            || (self.require_uppercase && !password.chars().any(|c| c.is_ascii_uppercase()))
            || (self.require_symbol && password.chars().all(|c| c.is_ascii_alphanumeric()))
        {
            return Err(IamError::invalid(self.rule()));
        }
        Ok(())
    }

    fn rule(&self) -> String {
        let mut rule = format!("password must be at least {} characters", self.min_length);
        match (self.require_uppercase, self.require_symbol) {
            (true, true) => rule.push_str(", with a capital letter and a symbol"),
            (true, false) => rule.push_str(", with a capital letter"),
            (false, true) => rule.push_str(", with a symbol"),
            (false, false) => {}
        }
        rule
    }

    /// Derives the secret on a blocking thread: PBKDF2 at full strength takes a while.
    pub async fn hash(&self, password: String) -> Result<Password, IamError> {
        let salt = STANDARD.encode(crate::random_bytes::<16>()?);
        let (iterations, key_length) = (self.iterations, self.key_length);
        tokio::task::spawn_blocking(move || {
            let hash = derive_wamp_cra_key(&password, &salt, iterations, key_length as usize)
                .map_err(|error| IamError::new(INTERNAL_ERROR, error.to_string()))?;
            Ok(Password {
                hash,
                salt,
                iterations,
                key_length,
            })
        })
        .await
        .map_err(|error| IamError::new(INTERNAL_ERROR, error.to_string()))?
    }
}
