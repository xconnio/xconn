use crate::error::{
    INTERNAL_ERROR, IamError, NOTIFICATION_FAILED, OTP_INVALID, OTP_TOO_MANY_ATTEMPTS, StoreError,
    USER_ALREADY_VERIFIED, USER_EXISTS, USER_NOT_FOUND,
};
use crate::model::{Account, OtpPurpose, OtpState, Timestamp};
use crate::otp::{self, Check, OtpPolicy};
use crate::password::PasswordPolicy;
use crate::sender::{Message, Sender};
use crate::store::AccountStore;
use std::sync::Arc;
use uuid::Uuid;

const UPDATE_ATTEMPTS: usize = 8;

pub type Clock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

#[derive(Clone)]
pub struct Config {
    pub otp: OtpPolicy,
    pub password: PasswordPolicy,
    pub clock: Clock,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            otp: OtpPolicy::default(),
            password: PasswordPolicy::default(),
            clock: Arc::new(crate::model::now),
        }
    }
}

pub struct Iam {
    store: Arc<dyn AccountStore>,
    sender: Arc<dyn Sender>,
    config: Config,
}

impl Iam {
    pub fn new(store: Arc<dyn AccountStore>, sender: Arc<dyn Sender>, config: Config) -> Self {
        Self { store, sender, config }
    }

    pub async fn create_account(&self, email: &str, name: &str, password: Option<String>) -> Result<Account, IamError> {
        let email = normalize_email(email)?;
        let name = normalize_name(name)?;
        let password = match password {
            Some(password) => {
                self.config.password.check_strength(&password)?;
                Some(self.config.password.hash(password).await?)
            }
            None => None,
        };
        let now = self.now();
        let account = Account {
            id: Uuid::new_v4(),
            email,
            name,
            password,
            verified_at: None,
            created_at: now,
            updated_at: now,
            version: 0,
        };
        match self.store.insert_account(&account).await {
            Ok(()) => {}
            Err(StoreError::Conflict) => {
                return Err(IamError::new(
                    USER_EXISTS,
                    format!("User with email '{}' already exists", account.email),
                ));
            }
            Err(error) => return Err(error.into()),
        }
        // Undone if no code went out, so the caller can simply try again.
        if let Err(error) = self.send_code(&account, OtpPurpose::Verify).await {
            let _ = self.store.delete_account(account.id).await;
            return Err(error);
        }
        Ok(account)
    }

    pub async fn account(&self, email: &str) -> Result<Account, IamError> {
        let email = normalize_email(email)?;
        self.store
            .account_by_email(&email)
            .await?
            .ok_or_else(|| IamError::new(USER_NOT_FOUND, format!("User with email '{email}' not found")))
    }

    pub async fn update_account(
        &self,
        email: &str,
        name: Option<&str>,
        password: Option<String>,
    ) -> Result<Account, IamError> {
        if name.is_none() && password.is_none() {
            return Err(IamError::invalid("No field to update"));
        }
        let name = name.map(normalize_name).transpose()?;
        if let Some(password) = &password {
            self.config.password.check_strength(password)?;
        }
        let account = self.account(email).await?;
        let password = match password {
            Some(password) => Some(self.config.password.hash(password).await?),
            None => None,
        };
        self.modify_account(account.id, |account| {
            if let Some(name) = &name {
                account.name = name.clone();
            }
            if let Some(password) = &password {
                account.password = Some(password.clone());
            }
        })
        .await
    }

    pub async fn delete_account(&self, email: &str) -> Result<Account, IamError> {
        let account = self.account(email).await?;
        match self.store.delete_account(account.id).await {
            Ok(()) => Ok(account),
            Err(StoreError::NotFound) => Err(IamError::new(USER_NOT_FOUND, "User not found")),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn verify_account(&self, email: &str, code: &str) -> Result<Account, IamError> {
        let account = self.account(email).await?;
        if account.is_verified() {
            return Err(IamError::new(USER_ALREADY_VERIFIED, "User is already verified"));
        }
        self.check_code(&account, code, OtpPurpose::Verify).await?;
        self.mark_verified(account.id).await
    }

    pub async fn resend_verification(&self, email: &str) -> Result<(), IamError> {
        let account = self.account(email).await?;
        if account.is_verified() {
            return Err(IamError::new(USER_ALREADY_VERIFIED, "User is already verified"));
        }
        self.send_code(&account, OtpPurpose::Verify).await
    }

    /// An unknown email succeeds without sending anything.
    pub async fn forgot_password(&self, email: &str) -> Result<(), IamError> {
        let email = normalize_email(email)?;
        match self.store.account_by_email(&email).await? {
            Some(account) => self.send_code(&account, OtpPurpose::PasswordReset).await,
            None => Ok(()),
        }
    }

    /// Also verifies the account: the code proves the email is theirs.
    pub async fn reset_password(&self, email: &str, code: &str, password: String) -> Result<Account, IamError> {
        self.config.password.check_strength(&password)?;
        let account = self.account(email).await?;
        // Hashed first: a failure after the code is consumed would cost the user a new code.
        let password = self.config.password.hash(password).await?;
        self.check_code(&account, code, OtpPurpose::PasswordReset).await?;
        let now = self.now();
        self.modify_account(account.id, |account| {
            account.password = Some(password.clone());
            account.verified_at.get_or_insert(now);
        })
        .await
    }

    async fn mark_verified(&self, id: Uuid) -> Result<Account, IamError> {
        let now = self.now();
        self.modify_account(id, |account| {
            account.verified_at.get_or_insert(now);
        })
        .await
    }

    async fn send_code(&self, account: &Account, purpose: OtpPurpose) -> Result<(), IamError> {
        let policy = &self.config.otp;
        let code = self
            .modify_otp(account.id, purpose, |state, now| match otp::issue(state, policy, now) {
                Ok(code) => (true, Ok(code)),
                Err(error) => (false, Err(error)),
            })
            .await??;
        let message = Message::Code {
            to: account.email.clone(),
            code,
            purpose,
        };
        self.sender
            .send(message)
            .await
            .map_err(|error| IamError::new(NOTIFICATION_FAILED, format!("Couldn't send the code: {error}")))
    }

    async fn check_code(&self, account: &Account, code: &str, purpose: OtpPurpose) -> Result<(), IamError> {
        let policy = &self.config.otp;
        let check = self
            .modify_otp(account.id, purpose, |state, now| {
                let check = otp::check(state, policy, code, now);
                (check != Check::Locked, check)
            })
            .await?;
        match check {
            Check::Valid => Ok(()),
            Check::Invalid => Err(IamError::new(OTP_INVALID, "Code invalid or expired")),
            Check::Locked => Err(IamError::new(
                OTP_TOO_MANY_ATTEMPTS,
                "Too many incorrect attempts, request a new code",
            )),
        }
    }

    /// Retries if a concurrent update got there first.
    async fn modify_account(&self, id: Uuid, mut change: impl FnMut(&mut Account)) -> Result<Account, IamError> {
        for _ in 0..UPDATE_ATTEMPTS {
            let mut account = self
                .store
                .account_by_id(id)
                .await?
                .ok_or_else(|| IamError::new(USER_NOT_FOUND, "User not found"))?;
            change(&mut account);
            account.updated_at = self.now();
            match self.store.update_account(&account).await {
                Ok(()) => {
                    account.version += 1;
                    return Ok(account);
                }
                Err(StoreError::Conflict) => continue,
                Err(StoreError::NotFound) => return Err(IamError::new(USER_NOT_FOUND, "User not found")),
                Err(error) => return Err(error.into()),
            }
        }
        Err(contended())
    }

    /// Like [`Self::modify_account`]; `change` also returns whether to write.
    async fn modify_otp<R>(
        &self,
        account_id: Uuid,
        purpose: OtpPurpose,
        mut change: impl FnMut(&mut OtpState, Timestamp) -> (bool, R),
    ) -> Result<R, IamError> {
        for _ in 0..UPDATE_ATTEMPTS {
            let mut state = self
                .store
                .otp_state(account_id, purpose)
                .await?
                .unwrap_or_else(|| OtpState::new(account_id, purpose));
            let (write, result) = change(&mut state, self.now());
            if !write {
                return Ok(result);
            }
            match self.store.update_otp_state(&state).await {
                Ok(()) => return Ok(result),
                Err(StoreError::Conflict) => continue,
                Err(StoreError::NotFound) => return Err(IamError::new(USER_NOT_FOUND, "User not found")),
                Err(error) => return Err(error.into()),
            }
        }
        Err(contended())
    }

    fn now(&self) -> Timestamp {
        (self.config.clock)()
    }
}

fn contended() -> IamError {
    IamError::new(INTERNAL_ERROR, "Too many concurrent updates, try again")
}

pub(crate) fn normalize_email(email: &str) -> Result<String, IamError> {
    let email = email.trim().to_lowercase();
    let valid = email.len() <= 254
        && !email.chars().any(char::is_whitespace)
        && email
            .split_once('@')
            .is_some_and(|(local, domain)| !local.is_empty() && !domain.is_empty() && !domain.contains('@'));
    if !valid {
        return Err(IamError::invalid(format!("'{email}' is not a valid email")));
    }
    Ok(email)
}

fn normalize_name(name: &str) -> Result<String, IamError> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 200 {
        return Err(IamError::invalid("name must be 1 to 200 characters"));
    }
    Ok(name.into())
}
