use crate::error::{
    INTERNAL_ERROR, IamError, NOTIFICATION_FAILED, OTP_INVALID, OTP_TOO_MANY_ATTEMPTS, PRINCIPAL_EXISTS,
    PRINCIPAL_EXPIRED, PRINCIPAL_NOT_FOUND, StoreError, USER_ALREADY_VERIFIED, USER_EXISTS, USER_NOT_AUTHORIZED,
    USER_NOT_FOUND, USER_NOT_VERIFIED,
};
use crate::events::{Events, NoEvents};
use crate::model::{Account, OtpPurpose, OtpState, Principal, Timestamp, after};
use crate::otp::{self, Check, OtpPolicy, Spent};
use crate::password::PasswordPolicy;
use crate::sender::{Message, Sender};
use crate::store::Store;
use std::{sync::Arc, time::Duration};
use uuid::Uuid;

const UPDATE_ATTEMPTS: usize = 8;

pub type Clock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

#[derive(Clone)]
pub struct Config {
    pub otp: OtpPolicy,
    pub password: PasswordPolicy,
    /// Lifetime of keys issued by `verify` and `login.verify`; None: they never expire.
    pub issued_keys: Option<IssuedKeys>,
    pub clock: Clock,
}

#[derive(Clone, Debug)]
pub struct IssuedKeys {
    pub ttl: Duration,
    /// How long rotation can keep renewing a key before a code login is needed again.
    pub max_lifetime: Duration,
}

impl Default for IssuedKeys {
    fn default() -> Self {
        const DAY: u64 = 24 * 60 * 60;
        Self {
            ttl: Duration::from_secs(30 * DAY),
            max_lifetime: Duration::from_secs(90 * DAY),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            otp: OtpPolicy::default(),
            password: PasswordPolicy::default(),
            issued_keys: Some(IssuedKeys::default()),
            clock: Arc::new(crate::model::now),
        }
    }
}

/// Identifies one of an account's principals.
#[derive(Clone, Copy, Debug)]
pub enum PrincipalRef<'a> {
    PublicKey(&'a str),
    DeviceId(&'a str),
}

pub struct Iam {
    pub(crate) store: Arc<dyn Store>,
    pub(crate) sender: Arc<dyn Sender>,
    pub(crate) events: Arc<dyn Events>,
    config: Config,
    fixed_code: Option<(String, String)>,
}

impl Iam {
    pub fn new(store: Arc<dyn Store>, sender: Arc<dyn Sender>, config: Config) -> Self {
        Self {
            store,
            sender,
            events: Arc::new(NoEvents),
            config,
            fixed_code: None,
        }
    }

    /// Use a fixed code for one account instead of sending it by email.
    pub fn set_fixed_code(&mut self, email: &str, code: &str) -> Result<(), &'static str> {
        let email = normalize_email(email).map_err(|_| "Invalid review email address")?;
        if code.len() != self.config.otp.length as usize || !code.bytes().all(|b| b.is_ascii_digit()) {
            return Err("Invalid review code");
        }
        self.fixed_code = Some((email, code.to_owned()));
        Ok(())
    }

    pub fn with_events(mut self, events: Arc<dyn Events>) -> Self {
        self.events = events;
        self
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
        let principals = self.store.principals(account.id).await?;
        let resources = self.store.resources_for(account.id).await?;
        match self.store.delete_account(account.id).await {
            Ok(()) => {}
            Err(StoreError::NotFound) => return Err(IamError::new(USER_NOT_FOUND, "User not found")),
            Err(error) => return Err(error.into()),
        }
        for (resource, _) in &resources {
            if resource.owner_id == account.id {
                self.events.resource_deleted(resource).await;
            } else {
                self.events.access_changed(resource, &account, None).await;
            }
        }
        self.events.account_deleted(&account, &principals).await;
        Ok(account)
    }

    /// With a public key, also issues it as the account's first principal.
    pub async fn verify_account(
        &self,
        email: &str,
        code: &str,
        public_key: Option<&str>,
    ) -> Result<(Account, Option<Principal>), IamError> {
        let account = self.account(email).await?;
        if account.is_verified() {
            return Err(IamError::new(USER_ALREADY_VERIFIED, "User is already verified"));
        }
        let public_key = public_key.map(normalize_public_key).transpose()?;
        let spent = self.check_code(&account, code, OtpPurpose::Verify).await?;
        let principal = match public_key {
            Some(public_key) => {
                let principal = self.issued(&account, public_key);
                Some(
                    self.store_after_code(&account, OtpPurpose::Verify, &spent, principal)
                        .await?,
                )
            }
            None => None,
        };
        let account = match self.mark_verified(account.id).await {
            Ok(account) => account,
            Err(error) => {
                if let Some(principal) = &principal {
                    let _ = self.store.delete_principal(principal.id).await;
                }
                self.restore_code(&account, OtpPurpose::Verify, &spent).await;
                return Err(error);
            }
        };
        if let Some(principal) = &principal {
            self.events.principal_added(&account, principal).await;
        }
        Ok((account, principal))
    }

    /// Sends a login code: a second factor after a password sign-in, before a key is issued.
    pub async fn request_login(&self, email: &str) -> Result<(), IamError> {
        let account = self.verified_account(email).await?;
        self.send_code(&account, OtpPurpose::Login).await
    }

    pub async fn verify_login(&self, email: &str, code: &str, public_key: &str) -> Result<Principal, IamError> {
        let account = self.verified_account(email).await?;
        let public_key = normalize_public_key(public_key)?;
        let spent = self.check_code(&account, code, OtpPurpose::Login).await?;
        let principal = self.issued(&account, public_key);
        let principal = self
            .store_after_code(&account, OtpPurpose::Login, &spent, principal)
            .await?;
        self.events.principal_added(&account, &principal).await;
        Ok(principal)
    }

    /// Issues a login key without a code, for a trusted service that confirmed the account
    /// itself, such as by a browser approval. With `role`, the key signs in with that role
    /// instead of the account's (see [`Principal::role`]).
    pub async fn grant_principal(
        &self,
        email: &str,
        public_key: &str,
        name: Option<&str>,
        role: Option<&str>,
    ) -> Result<Principal, IamError> {
        let account = self.verified_account(email).await?;
        let mut principal = self.issued(&account, normalize_public_key(public_key)?);
        principal.name = name.map(|name| normalize_label("name", name)).transpose()?;
        principal.role = role.map(|role| normalize_label("role", role)).transpose()?;
        self.ensure_key_free(&account, &principal.public_key).await?;
        let principal = self.store_principal(principal).await?;
        self.events.principal_added(&account, &principal).await;
        Ok(principal)
    }

    /// Adds a key that never expires, so it needs a fresh login code (see [`Self::request_login`]):
    /// a session alone cannot mint a lasting credential.
    pub async fn add_principal(
        &self,
        email: &str,
        code: &str,
        public_key: &str,
        device_id: Option<&str>,
        name: Option<&str>,
    ) -> Result<Principal, IamError> {
        let account = self.verified_account(email).await?;
        let now = self.now();
        let principal = Principal {
            id: Uuid::new_v4(),
            account_id: account.id,
            public_key: normalize_public_key(public_key)?,
            device_id: device_id.map(|id| normalize_label("device_id", id)).transpose()?,
            name: name.map(|name| normalize_label("name", name)).transpose()?,
            created_at: now,
            issued_at: now,
            expires_at: None,
            role: None,
        };
        let spent = self.check_code(&account, code, OtpPurpose::Login).await?;
        let principal = self
            .store_after_code(&account, OtpPurpose::Login, &spent, principal)
            .await?;
        self.events.principal_added(&account, &principal).await;
        Ok(principal)
    }

    pub async fn principals(&self, email: &str) -> Result<Vec<Principal>, IamError> {
        let account = self.account(email).await?;
        Ok(self.store.principals(account.id).await?)
    }

    /// Replaces the key `caller_key` signed in with by a new one that keeps its device ID
    /// and name. Only an unexpired key can be rotated, and only up to its maximum lifetime.
    pub async fn rotate_principal(
        &self,
        email: &str,
        caller_key: Option<&str>,
        old_key: &str,
        new_key: &str,
    ) -> Result<Principal, IamError> {
        let account = self.account(email).await?;
        let old_key = normalize_public_key(old_key)?;
        if caller_key.map(normalize_public_key).transpose()?.as_deref() != Some(old_key.as_str()) {
            return Err(IamError::new(
                USER_NOT_AUTHORIZED,
                "A key can only be rotated by a session signed in with it",
            ));
        }
        let old = self.principal(&account, PrincipalRef::PublicKey(&old_key)).await?;
        let now = self.now();
        if old.is_expired(now) {
            return Err(IamError::new(
                PRINCIPAL_EXPIRED,
                "The key has expired: sign in with a code",
            ));
        }
        let expires_at = match (old.expires_at, &self.config.issued_keys) {
            (Some(_), Some(keys)) => {
                let cap = after(old.issued_at, keys.max_lifetime);
                if now >= cap {
                    return Err(IamError::new(
                        PRINCIPAL_EXPIRED,
                        "The key can't be renewed any further: sign in with a code",
                    ));
                }
                Some(after(now, keys.ttl).min(cap))
            }
            (Some(expires_at), None) => Some(expires_at),
            (None, _) => None,
        };
        let new_key = normalize_public_key(new_key)?;
        self.ensure_key_free(&account, &new_key).await?;
        let new = Principal {
            id: Uuid::new_v4(),
            public_key: new_key,
            created_at: now,
            expires_at,
            ..old.clone()
        };
        match self.store.replace_principal(old.id, &new).await {
            Ok(()) => {}
            Err(StoreError::Conflict) => return Err(key_taken(&new.public_key)),
            Err(StoreError::NotFound) => return Err(principal_not_found()),
            Err(error) => return Err(error.into()),
        }
        self.events.principal_removed(&account, &old).await;
        self.events.principal_added(&account, &new).await;
        Ok(new)
    }

    pub async fn remove_principal(&self, email: &str, which: PrincipalRef<'_>) -> Result<Principal, IamError> {
        let account = self.account(email).await?;
        let principal = self.principal(&account, which).await?;
        match self.store.delete_principal(principal.id).await {
            Ok(()) => {}
            Err(StoreError::NotFound) => return Err(principal_not_found()),
            Err(error) => return Err(error.into()),
        }
        self.events.principal_removed(&account, &principal).await;
        Ok(principal)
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

    /// Also verifies the account, as the code proves the email is theirs, and removes all its
    /// keys: whoever had the account before the reset loses any key they added.
    pub async fn reset_password(&self, email: &str, code: &str, password: String) -> Result<Account, IamError> {
        self.config.password.check_strength(&password)?;
        let account = self.account(email).await?;
        // Hashed first, so a slow or failed hash does not hold a consumed code.
        let password = self.config.password.hash(password).await?;
        let spent = self.check_code(&account, code, OtpPurpose::PasswordReset).await?;
        let now = self.now();
        let updated = self
            .modify_account(account.id, |account| {
                account.password = Some(password.clone());
                account.verified_at.get_or_insert(now);
            })
            .await;
        let account = match updated {
            Ok(account) => account,
            Err(error) => {
                self.restore_code(&account, OtpPurpose::PasswordReset, &spent).await;
                return Err(error);
            }
        };
        for principal in self.store.principals(account.id).await? {
            match self.store.delete_principal(principal.id).await {
                Ok(()) => self.events.principal_removed(&account, &principal).await,
                Err(StoreError::NotFound) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(account)
    }

    /// The verified account with a password that `email` names, for password sign-in.
    pub async fn account_for_login(&self, email: &str) -> Result<Option<Account>, IamError> {
        let Ok(email) = normalize_email(email) else {
            return Ok(None);
        };
        let account = self.store.account_by_email(&email).await?;
        Ok(account.filter(|account| account.is_verified() && account.password.is_some()))
    }

    /// The unexpired principal holding `public_key`, with its verified account: what a
    /// cryptosign authenticator must accept, and nothing else.
    pub async fn principal_for_login(&self, public_key: &str) -> Result<Option<(Account, Principal)>, IamError> {
        let Ok(public_key) = normalize_public_key(public_key) else {
            return Ok(None);
        };
        let Some(principal) = self.store.principal_by_key(&public_key).await? else {
            return Ok(None);
        };
        if principal.is_expired(self.now()) {
            return Ok(None);
        }
        let account = self.store.account_by_id(principal.account_id).await?;
        Ok(account.filter(Account::is_verified).map(|account| (account, principal)))
    }

    /// The principal holding `public_key` and its account, expired or not: for a trusted service.
    pub async fn lookup_principal(&self, public_key: &str) -> Result<(Account, Principal), IamError> {
        let public_key = normalize_public_key(public_key)?;
        let principal = self
            .store
            .principal_by_key(&public_key)
            .await?
            .ok_or_else(principal_not_found)?;
        let account = self
            .store
            .account_by_id(principal.account_id)
            .await?
            .ok_or_else(principal_not_found)?;
        Ok((account, principal))
    }

    pub(crate) async fn verified_account(&self, email: &str) -> Result<Account, IamError> {
        let account = self.account(email).await?;
        if !account.is_verified() {
            return Err(IamError::new(
                USER_NOT_VERIFIED,
                format!("User with email '{}' is not verified", account.email),
            ));
        }
        Ok(account)
    }

    async fn principal(&self, account: &Account, which: PrincipalRef<'_>) -> Result<Principal, IamError> {
        let found = match which {
            PrincipalRef::PublicKey(public_key) => {
                let public_key = normalize_public_key(public_key)?;
                self.store
                    .principal_by_key(&public_key)
                    .await?
                    .filter(|principal| principal.account_id == account.id)
            }
            PrincipalRef::DeviceId(device_id) => {
                let device_id = normalize_label("device_id", device_id)?;
                self.store
                    .principals(account.id)
                    .await?
                    .into_iter()
                    .find(|principal| principal.device_id.as_ref() == Some(&device_id))
            }
        };
        found.ok_or_else(principal_not_found)
    }

    /// An expired principal holding the key is removed, so the key can be issued again.
    async fn ensure_key_free(&self, account: &Account, public_key: &str) -> Result<(), IamError> {
        let Some(existing) = self.store.principal_by_key(public_key).await? else {
            return Ok(());
        };
        if !existing.is_expired(self.now()) {
            return Err(key_taken(public_key));
        }
        match self.store.delete_principal(existing.id).await {
            Ok(()) | Err(StoreError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
        if existing.account_id == account.id {
            self.events.principal_removed(account, &existing).await;
        } else if let Some(owner) = self.store.account_by_id(existing.account_id).await? {
            self.events.principal_removed(&owner, &existing).await;
        }
        Ok(())
    }

    /// Checked only after the code, so that without one nobody learns whether a key is
    /// registered or clears another account's expired key. A failure gives the code back.
    async fn store_after_code(
        &self,
        account: &Account,
        purpose: OtpPurpose,
        spent: &Spent,
        principal: Principal,
    ) -> Result<Principal, IamError> {
        let stored = match self.ensure_key_free(account, &principal.public_key).await {
            Ok(()) => self.store_principal(principal).await,
            Err(error) => Err(error),
        };
        if stored.is_err() {
            self.restore_code(account, purpose, spent).await;
        }
        stored
    }

    fn issued(&self, account: &Account, public_key: String) -> Principal {
        let now = self.now();
        Principal {
            id: Uuid::new_v4(),
            account_id: account.id,
            public_key,
            device_id: None,
            name: None,
            created_at: now,
            issued_at: now,
            expires_at: self.config.issued_keys.as_ref().map(|keys| after(now, keys.ttl)),
            role: None,
        }
    }

    /// Stores without reporting it: callers report once the whole change has succeeded.
    async fn store_principal(&self, principal: Principal) -> Result<Principal, IamError> {
        match self.store.insert_principal(&principal).await {
            Ok(()) => Ok(principal),
            Err(StoreError::Conflict) => Err(IamError::new(
                PRINCIPAL_EXISTS,
                "This public key or device ID is already registered",
            )),
            Err(StoreError::NotFound) => Err(IamError::new(USER_NOT_FOUND, "User not found")),
            Err(error) => Err(error.into()),
        }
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
        let fixed = self
            .fixed_code
            .as_ref()
            .filter(|(email, _)| email == &account.email)
            .map(|(_, code)| code.as_str());
        let code = self
            .modify_otp(account.id, purpose, |state, now| {
                match otp::issue(state, policy, fixed, now) {
                    Ok(code) => (true, Ok(code)),
                    Err(error) => (false, Err(error)),
                }
            })
            .await??;
        if fixed.is_some() {
            return Ok(());
        }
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

    async fn check_code(&self, account: &Account, code: &str, purpose: OtpPurpose) -> Result<Spent, IamError> {
        let policy = &self.config.otp;
        let check = self
            .modify_otp(account.id, purpose, |state, now| {
                let check = otp::check(state, policy, code, now);
                (check != Check::Locked, check)
            })
            .await?;
        match check {
            Check::Valid(spent) => Ok(spent),
            Check::Invalid => Err(IamError::new(OTP_INVALID, "Code invalid or expired")),
            Check::Locked => Err(IamError::new(
                OTP_TOO_MANY_ATTEMPTS,
                "Too many incorrect attempts, request a new code",
            )),
        }
    }

    /// Best effort: if it fails, the user requests a new code.
    async fn restore_code(&self, account: &Account, purpose: OtpPurpose, spent: &Spent) {
        let _ = self
            .modify_otp(account.id, purpose, |state, _| (otp::restore(state, spent), ()))
            .await;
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

    pub(crate) fn now(&self) -> Timestamp {
        (self.config.clock)()
    }
}

fn key_taken(public_key: &str) -> IamError {
    IamError::new(
        PRINCIPAL_EXISTS,
        format!("Principal with public key '{public_key}' already exists"),
    )
}

fn principal_not_found() -> IamError {
    IamError::new(PRINCIPAL_NOT_FOUND, "Principal not found")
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

pub(crate) fn normalize_name(name: &str) -> Result<String, IamError> {
    normalize_label("name", name)
}

pub(crate) fn normalize_public_key(public_key: &str) -> Result<String, IamError> {
    let public_key = public_key.trim().to_ascii_lowercase();
    if public_key.len() != 64 || !public_key.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(IamError::invalid("public_key must be 64 hex characters"));
    }
    Ok(public_key)
}

pub(crate) fn normalize_label(field: &str, value: &str) -> Result<String, IamError> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > 200 {
        return Err(IamError::invalid(format!("{field} must be 1 to 200 characters")));
    }
    Ok(value.into())
}
