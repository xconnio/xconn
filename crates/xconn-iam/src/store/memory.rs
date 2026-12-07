use super::AccountStore;
use crate::error::StoreError;
use crate::model::{Account, OtpPurpose, OtpState};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Mutex};
use uuid::Uuid;

#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    accounts: HashMap<Uuid, Account>,
    emails: HashMap<String, Uuid>,
    otp: HashMap<(Uuid, OtpPurpose), OtpState>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AccountStore for MemoryStore {
    async fn insert_account(&self, account: &Account) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if state.emails.contains_key(&account.email) || state.accounts.contains_key(&account.id) {
            return Err(StoreError::Conflict);
        }
        state.emails.insert(account.email.clone(), account.id);
        state.accounts.insert(account.id, account.clone());
        Ok(())
    }

    async fn account_by_id(&self, id: Uuid) -> Result<Option<Account>, StoreError> {
        Ok(self.state.lock().unwrap().accounts.get(&id).cloned())
    }

    async fn account_by_email(&self, email: &str) -> Result<Option<Account>, StoreError> {
        let state = self.state.lock().unwrap();
        Ok(state.emails.get(email).and_then(|id| state.accounts.get(id)).cloned())
    }

    async fn update_account(&self, account: &Account) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        let State { accounts, emails, .. } = &mut *state;
        let stored = accounts.get_mut(&account.id).ok_or(StoreError::NotFound)?;
        if stored.version != account.version {
            return Err(StoreError::Conflict);
        }
        if stored.email != account.email {
            if emails.contains_key(&account.email) {
                return Err(StoreError::Conflict);
            }
            emails.remove(&stored.email);
            emails.insert(account.email.clone(), account.id);
        }
        *stored = Account {
            version: account.version + 1,
            ..account.clone()
        };
        Ok(())
    }

    async fn delete_account(&self, id: Uuid) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        let account = state.accounts.remove(&id).ok_or(StoreError::NotFound)?;
        state.emails.remove(&account.email);
        state.otp.retain(|(account_id, _), _| *account_id != id);
        Ok(())
    }

    async fn otp_state(&self, account_id: Uuid, purpose: OtpPurpose) -> Result<Option<OtpState>, StoreError> {
        Ok(self.state.lock().unwrap().otp.get(&(account_id, purpose)).cloned())
    }

    async fn update_otp_state(&self, otp: &OtpState) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.accounts.contains_key(&otp.account_id) {
            return Err(StoreError::NotFound);
        }
        let key = (otp.account_id, otp.purpose);
        let stored_version = state.otp.get(&key).map(|stored| stored.version);
        if stored_version.unwrap_or(0) != otp.version {
            return Err(StoreError::Conflict);
        }
        state.otp.insert(
            key,
            OtpState {
                version: otp.version + 1,
                ..otp.clone()
            },
        );
        Ok(())
    }
}
