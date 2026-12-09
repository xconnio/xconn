use super::{AccountStore, InviteStore, PrincipalStore, ResourceStore};
use crate::error::StoreError;
use crate::model::{Access, Account, Invite, OtpPurpose, OtpState, Principal, Resource, Role};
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
    principals: HashMap<Uuid, Principal>,
    keys: HashMap<String, Uuid>,
    resources: HashMap<Uuid, Resource>,
    access: HashMap<(Uuid, Uuid), Access>,
    invites: HashMap<Uuid, Invite>,
}

impl State {
    /// Whether `principal`'s key or device ID belongs to a principal other than `except`.
    fn taken(&self, principal: &Principal, except: Option<Uuid>) -> bool {
        let other = |id: &Uuid| Some(*id) != except;
        self.keys.get(&principal.public_key).is_some_and(other)
            || principal.device_id.is_some()
                && self.principals.values().any(|stored| {
                    stored.account_id == principal.account_id
                        && stored.device_id == principal.device_id
                        && other(&stored.id)
                })
    }
}

impl State {
    fn resource_taken(&self, resource: &Resource) -> bool {
        self.resources.values().any(|stored| {
            stored.id != resource.id
                && (stored.authid == resource.authid
                    || stored.public_key == resource.public_key
                    || stored.realm == resource.realm
                    || stored.owner_id == resource.owner_id && stored.name == resource.name)
        })
    }

    fn remove_resource(&mut self, id: Uuid) -> Option<Resource> {
        self.access.retain(|(resource_id, _), _| *resource_id != id);
        self.invites.retain(|_, invite| invite.resource_id != id);
        self.resources.remove(&id)
    }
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
        let State { principals, keys, .. } = &mut *state;
        principals.retain(|_, principal| {
            let keep = principal.account_id != id;
            if !keep {
                keys.remove(&principal.public_key);
            }
            keep
        });
        let owned: Vec<_> = state
            .resources
            .values()
            .filter(|resource| resource.owner_id == id)
            .map(|resource| resource.id)
            .collect();
        for resource in owned {
            state.remove_resource(resource);
        }
        state.access.retain(|(_, account_id), _| *account_id != id);
        state.invites.retain(|_, invite| invite.inviter_id != id);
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
        match (state.otp.get(&key).map(|stored| stored.version), otp.version) {
            (None, 0) => {}
            (None, _) => return Err(StoreError::NotFound),
            (Some(stored), version) if stored == version => {}
            _ => return Err(StoreError::Conflict),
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

#[async_trait]
impl PrincipalStore for MemoryStore {
    async fn insert_principal(&self, principal: &Principal) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.accounts.contains_key(&principal.account_id) {
            return Err(StoreError::NotFound);
        }
        if state.taken(principal, None) || state.principals.contains_key(&principal.id) {
            return Err(StoreError::Conflict);
        }
        state.keys.insert(principal.public_key.clone(), principal.id);
        state.principals.insert(principal.id, principal.clone());
        Ok(())
    }

    async fn principal_by_key(&self, public_key: &str) -> Result<Option<Principal>, StoreError> {
        let state = self.state.lock().unwrap();
        Ok(state
            .keys
            .get(public_key)
            .and_then(|id| state.principals.get(id))
            .cloned())
    }

    async fn principals(&self, account_id: Uuid) -> Result<Vec<Principal>, StoreError> {
        let state = self.state.lock().unwrap();
        let mut principals: Vec<_> = state
            .principals
            .values()
            .filter(|principal| principal.account_id == account_id)
            .cloned()
            .collect();
        principals.sort_by_key(|principal| (principal.created_at, principal.id));
        Ok(principals)
    }

    async fn replace_principal(&self, old_id: Uuid, new: &Principal) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.principals.contains_key(&old_id) || !state.accounts.contains_key(&new.account_id) {
            return Err(StoreError::NotFound);
        }
        if state.taken(new, Some(old_id)) || (new.id != old_id && state.principals.contains_key(&new.id)) {
            return Err(StoreError::Conflict);
        }
        let old = state.principals.remove(&old_id).expect("checked above");
        state.keys.remove(&old.public_key);
        state.keys.insert(new.public_key.clone(), new.id);
        state.principals.insert(new.id, new.clone());
        Ok(())
    }

    async fn delete_principal(&self, id: Uuid) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        let principal = state.principals.remove(&id).ok_or(StoreError::NotFound)?;
        state.keys.remove(&principal.public_key);
        Ok(())
    }
}

#[async_trait]
impl ResourceStore for MemoryStore {
    async fn insert_resource(&self, resource: &Resource, owner: &Access) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.accounts.contains_key(&resource.owner_id) || !state.accounts.contains_key(&owner.account_id) {
            return Err(StoreError::NotFound);
        }
        if state.resource_taken(resource) || state.resources.contains_key(&resource.id) {
            return Err(StoreError::Conflict);
        }
        state.resources.insert(resource.id, resource.clone());
        state.access.insert((resource.id, owner.account_id), owner.clone());
        Ok(())
    }

    async fn resource_by_id(&self, id: Uuid) -> Result<Option<Resource>, StoreError> {
        Ok(self.state.lock().unwrap().resources.get(&id).cloned())
    }

    async fn resource_by_realm(&self, realm: &str) -> Result<Option<Resource>, StoreError> {
        let state = self.state.lock().unwrap();
        Ok(state
            .resources
            .values()
            .find(|resource| resource.realm == realm)
            .cloned())
    }

    async fn resource_by_authid(&self, authid: &str) -> Result<Option<Resource>, StoreError> {
        let state = self.state.lock().unwrap();
        Ok(state
            .resources
            .values()
            .find(|resource| resource.authid == authid)
            .cloned())
    }

    async fn resources_for(&self, account_id: Uuid) -> Result<Vec<(Resource, Role)>, StoreError> {
        let state = self.state.lock().unwrap();
        let mut resources: Vec<_> = state
            .access
            .values()
            .filter(|access| access.account_id == account_id)
            .filter_map(|access| {
                let resource = state.resources.get(&access.resource_id)?;
                Some((resource.clone(), access.role))
            })
            .collect();
        resources.sort_by_key(|(resource, _)| (resource.created_at, resource.id));
        Ok(resources)
    }

    async fn update_resource(&self, resource: &Resource) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        let stored = state.resources.get(&resource.id).ok_or(StoreError::NotFound)?;
        if stored.version != resource.version || state.resource_taken(resource) {
            return Err(StoreError::Conflict);
        }
        state.resources.insert(
            resource.id,
            Resource {
                version: resource.version + 1,
                ..resource.clone()
            },
        );
        Ok(())
    }

    async fn delete_resource(&self, id: Uuid) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        state.remove_resource(id).map(|_| ()).ok_or(StoreError::NotFound)
    }

    async fn access(&self, resource_id: Uuid, account_id: Uuid) -> Result<Option<Access>, StoreError> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .access
            .get(&(resource_id, account_id))
            .cloned())
    }

    async fn accesses(&self, resource_id: Uuid) -> Result<Vec<Access>, StoreError> {
        let state = self.state.lock().unwrap();
        let mut accesses: Vec<_> = state
            .access
            .values()
            .filter(|access| access.resource_id == resource_id)
            .cloned()
            .collect();
        accesses.sort_by_key(|access| (access.created_at, access.account_id));
        Ok(accesses)
    }

    async fn put_access(&self, access: &Access) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.resources.contains_key(&access.resource_id) || !state.accounts.contains_key(&access.account_id) {
            return Err(StoreError::NotFound);
        }
        state
            .access
            .insert((access.resource_id, access.account_id), access.clone());
        Ok(())
    }

    async fn delete_access(&self, resource_id: Uuid, account_id: Uuid) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        state
            .access
            .remove(&(resource_id, account_id))
            .map(|_| ())
            .ok_or(StoreError::NotFound)
    }
}

fn oldest_first(mut invites: Vec<Invite>) -> Vec<Invite> {
    invites.sort_by_key(|invite| (invite.created_at, invite.id));
    invites
}

#[async_trait]
impl InviteStore for MemoryStore {
    async fn insert_invite(&self, invite: &Invite) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.resources.contains_key(&invite.resource_id) || !state.accounts.contains_key(&invite.inviter_id) {
            return Err(StoreError::NotFound);
        }
        let taken = state.invites.values().any(|stored| {
            stored.id == invite.id || stored.resource_id == invite.resource_id && stored.email == invite.email
        });
        if taken {
            return Err(StoreError::Conflict);
        }
        state.invites.insert(invite.id, invite.clone());
        Ok(())
    }

    async fn invite(&self, id: Uuid) -> Result<Option<Invite>, StoreError> {
        Ok(self.state.lock().unwrap().invites.get(&id).cloned())
    }

    async fn invites_to(&self, email: &str) -> Result<Vec<Invite>, StoreError> {
        let state = self.state.lock().unwrap();
        let invites = state.invites.values().filter(|invite| invite.email == email);
        Ok(oldest_first(invites.cloned().collect()))
    }

    async fn invites_from(&self, inviter_id: Uuid) -> Result<Vec<Invite>, StoreError> {
        let state = self.state.lock().unwrap();
        let invites = state.invites.values().filter(|invite| invite.inviter_id == inviter_id);
        Ok(oldest_first(invites.cloned().collect()))
    }

    async fn delete_invite(&self, id: Uuid) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        state.invites.remove(&id).map(|_| ()).ok_or(StoreError::NotFound)
    }

    async fn accept_invite(&self, id: Uuid, access: &Access) -> Result<(), StoreError> {
        let mut state = self.state.lock().unwrap();
        if !state.invites.contains_key(&id)
            || !state.resources.contains_key(&access.resource_id)
            || !state.accounts.contains_key(&access.account_id)
        {
            return Err(StoreError::NotFound);
        }
        state.invites.remove(&id);
        state
            .access
            .insert((access.resource_id, access.account_id), access.clone());
        Ok(())
    }
}
