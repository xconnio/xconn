use crate::error::{
    ACCESS_NOT_FOUND, IamError, RESOURCE_EXISTS, RESOURCE_NOT_FOUND, StoreError, USER_NOT_AUTHORIZED, USER_NOT_FOUND,
};
use crate::iam::{Iam, normalize_label, normalize_name, normalize_public_key};
use crate::model::{Access, Account, Principal, Resource, Role};
use uuid::Uuid;

impl Iam {
    /// The caller becomes the resource's owner; its realm is a new UUID.
    pub async fn create_resource(
        &self,
        email: &str,
        name: &str,
        authid: &str,
        public_key: &str,
    ) -> Result<Resource, IamError> {
        let account = self.verified_account(email).await?;
        let now = self.now();
        let resource = Resource {
            id: Uuid::new_v4(),
            owner_id: account.id,
            name: normalize_name(name)?,
            authid: normalize_authid(authid)?,
            public_key: normalize_public_key(public_key)?,
            realm: Uuid::new_v4().to_string(),
            created_at: now,
            updated_at: now,
            version: 0,
        };
        let owner = Access {
            resource_id: resource.id,
            account_id: account.id,
            role: Role::Owner,
            created_at: now,
        };
        match self.store.insert_resource(&resource, &owner).await {
            Ok(()) => Ok(resource),
            Err(StoreError::Conflict) => Err(resource_exists()),
            Err(StoreError::NotFound) => Err(IamError::new(USER_NOT_FOUND, "User not found")),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn resources(&self, email: &str) -> Result<Vec<(Resource, Role)>, IamError> {
        let account = self.verified_account(email).await?;
        Ok(self.store.resources_for(account.id).await?)
    }

    pub async fn update_resource(
        &self,
        email: &str,
        resource_id: Uuid,
        name: Option<&str>,
        public_key: Option<&str>,
    ) -> Result<Resource, IamError> {
        let name = name.map(normalize_name).transpose()?;
        let public_key = public_key.map(normalize_public_key).transpose()?;
        let (_, old) = self.member(email, resource_id, Role::Owner).await?;
        let mut new = old.clone();
        new.name = name.unwrap_or(new.name);
        new.public_key = public_key.unwrap_or(new.public_key);
        new.updated_at = self.now();
        match self.store.update_resource(&new).await {
            Ok(()) => {}
            Err(StoreError::Conflict) => return Err(resource_exists()),
            Err(StoreError::NotFound) => return Err(resource_not_found()),
            Err(error) => return Err(error.into()),
        }
        new.version += 1;
        self.events.resource_updated(&old, &new).await;
        Ok(new)
    }

    pub async fn delete_resource(&self, email: &str, resource_id: Uuid) -> Result<Resource, IamError> {
        let (_, resource) = self.member(email, resource_id, Role::Owner).await?;
        match self.store.delete_resource(resource.id).await {
            Ok(()) | Err(StoreError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
        self.events.resource_deleted(&resource).await;
        Ok(resource)
    }

    pub async fn my_access(&self, email: &str, resource_id: Uuid) -> Result<Access, IamError> {
        let (access, _) = self.member(email, resource_id, Role::Member).await?;
        Ok(access)
    }

    /// Who has access, with their accounts. For the owner and admins.
    pub async fn accesses(&self, email: &str, resource_id: Uuid) -> Result<Vec<(Access, Account)>, IamError> {
        let (_, resource) = self.member(email, resource_id, Role::Admin).await?;
        let mut accesses = Vec::new();
        for access in self.store.accesses(resource.id).await? {
            if let Some(account) = self.store.account_by_id(access.account_id).await? {
                accesses.push((access, account));
            }
        }
        Ok(accesses)
    }

    /// Gives `target` the admin or member role. For the owner.
    pub async fn set_access(
        &self,
        email: &str,
        resource_id: Uuid,
        target: &str,
        role: Role,
    ) -> Result<Access, IamError> {
        if role == Role::Owner {
            return Err(IamError::invalid("role must be admin or member"));
        }
        let (owner, resource) = self.member(email, resource_id, Role::Owner).await?;
        let account = self.verified_account(target).await?;
        if account.id == owner.account_id {
            return Err(IamError::new(USER_NOT_AUTHORIZED, "Cannot change the owner's role"));
        }
        let previous = self.store.access(resource.id, account.id).await?;
        let access = Access {
            resource_id: resource.id,
            account_id: account.id,
            role,
            created_at: previous.as_ref().map_or_else(|| self.now(), |access| access.created_at),
        };
        match self.store.put_access(&access).await {
            Ok(()) => {}
            Err(StoreError::NotFound) => return Err(resource_not_found()),
            Err(error) => return Err(error.into()),
        }
        self.drop_invite(resource.id, &account.email).await?;
        if previous.is_none_or(|previous| previous.role != role) {
            self.events.access_changed(&resource, &account, Some(role)).await;
        }
        Ok(access)
    }

    /// The owner revokes anyone else's access; anyone else may give up their own.
    pub async fn revoke_access(&self, email: &str, resource_id: Uuid, target: &str) -> Result<(), IamError> {
        let (caller, resource) = self.member(email, resource_id, Role::Member).await?;
        let account = self.account(target).await?;
        if account.id == resource.owner_id {
            return Err(IamError::new(USER_NOT_AUTHORIZED, "Cannot revoke the owner's access"));
        }
        if caller.role != Role::Owner && caller.account_id != account.id {
            return Err(IamError::new(USER_NOT_AUTHORIZED, "Only the owner can revoke access"));
        }
        match self.store.delete_access(resource.id, account.id).await {
            Ok(()) => {}
            Err(StoreError::NotFound) => return Err(IamError::new(ACCESS_NOT_FOUND, "No such access")),
            Err(error) => return Err(error.into()),
        }
        self.events.access_changed(&resource, &account, None).await;
        Ok(())
    }

    pub async fn resource_for_realm(&self, realm: &str) -> Result<Option<Resource>, IamError> {
        Ok(self.store.resource_by_realm(realm).await?)
    }

    /// A resource by its ID or authid, whoever has access: for a trusted service.
    pub async fn lookup_resource(&self, which: ResourceRef<'_>) -> Result<Resource, IamError> {
        let resource = match which {
            ResourceRef::Id(id) => self.store.resource_by_id(id).await?,
            ResourceRef::Authid(authid) => self.store.resource_by_authid(&normalize_authid(authid)?).await?,
        };
        resource.ok_or_else(resource_not_found)
    }

    pub async fn role(&self, resource: &Resource, account: &Account) -> Result<Option<Role>, IamError> {
        Ok(self
            .store
            .access(resource.id, account.id)
            .await?
            .map(|access| access.role))
    }

    /// Verified accounts only, with their unexpired keys. Keys with their own role are left out,
    /// but for those with one of `key_roles`, the roles let into resources.
    pub async fn access_keys(
        &self,
        resource: &Resource,
        key_roles: &[String],
    ) -> Result<Vec<(Account, Role, Vec<Principal>)>, IamError> {
        let now = self.now();
        let mut keys = Vec::new();
        for access in self.store.accesses(resource.id).await? {
            let Some(account) = self.store.account_by_id(access.account_id).await? else {
                continue;
            };
            if !account.is_verified() {
                continue;
            }
            let principals = self.store.principals(account.id).await?;
            let principals = principals
                .into_iter()
                .filter(|key| key.role.as_ref().is_none_or(|role| key_roles.contains(role)) && !key.is_expired(now))
                .collect();
            keys.push((account, access.role, principals));
        }
        Ok(keys)
    }

    /// A resource the caller cannot see is reported as not found.
    pub(crate) async fn member(
        &self,
        email: &str,
        resource_id: Uuid,
        least: Role,
    ) -> Result<(Access, Resource), IamError> {
        let account = self.verified_account(email).await?;
        let resource = self
            .store
            .resource_by_id(resource_id)
            .await?
            .ok_or_else(resource_not_found)?;
        let access = self
            .store
            .access(resource.id, account.id)
            .await?
            .ok_or_else(resource_not_found)?;
        if access.role > least {
            return Err(IamError::new(
                USER_NOT_AUTHORIZED,
                format!("Requires the {} role", least.as_str()),
            ));
        }
        Ok((access, resource))
    }
}

fn normalize_authid(authid: &str) -> Result<String, IamError> {
    let authid = normalize_label("authid", authid)?;
    if authid.chars().any(char::is_whitespace) || authid.contains('@') {
        return Err(IamError::invalid("authid must not contain whitespace or '@'"));
    }
    Ok(authid)
}

fn resource_exists() -> IamError {
    IamError::new(
        RESOURCE_EXISTS,
        "A resource with this name, authid or public key already exists",
    )
}

/// Which resource [`Iam::lookup_resource`] finds.
#[derive(Clone, Copy, Debug)]
pub enum ResourceRef<'a> {
    Id(Uuid),
    Authid(&'a str),
}

pub(crate) fn resource_not_found() -> IamError {
    IamError::new(RESOURCE_NOT_FOUND, "Resource not found")
}
