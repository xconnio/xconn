use crate::error::{
    INVITATION_ALREADY_SENT, INVITATION_EXPIRED, INVITATION_NOT_FOUND, IamError, NOTIFICATION_FAILED, StoreError,
    USER_ALREADY_MEMBER, USER_NOT_AUTHORIZED,
};
use crate::iam::{Iam, normalize_email};
use crate::model::{Access, Account, Invite, Resource, Role, Timestamp, after};
use crate::resources::resource_not_found;
use crate::sender::Message;
use std::time::Duration;
use uuid::Uuid;

const DEFAULT_INVITE_HOURS: u32 = 72;
const MAX_INVITE_HOURS: u32 = 168;

impl Iam {
    /// Emails `target` an invite. Admins invite members; the owner also invites admins.
    pub async fn invite(
        &self,
        email: &str,
        resource_id: Uuid,
        target: &str,
        role: Role,
        hours: Option<u32>,
    ) -> Result<Invite, IamError> {
        if role == Role::Owner {
            return Err(IamError::invalid("role must be admin or member"));
        }
        let hours = hours.unwrap_or(DEFAULT_INVITE_HOURS);
        if !(1..=MAX_INVITE_HOURS).contains(&hours) {
            return Err(IamError::invalid(format!(
                "expires_in_hours must be 1 to {MAX_INVITE_HOURS}"
            )));
        }
        let target = normalize_email(target)?;
        let least = if role == Role::Admin { Role::Owner } else { Role::Admin };
        let (inviter, resource) = self.member(email, resource_id, least).await?;
        if let Some(account) = self.store.account_by_email(&target).await?
            && self.store.access(resource.id, account.id).await?.is_some()
        {
            return Err(IamError::new(
                USER_ALREADY_MEMBER,
                "Already has access to this resource",
            ));
        }
        let now = self.now();
        let invite = Invite {
            id: Uuid::new_v4(),
            resource_id: resource.id,
            inviter_id: inviter.account_id,
            email: target,
            role,
            created_at: now,
            expires_at: after(now, Duration::from_secs(u64::from(hours) * 3600)),
        };
        self.insert_invite(&invite, now).await?;
        let inviter = self.store.account_by_id(inviter.account_id).await?;
        let message = Message::Invite {
            to: invite.email.clone(),
            inviter: inviter.map(|account| account.email).unwrap_or_default(),
            resource: resource.name,
            role,
        };
        if let Err(error) = self.sender.send(message).await {
            let _ = self.store.delete_invite(invite.id).await;
            return Err(IamError::new(
                NOTIFICATION_FAILED,
                format!("Couldn't send the invite: {error}"),
            ));
        }
        Ok(invite)
    }

    async fn insert_invite(&self, invite: &Invite, now: Timestamp) -> Result<(), IamError> {
        match self.store.insert_invite(invite).await {
            Ok(()) => return Ok(()),
            Err(StoreError::NotFound) => return Err(resource_not_found()),
            Err(StoreError::Conflict) => {}
            Err(error) => return Err(error.into()),
        }
        let pending = self.store.invites_to(&invite.email).await?;
        let Some(old) = pending.iter().find(|old| old.resource_id == invite.resource_id) else {
            return Err(already_sent());
        };
        if !old.is_expired(now) {
            return Err(already_sent());
        }
        let _ = self.store.delete_invite(old.id).await;
        match self.store.insert_invite(invite).await {
            Ok(()) => Ok(()),
            Err(StoreError::Conflict) => Err(already_sent()),
            Err(StoreError::NotFound) => Err(resource_not_found()),
            Err(error) => Err(error.into()),
        }
    }

    /// Unexpired invites to the caller's email, with their resources and inviters.
    pub async fn invites_received(&self, email: &str) -> Result<Vec<(Invite, Resource, Account)>, IamError> {
        let account = self.verified_account(email).await?;
        let now = self.now();
        let mut invites = Vec::new();
        for invite in self.store.invites_to(&account.email).await? {
            if invite.is_expired(now) {
                let _ = self.store.delete_invite(invite.id).await;
                continue;
            }
            let resource = self.store.resource_by_id(invite.resource_id).await?;
            let inviter = self.store.account_by_id(invite.inviter_id).await?;
            if let (Some(resource), Some(inviter)) = (resource, inviter) {
                invites.push((invite, resource, inviter));
            }
        }
        Ok(invites)
    }

    pub async fn invites_sent(&self, email: &str) -> Result<Vec<(Invite, Resource)>, IamError> {
        let account = self.verified_account(email).await?;
        let now = self.now();
        let mut invites = Vec::new();
        for invite in self.store.invites_from(account.id).await? {
            if invite.is_expired(now) {
                let _ = self.store.delete_invite(invite.id).await;
                continue;
            }
            if !self.can_invite(&invite).await? {
                continue;
            }
            if let Some(resource) = self.store.resource_by_id(invite.resource_id).await? {
                invites.push((invite, resource));
            }
        }
        Ok(invites)
    }

    /// Only the inviter may cancel an invitation.
    pub async fn cancel_invite(&self, email: &str, invite_id: Uuid) -> Result<(), IamError> {
        let account = self.verified_account(email).await?;
        let invite = self.store.invite(invite_id).await?.ok_or_else(not_found)?;
        if invite.inviter_id != account.id {
            return Err(IamError::new(
                USER_NOT_AUTHORIZED,
                "Only the inviter can cancel an invite",
            ));
        }
        match self.store.delete_invite(invite.id).await {
            Ok(()) => Ok(()),
            Err(StoreError::NotFound) => Err(not_found()),
            Err(error) => Err(error.into()),
        }
    }

    /// Accepts or declines an invite to the caller's email. Accepting gives the invited role,
    /// if the inviter can still invite.
    pub async fn respond_invite(&self, email: &str, invite_id: Uuid, accept: bool) -> Result<Option<Access>, IamError> {
        let account = self.verified_account(email).await?;
        let invite = self.store.invite(invite_id).await?.ok_or_else(not_found)?;
        if invite.email != account.email {
            return Err(not_found());
        }
        if !accept {
            return match self.store.delete_invite(invite.id).await {
                Ok(()) => Ok(None),
                Err(StoreError::NotFound) => Err(not_found()),
                Err(error) => Err(error.into()),
            };
        }
        if invite.is_expired(self.now()) {
            return Err(IamError::new(INVITATION_EXPIRED, "The invite has expired"));
        }
        let resource = self
            .store
            .resource_by_id(invite.resource_id)
            .await?
            .ok_or_else(not_found)?;
        if !self.can_invite(&invite).await? {
            let _ = self.store.delete_invite(invite.id).await;
            return Err(not_found());
        }
        if self.store.access(resource.id, account.id).await?.is_some() {
            let _ = self.store.delete_invite(invite.id).await;
            return Err(IamError::new(
                USER_ALREADY_MEMBER,
                "Already has access to this resource",
            ));
        }
        let access = Access {
            resource_id: resource.id,
            account_id: account.id,
            role: invite.role,
            created_at: self.now(),
        };
        match self.store.accept_invite(invite.id, &access).await {
            Ok(()) => {}
            Err(StoreError::NotFound) => return Err(not_found()),
            Err(error) => return Err(error.into()),
        }
        self.events.access_changed(&resource, &account, Some(access.role)).await;
        Ok(Some(access))
    }

    async fn can_invite(&self, invite: &Invite) -> Result<bool, IamError> {
        let least = if invite.role == Role::Admin {
            Role::Owner
        } else {
            Role::Admin
        };
        let inviter = self.store.access(invite.resource_id, invite.inviter_id).await?;
        Ok(inviter.is_some_and(|inviter| inviter.role <= least))
    }

    /// Removes a pending invite of `email` to the resource, as access was given directly.
    pub(crate) async fn drop_invite(&self, resource_id: Uuid, email: &str) -> Result<(), IamError> {
        for invite in self.store.invites_to(email).await? {
            if invite.resource_id == resource_id {
                let _ = self.store.delete_invite(invite.id).await;
            }
        }
        Ok(())
    }
}

fn already_sent() -> IamError {
    IamError::new(INVITATION_ALREADY_SENT, "This email is already invited")
}

fn not_found() -> IamError {
    IamError::new(INVITATION_NOT_FOUND, "Invite not found")
}
