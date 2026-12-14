use crate::error::{IamError, USER_NOT_AUTHORIZED};
use crate::iam::{Iam, PrincipalRef, normalize_email, normalize_public_key};
use crate::model::{Access, Account, Invite, Principal, Resource, Role};
use crate::resources::ResourceRef;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex as AsyncMutex;
use xconn::{Error, Invocation, Result as RpcResult, Value, WampError, session::Session};

/// The root the procedures are registered under, as `<root>.account.create` and so on.
pub const DEFAULT_PREFIX: &str = "io.xconn.iam";

#[derive(Clone, Copy)]
enum Procedure {
    Create,
    Get,
    Update,
    Delete,
    Verify,
    ResendVerification,
    ForgotPassword,
    ResetPassword,
    Login,
    VerifyLogin,
    AddPrincipal,
    ListPrincipals,
    RotatePrincipal,
    DeletePrincipal,
    GrantPrincipal,
    LookupPrincipal,
    CreateResource,
    ListResources,
    UpdateResource,
    DeleteResource,
    LookupResource,
    GetAccess,
    ListAccess,
    SetAccess,
    RevokeAccess,
    CreateInvite,
    ReceivedInvites,
    SentInvites,
    CancelInvite,
    RespondInvite,
}

impl Procedure {
    const ALL: [Self; 30] = [
        Self::Create,
        Self::Get,
        Self::Update,
        Self::Delete,
        Self::Verify,
        Self::ResendVerification,
        Self::ForgotPassword,
        Self::ResetPassword,
        Self::Login,
        Self::VerifyLogin,
        Self::AddPrincipal,
        Self::ListPrincipals,
        Self::RotatePrincipal,
        Self::DeletePrincipal,
        Self::GrantPrincipal,
        Self::LookupPrincipal,
        Self::CreateResource,
        Self::ListResources,
        Self::UpdateResource,
        Self::DeleteResource,
        Self::LookupResource,
        Self::GetAccess,
        Self::ListAccess,
        Self::SetAccess,
        Self::RevokeAccess,
        Self::CreateInvite,
        Self::ReceivedInvites,
        Self::SentInvites,
        Self::CancelInvite,
        Self::RespondInvite,
    ];

    fn suffix(self) -> &'static str {
        match self {
            Self::Create => "account.create",
            Self::Get => "account.get",
            Self::Update => "account.update",
            Self::Delete => "account.delete",
            Self::Verify => "account.verify",
            Self::ResendVerification => "account.otp.resend",
            Self::ForgotPassword => "account.password.forget",
            Self::ResetPassword => "account.password.reset",
            Self::Login => "account.login",
            Self::VerifyLogin => "account.login.verify",
            Self::AddPrincipal => "principal.add",
            Self::ListPrincipals => "principal.list",
            Self::RotatePrincipal => "principal.rotate",
            Self::DeletePrincipal => "principal.delete",
            Self::GrantPrincipal => "principal.grant",
            Self::LookupPrincipal => "principal.lookup",
            Self::CreateResource => "resource.create",
            Self::ListResources => "resource.list",
            Self::UpdateResource => "resource.update",
            Self::DeleteResource => "resource.delete",
            Self::LookupResource => "resource.lookup",
            Self::GetAccess => "resource.access.get",
            Self::ListAccess => "resource.access.list",
            Self::SetAccess => "resource.access.set",
            Self::RevokeAccess => "resource.access.revoke",
            Self::CreateInvite => "resource.invite.create",
            Self::ReceivedInvites => "resource.invite.received",
            Self::SentInvites => "resource.invite.sent",
            Self::CancelInvite => "resource.invite.cancel",
            Self::RespondInvite => "resource.invite.respond",
        }
    }

    /// Arguments in positional order; each can also be passed as a keyword.
    fn params(self) -> &'static [&'static str] {
        match self {
            Self::Create => &["email", "name", "password"],
            Self::Update => &["name", "password"],
            Self::Verify | Self::VerifyLogin => &["email", "code", "public_key"],
            Self::ResendVerification | Self::ForgotPassword | Self::Login => &["email"],
            Self::ResetPassword => &["email", "password", "code"],
            Self::AddPrincipal => &["code", "public_key", "device_id", "name"],
            Self::RotatePrincipal => &["old_public_key", "new_public_key"],
            Self::DeletePrincipal => &["public_key", "device_id"],
            Self::GrantPrincipal => &["email", "public_key", "name", "role"],
            Self::CreateResource => &["name", "authid", "public_key"],
            Self::UpdateResource => &["id", "name", "public_key"],
            Self::DeleteResource => &["id"],
            Self::LookupPrincipal => &["public_key"],
            Self::LookupResource => &["id", "authid"],
            // `email`: the account a trusted service reads for.
            Self::Get | Self::ListPrincipals | Self::ListResources => &["email"],
            Self::GetAccess => &["resource_id", "email"],
            Self::ListAccess => &["resource_id"],
            Self::SetAccess => &["resource_id", "email", "role"],
            Self::RevokeAccess => &["resource_id", "email"],
            Self::CreateInvite => &["resource_id", "email", "role", "expires_in_hours"],
            Self::CancelInvite => &["id"],
            Self::RespondInvite => &["id", "accept"],
            Self::Delete | Self::ReceivedInvites | Self::SentInvites => &[],
        }
    }
}

/// The caller roles the service accepts. Without them, any caller acts on the account its
/// authid names.
#[derive(Clone, Debug, Default)]
pub struct Roles {
    pub account: String,
    /// Password sign-ins, which may only exchange a login code for a key; `account` if None.
    pub password: Option<String>,
    /// Trusted services, which may grant keys (`principal.grant`), look keys and resources up,
    /// and read any account by naming it (`email`). None disables it.
    pub service: Option<String>,
    /// The roles a service may grant a key (`principal.grant` with `role`). A key with one may
    /// read who it is (`account.get`), and rotate and remove itself, but not list the account's
    /// keys or its access; the realm's permissions for the role say which of those, and what
    /// else, it may call.
    pub key_roles: Vec<String>,
    /// The key roles let into resources, of `key_roles`: only these may list the account's
    /// resources (`resource.list`), whose realms they join.
    pub resource_key_roles: Vec<String>,
}

/// Serves an [`Iam`] as WAMP procedures. The hosting realm must disclose callers;
/// who may call which procedure is left to the realm's permissions.
pub struct IamService {
    session: Session,
    registrations: AsyncMutex<Vec<i64>>,
    executor: tokio::runtime::Handle,
}

impl IamService {
    /// Register under `prefix` or [`DEFAULT_PREFIX`]. Use distinct prefixes for services on the same realm.
    /// Set `roles` to restrict account operations to callers with those roles, even if another caller's
    /// authid matches the account email.
    pub async fn start(
        session: Session,
        iam: Arc<Iam>,
        prefix: Option<&str>,
        roles: Option<Roles>,
    ) -> Result<Self, Error> {
        let roles = roles.map(Arc::new);
        let prefix = prefix.unwrap_or(DEFAULT_PREFIX);
        validate_prefix(prefix)?;
        let service = Self {
            session: session.clone(),
            registrations: AsyncMutex::new(Vec::new()),
            executor: tokio::runtime::Handle::current(),
        };
        for procedure in Procedure::ALL {
            let (iam, roles) = (iam.clone(), roles.clone());
            let uri = format!("{prefix}.{}", procedure.suffix());
            let registered = session
                .register(&uri, move |invocation| {
                    let (iam, roles) = (iam.clone(), roles.clone());
                    async move { reply(handle(&iam, procedure, &invocation, roles.as_deref()).await) }
                })
                .send()
                .await
                .and_then(|response| match response.error {
                    Some(error) => Err(Error::application(error)),
                    None => Ok(response.registration_id),
                });
            match registered {
                Ok(id) => service.registrations.lock().await.push(id),
                Err(error) => {
                    let _ = service.close().await;
                    return Err(error);
                }
            }
        }
        Ok(service)
    }

    pub async fn close(&self) -> Result<(), Error> {
        let mut failure = None;
        for id in self.registrations.lock().await.drain(..) {
            match self.session.unregister(id).await {
                Ok(Some(error)) => {
                    failure.get_or_insert(Error::application(error));
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
                Ok(None) => {}
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl Drop for IamService {
    fn drop(&mut self) {
        let registrations = std::mem::take(self.registrations.get_mut());
        if registrations.is_empty() {
            return;
        }
        let session = self.session.clone();
        self.executor.spawn(async move {
            for id in registrations {
                let _ = session.unregister(id).await;
            }
        });
    }
}

async fn handle(
    iam: &Iam,
    procedure: Procedure,
    invocation: &Invocation,
    roles: Option<&Roles>,
) -> Result<Option<Value>, IamError> {
    let params = Params {
        invocation,
        names: procedure.params(),
    };
    let value = match procedure {
        Procedure::Create => {
            let password = params.optional_string("password")?;
            let account = iam
                .create_account(&params.string("email")?, &params.string("name")?, password)
                .await?;
            account_value(&account)
        }
        Procedure::Get => account_value(
            &iam.account(&subject(invocation, roles, &params, |r| &r.key_roles)?)
                .await?,
        ),
        Procedure::Update => {
            let name = params.optional_string("name")?;
            let password = params.optional_string("password")?;
            let account = iam
                .update_account(&caller(invocation, roles)?, name.as_deref(), password)
                .await?;
            account_value(&account)
        }
        Procedure::Delete => {
            iam.delete_account(&caller(invocation, roles)?).await?;
            return Ok(None);
        }
        Procedure::Verify => {
            let public_key = params.optional_string("public_key")?;
            let (account, principal) = iam
                .verify_account(&params.string("email")?, &params.string("code")?, public_key.as_deref())
                .await?;
            let mut fields = HashMap::from([("account".to_string(), account_value(&account))]);
            if let Some(principal) = principal {
                fields.insert("principal".into(), principal_value(&principal));
            }
            Value::Dict(fields)
        }
        Procedure::ResendVerification => {
            iam.resend_verification(&params.string("email")?).await?;
            return Ok(None);
        }
        Procedure::ForgotPassword => {
            iam.forgot_password(&params.string("email")?).await?;
            return Ok(None);
        }
        Procedure::ResetPassword => {
            iam.reset_password(
                &params.string("email")?,
                &params.string("code")?,
                params.string("password")?,
            )
            .await?;
            return Ok(None);
        }
        Procedure::Login => {
            iam.request_login(&caller_as(invocation, roles, &params.string("email")?)?)
                .await?;
            return Ok(None);
        }
        Procedure::VerifyLogin => {
            let email = caller_as(invocation, roles, &params.string("email")?)?;
            let principal = iam
                .verify_login(&email, &params.string("code")?, &params.string("public_key")?)
                .await?;
            principal_value(&principal)
        }
        Procedure::AddPrincipal => {
            let device_id = params.optional_string("device_id")?;
            let name = params.optional_string("name")?;
            let principal = iam
                .add_principal(
                    &caller(invocation, roles)?,
                    &params.string("code")?,
                    &params.string("public_key")?,
                    device_id.as_deref(),
                    name.as_deref(),
                )
                .await?;
            principal_value(&principal)
        }
        Procedure::ListPrincipals => {
            let principals = iam
                .principals(&subject(invocation, roles, &params, no_key_roles)?)
                .await?;
            Value::List(principals.iter().map(principal_value).collect())
        }
        Procedure::RotatePrincipal => {
            let old_key = params.string("old_public_key")?;
            let email = match caller(invocation, roles) {
                Ok(email) => email,
                Err(error) => own_role_key(iam, invocation, roles, Some(&old_key))
                    .await
                    .ok_or(error)?,
            };
            let principal = iam
                .rotate_principal(
                    &email,
                    caller_pubkey(invocation),
                    &old_key,
                    &params.string("new_public_key")?,
                )
                .await?;
            principal_value(&principal)
        }
        Procedure::DeletePrincipal => {
            let public_key = params.optional_string("public_key")?;
            let device_id = params.optional_string("device_id")?;
            let which = match (&public_key, &device_id) {
                (Some(public_key), None) => PrincipalRef::PublicKey(public_key),
                (None, Some(device_id)) => PrincipalRef::DeviceId(device_id),
                _ => return Err(IamError::invalid("give either public_key or device_id")),
            };
            let email = match caller(invocation, roles) {
                Ok(email) => email,
                Err(error) => own_role_key(iam, invocation, roles, public_key.as_deref())
                    .await
                    .ok_or(error)?,
            };
            iam.remove_principal(&email, which).await?;
            return Ok(None);
        }
        Procedure::GrantPrincipal => {
            trusted(invocation, roles)?;
            let name = params.optional_string("name")?;
            let role = params.optional_string("role")?;
            if let Some(role) = &role
                && !roles.is_some_and(|roles| roles.key_roles.contains(role))
            {
                return Err(IamError::new(
                    USER_NOT_AUTHORIZED,
                    format!("Keys can't be granted the role '{role}'"),
                ));
            }
            let principal = iam
                .grant_principal(
                    &params.string("email")?,
                    &params.string("public_key")?,
                    name.as_deref(),
                    role.as_deref(),
                )
                .await?;
            principal_value(&principal)
        }
        Procedure::LookupPrincipal => {
            trusted(invocation, roles)?;
            let (account, principal) = iam.lookup_principal(&params.string("public_key")?).await?;
            let Value::Dict(mut fields) = principal_value(&principal) else {
                unreachable!("a principal is a dict")
            };
            fields.insert("account".into(), account_value(&account));
            Value::Dict(fields)
        }
        Procedure::CreateResource => {
            let resource = iam
                .create_resource(
                    &caller(invocation, roles)?,
                    &params.string("name")?,
                    &params.string("authid")?,
                    &params.string("public_key")?,
                )
                .await?;
            resource_value(&resource, Some(Role::Owner))
        }
        Procedure::ListResources => {
            let resources = iam
                .resources(&subject(invocation, roles, &params, |r| &r.resource_key_roles)?)
                .await?;
            let values = resources
                .iter()
                .map(|(resource, role)| resource_value(resource, Some(*role)));
            Value::List(values.collect())
        }
        Procedure::UpdateResource => {
            let name = params.optional_string("name")?;
            let public_key = params.optional_string("public_key")?;
            let resource = iam
                .update_resource(
                    &caller(invocation, roles)?,
                    params.uuid("id")?,
                    name.as_deref(),
                    public_key.as_deref(),
                )
                .await?;
            resource_value(&resource, Some(Role::Owner))
        }
        Procedure::DeleteResource => {
            iam.delete_resource(&caller(invocation, roles)?, params.uuid("id")?)
                .await?;
            return Ok(None);
        }
        Procedure::LookupResource => {
            trusted(invocation, roles)?;
            let authid = params.optional_string("authid")?;
            let which = match (params.optional_string("id")?, &authid) {
                (Some(id), None) => {
                    ResourceRef::Id(uuid::Uuid::parse_str(&id).map_err(|_| IamError::invalid("id must be a UUID"))?)
                }
                (None, Some(authid)) => ResourceRef::Authid(authid),
                _ => return Err(IamError::invalid("give either id or authid")),
            };
            resource_value(&iam.lookup_resource(which).await?, None)
        }
        Procedure::GetAccess => {
            let access = iam
                .my_access(
                    &subject(invocation, roles, &params, no_key_roles)?,
                    params.uuid("resource_id")?,
                )
                .await?;
            access_value(&access, None)
        }
        Procedure::ListAccess => {
            let accesses = iam
                .accesses(&caller(invocation, roles)?, params.uuid("resource_id")?)
                .await?;
            let values = accesses
                .iter()
                .map(|(access, account)| access_value(access, Some(account)));
            Value::List(values.collect())
        }
        Procedure::SetAccess => {
            let access_role = params.role()?;
            let access = iam
                .set_access(
                    &caller(invocation, roles)?,
                    params.uuid("resource_id")?,
                    &params.string("email")?,
                    access_role,
                )
                .await?;
            access_value(&access, None)
        }
        Procedure::RevokeAccess => {
            iam.revoke_access(
                &caller(invocation, roles)?,
                params.uuid("resource_id")?,
                &params.string("email")?,
            )
            .await?;
            return Ok(None);
        }
        Procedure::CreateInvite => {
            let invite = iam
                .invite(
                    &caller(invocation, roles)?,
                    params.uuid("resource_id")?,
                    &params.string("email")?,
                    params.role()?,
                    params.optional_u32("expires_in_hours")?,
                )
                .await?;
            invite_value(&invite, None, None)
        }
        Procedure::ReceivedInvites => {
            let invites = iam.invites_received(&caller(invocation, roles)?).await?;
            let values = invites
                .iter()
                .map(|(invite, resource, inviter)| invite_value(invite, Some(resource), Some(inviter)));
            Value::List(values.collect())
        }
        Procedure::SentInvites => {
            let invites = iam.invites_sent(&caller(invocation, roles)?).await?;
            let values = invites
                .iter()
                .map(|(invite, resource)| invite_value(invite, Some(resource), None));
            Value::List(values.collect())
        }
        Procedure::CancelInvite => {
            iam.cancel_invite(&caller(invocation, roles)?, params.uuid("id")?)
                .await?;
            return Ok(None);
        }
        Procedure::RespondInvite => {
            let access = iam
                .respond_invite(&caller(invocation, roles)?, params.uuid("id")?, params.bool("accept")?)
                .await?;
            return Ok(access.map(|access| access_value(&access, None)));
        }
    };
    Ok(Some(value))
}

fn reply(result: Result<Option<Value>, IamError>) -> RpcResult {
    match result {
        Ok(Some(value)) => RpcResult::arg(value),
        Ok(None) => RpcResult::default(),
        Err(error) => RpcResult {
            error: Some(WampError {
                uri: error.uri.into(),
                args: Some(vec![Value::Str(error.message)]),
                kwargs: None,
            }),
            ..Default::default()
        },
    }
}

pub fn account_value(account: &Account) -> Value {
    Value::Dict(HashMap::from([
        ("id".into(), Value::Str(account.id.to_string())),
        ("email".into(), Value::Str(account.email.clone())),
        ("name".into(), Value::Str(account.name.clone())),
        ("verified".into(), Value::Bool(account.is_verified())),
    ]))
}

pub fn resource_value(resource: &Resource, role: Option<Role>) -> Value {
    let mut fields = HashMap::from([
        ("id".into(), Value::Str(resource.id.to_string())),
        ("name".into(), Value::Str(resource.name.clone())),
        ("authid".into(), Value::Str(resource.authid.clone())),
        ("public_key".into(), Value::Str(resource.public_key.clone())),
        ("realm".into(), Value::Str(resource.realm.clone())),
        ("owner_id".into(), Value::Str(resource.owner_id.to_string())),
        ("created_at".into(), Value::Int(resource.created_at)),
    ]);
    if let Some(role) = role {
        fields.insert("role".into(), Value::Str(role.as_str().into()));
    }
    Value::Dict(fields)
}

pub fn access_value(access: &Access, account: Option<&Account>) -> Value {
    let mut fields = HashMap::from([
        ("resource_id".into(), Value::Str(access.resource_id.to_string())),
        ("account_id".into(), Value::Str(access.account_id.to_string())),
        ("role".into(), Value::Str(access.role.as_str().into())),
        ("created_at".into(), Value::Int(access.created_at)),
    ]);
    if let Some(account) = account {
        fields.insert("email".into(), Value::Str(account.email.clone()));
        fields.insert("name".into(), Value::Str(account.name.clone()));
    }
    Value::Dict(fields)
}

pub fn invite_value(invite: &Invite, resource: Option<&Resource>, inviter: Option<&Account>) -> Value {
    let mut fields = HashMap::from([
        ("id".into(), Value::Str(invite.id.to_string())),
        ("resource_id".into(), Value::Str(invite.resource_id.to_string())),
        ("email".into(), Value::Str(invite.email.clone())),
        ("role".into(), Value::Str(invite.role.as_str().into())),
        ("created_at".into(), Value::Int(invite.created_at)),
        ("expires_at".into(), Value::Int(invite.expires_at)),
    ]);
    if let Some(resource) = resource {
        fields.insert("resource_name".into(), Value::Str(resource.name.clone()));
    }
    if let Some(inviter) = inviter {
        fields.insert("inviter_email".into(), Value::Str(inviter.email.clone()));
        fields.insert("inviter_name".into(), Value::Str(inviter.name.clone()));
    }
    Value::Dict(fields)
}

pub fn principal_value(principal: &Principal) -> Value {
    let optional = |value: &Option<String>| value.clone().map_or(Value::Null, Value::Str);
    Value::Dict(HashMap::from([
        ("id".into(), Value::Str(principal.id.to_string())),
        ("public_key".into(), Value::Str(principal.public_key.clone())),
        ("device_id".into(), optional(&principal.device_id)),
        ("name".into(), optional(&principal.name)),
        ("created_at".into(), Value::Int(principal.created_at)),
        ("issued_at".into(), Value::Int(principal.issued_at)),
        ("role".into(), optional(&principal.role)),
        (
            "expires_at".into(),
            principal.expires_at.map_or(Value::Null, Value::Int),
        ),
    ]))
}

/// The login flow runs on a password session: it may only act on that account.
fn caller_as(invocation: &Invocation, roles: Option<&Roles>, email: &str) -> Result<String, IamError> {
    let password = roles.and_then(|roles| roles.password.as_deref());
    let caller = match password {
        Some(password) if has_role(invocation, password) => authid(invocation)?,
        _ => caller(invocation, roles)?,
    };
    if normalize_email(&caller).ok() != Some(normalize_email(email)?) {
        return Err(IamError::new(USER_NOT_AUTHORIZED, "Cannot act on another user's login"));
    }
    Ok(caller)
}

/// The key a cryptosign caller proved, as the router discloses it.
fn caller_pubkey(invocation: &Invocation) -> Option<&str> {
    match invocation.details.get("caller_pubkey") {
        Some(Value::Str(key)) => Some(key),
        _ => None,
    }
}

/// The caller's account when it signed in with `public_key`, a key with one of `key_roles`.
async fn own_role_key(
    iam: &Iam,
    invocation: &Invocation,
    roles: Option<&Roles>,
    public_key: Option<&str>,
) -> Option<String> {
    let public_key = normalize_public_key(public_key?).ok()?;
    if normalize_public_key(caller_pubkey(invocation)?).ok()? != public_key {
        return None;
    }
    let (account, principal) = iam.lookup_principal(&public_key).await.ok()?;
    let role = principal.role?;
    let granted = roles?.key_roles.contains(&role) && has_role(invocation, &role);
    (granted && authid(invocation).ok()? == account.email).then_some(account.email)
}

/// Only a trusted service may call it.
fn trusted(invocation: &Invocation, roles: Option<&Roles>) -> Result<(), IamError> {
    let service = roles.and_then(|roles| roles.service.as_deref());
    if !service.is_some_and(|service| has_role(invocation, service)) {
        return Err(IamError::new(
            USER_NOT_AUTHORIZED,
            "Only a trusted service may call this",
        ));
    }
    Ok(())
}

fn no_key_roles(_: &Roles) -> &[String] {
    &[]
}

/// The account a read is for: the caller's, or the one a trusted service names, or for a key
/// with one of the `key_roles` given, its own.
fn subject(
    invocation: &Invocation,
    roles: Option<&Roles>,
    params: &Params,
    key_roles: fn(&Roles) -> &[String],
) -> Result<String, IamError> {
    match params.optional_string("email")? {
        Some(email) => {
            trusted(invocation, roles)?;
            Ok(email)
        }
        None => caller(invocation, roles).or_else(|error| {
            let key_role = roles.is_some_and(|roles| key_roles(roles).iter().any(|role| has_role(invocation, role)));
            if key_role { authid(invocation) } else { Err(error) }
        }),
    }
}

fn caller(invocation: &Invocation, roles: Option<&Roles>) -> Result<String, IamError> {
    if let Some(roles) = roles
        && !has_role(invocation, &roles.account)
    {
        return Err(IamError::new(
            USER_NOT_AUTHORIZED,
            "caller is not signed in as an account",
        ));
    }
    authid(invocation)
}

fn has_role(invocation: &Invocation, role: &str) -> bool {
    invocation.details.get("caller_authrole") == Some(&Value::Str(role.into()))
}

fn authid(invocation: &Invocation) -> Result<String, IamError> {
    match invocation.details.get("caller_authid") {
        Some(Value::Str(authid)) if !authid.is_empty() => Ok(authid.clone()),
        _ => Err(IamError::new(USER_NOT_AUTHORIZED, "caller disclosure is required")),
    }
}

struct Params<'a> {
    invocation: &'a Invocation,
    names: &'static [&'static str],
}

impl Params<'_> {
    fn get(&self, name: &str) -> Option<&Value> {
        let position = self.names.iter().position(|candidate| *candidate == name);
        let present = |value: &&Value| !matches!(value, Value::Null);
        position
            .and_then(|index| self.invocation.args.get(index))
            .filter(present)
            .or_else(|| self.invocation.kwargs.get(name).filter(present))
    }

    fn optional_string(&self, name: &str) -> Result<Option<String>, IamError> {
        match self.get(name) {
            None => Ok(None),
            Some(Value::Str(value)) => Ok(Some(value.clone())),
            Some(_) => Err(IamError::invalid(format!("{name} must be a string"))),
        }
    }

    fn string(&self, name: &str) -> Result<String, IamError> {
        self.optional_string(name)?
            .ok_or_else(|| IamError::invalid(format!("{name} is required")))
    }

    fn role(&self) -> Result<Role, IamError> {
        let role = self.string("role")?;
        Role::parse(&role).ok_or_else(|| IamError::invalid("role must be admin or member"))
    }

    fn optional_u32(&self, name: &str) -> Result<Option<u32>, IamError> {
        let number = match self.get(name) {
            None => return Ok(None),
            Some(Value::Int(number)) => u32::try_from(*number).ok(),
            Some(Value::UInt(number)) => u32::try_from(*number).ok(),
            Some(_) => None,
        };
        number
            .map(Some)
            .ok_or_else(|| IamError::invalid(format!("{name} must be a whole number")))
    }

    fn bool(&self, name: &str) -> Result<bool, IamError> {
        match self.get(name) {
            Some(Value::Bool(value)) => Ok(*value),
            None => Err(IamError::invalid(format!("{name} is required"))),
            Some(_) => Err(IamError::invalid(format!("{name} must be true or false"))),
        }
    }

    fn uuid(&self, name: &str) -> Result<uuid::Uuid, IamError> {
        uuid::Uuid::parse_str(&self.string(name)?).map_err(|_| IamError::invalid(format!("{name} must be a UUID")))
    }
}

fn validate_prefix(prefix: &str) -> Result<(), Error> {
    if prefix.is_empty()
        || prefix
            .split('.')
            .any(|part| part.is_empty() || part.chars().any(char::is_whitespace))
    {
        return Err(Error::new(format!("URI prefix '{prefix}' is invalid")));
    }
    Ok(())
}
