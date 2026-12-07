use crate::error::{IamError, USER_NOT_AUTHORIZED};
use crate::iam::Iam;
use crate::model::Account;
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
}

impl Procedure {
    const ALL: [Self; 8] = [
        Self::Create,
        Self::Get,
        Self::Update,
        Self::Delete,
        Self::Verify,
        Self::ResendVerification,
        Self::ForgotPassword,
        Self::ResetPassword,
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
        }
    }

    /// Arguments in positional order; each can also be passed as a keyword.
    fn params(self) -> &'static [&'static str] {
        match self {
            Self::Create => &["email", "name", "password"],
            Self::Update => &["name", "password"],
            Self::Verify => &["email", "code"],
            Self::ResendVerification | Self::ForgotPassword => &["email"],
            Self::ResetPassword => &["email", "password", "code"],
            Self::Get | Self::Delete => &[],
        }
    }
}

/// Serves an [`Iam`] as WAMP procedures. The hosting realm must disclose callers;
/// who may call which procedure is left to the realm's permissions.
pub struct IamService {
    session: Session,
    registrations: AsyncMutex<Vec<i64>>,
    executor: tokio::runtime::Handle,
}

impl IamService {
    /// Registers under `prefix`, or [`DEFAULT_PREFIX`] if None. Override it only to
    /// run more than one service on a realm.
    pub async fn start(session: Session, iam: Arc<Iam>, prefix: Option<&str>) -> Result<Self, Error> {
        let prefix = prefix.unwrap_or(DEFAULT_PREFIX);
        validate_prefix(prefix)?;
        let service = Self {
            session: session.clone(),
            registrations: AsyncMutex::new(Vec::new()),
            executor: tokio::runtime::Handle::current(),
        };
        for procedure in Procedure::ALL {
            let iam = iam.clone();
            let uri = format!("{prefix}.{}", procedure.suffix());
            let registered = session
                .register(&uri, move |invocation| {
                    let iam = iam.clone();
                    async move { reply(handle(&iam, procedure, &invocation).await) }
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

async fn handle(iam: &Iam, procedure: Procedure, invocation: &Invocation) -> Result<Option<Value>, IamError> {
    let params = Params {
        invocation,
        names: procedure.params(),
    };
    let account = match procedure {
        Procedure::Create => {
            let password = params.optional_string("password")?;
            iam.create_account(&params.string("email")?, &params.string("name")?, password)
                .await?
        }
        Procedure::Get => iam.account(&caller(invocation)?).await?,
        Procedure::Update => {
            let name = params.optional_string("name")?;
            let password = params.optional_string("password")?;
            iam.update_account(&caller(invocation)?, name.as_deref(), password)
                .await?
        }
        Procedure::Delete => {
            iam.delete_account(&caller(invocation)?).await?;
            return Ok(None);
        }
        Procedure::Verify => {
            iam.verify_account(&params.string("email")?, &params.string("code")?)
                .await?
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
    };
    Ok(Some(account_value(&account)))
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

fn caller(invocation: &Invocation) -> Result<String, IamError> {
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
