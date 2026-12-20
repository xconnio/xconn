//! Pool members request only their own assignment over the authenticated session.
use super::{
    config::{self, Result},
    controller::Record,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use wampproto::{
    authenticators::server::{AuthRequest, AuthResponse, ServerAuthenticator},
    messages::types::Error,
};
use xconn::{Invocation, Result as RpcResult, Session, Value};

pub const ASSIGN: &str = "io.xconn.controller.pool.assign";
pub const MEMBER: &str = "pool_member";

pub fn token(path: PathBuf) -> Result<String> {
    let token = std::fs::read_to_string(path)?.trim().to_owned();
    if token.len() < 32 {
        return Err("use an enrollment token of at least 32 characters".into());
    }
    Ok(token)
}

#[derive(Clone, Default)]
pub struct Policy {
    pub pinned: config::Authenticators,
    pub tokens: HashMap<String, [u8; 32]>,
}

impl ServerAuthenticator for Policy {
    fn methods(&self) -> Vec<String> {
        vec!["cryptosign".into()]
    }
    fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        let Some((pool, key)) = request.authid.split_once('.') else {
            return self.pinned.authenticate(request);
        };
        if request.method == "cryptosign"
            && request.public_key.as_deref() == Some(key)
            && let Some(Value::Str(token)) = request.extra.get("enrollment")
            && self.tokens.get(pool) == Some(&<[u8; 32]>::from(Sha256::digest(token)))
        {
            return Ok(AuthResponse::new(&request.authid, MEMBER));
        }
        Err(Error::new("authentication denied"))
    }
}

pub struct Pools {
    pub files: HashMap<String, PathBuf>,
}

impl Pools {
    async fn assignment(&self, inv: Invocation) -> Result<Value> {
        let Some(Value::Str(caller)) = inv.details.get("caller_authid") else {
            return Err("missing identity".into());
        };
        let (name, _key) = caller.split_once('.').ok_or("invalid identity")?;
        let path = self.files.get(name).ok_or("unknown pool")?;
        let record: Record = config::yaml(&tokio::fs::read_to_string(path).await?)?;
        if !(1..=1 << 53).contains(&record.revision) {
            return Err("invalid revision".into());
        }
        let tag = format!(
            "{}:{}",
            record.revision,
            STANDARD.encode(Sha256::digest(&record.config))
        );
        if inv.args.first() == Some(&Value::Str(tag.clone())) {
            return Ok(Value::Bool(true));
        }
        Ok(Value::List(vec![
            Value::Str(tag),
            Value::UInt(record.revision),
            Value::Str(record.config),
        ]))
    }

    pub async fn register(self, session: &Session) -> Result<()> {
        let pools = Arc::new(self);
        let registration = session
            .register(ASSIGN, move |inv| {
                let pools = pools.clone();
                async move {
                    match pools.assignment(inv).await {
                        Ok(value) => RpcResult::arg(value),
                        Err(_) => RpcResult::error("io.xconn.error.pool_unavailable"),
                    }
                }
            })
            .send()
            .await?;
        if let Some(err) = registration.error {
            return Err(err.uri.into());
        }
        Ok(())
    }
}
