//! Pool members request only their own assignment over the authenticated session.
use super::{
    config::{self, Result},
    controller::Record,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};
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

struct Member {
    node: u16,
    address: SocketAddr,
}

#[derive(Default)]
pub struct Pools {
    members: Mutex<HashMap<String, BTreeMap<String, Member>>>,
    pub files: HashMap<String, PathBuf>,
}

impl Pools {
    fn render(&self, name: &str, key: &str, record: &Record, args: &[Value]) -> Result<(String, u16)> {
        let mut doc: serde_json::Value = config::yaml(&record.config)?;
        let Some(cluster) = doc.get_mut("cluster") else {
            return Ok((record.config.clone(), 0));
        };
        let [_, Value::Str(address), Value::Str(slot)] = args else {
            return Err("missing cluster address".into());
        };
        let address: SocketAddr = address.parse()?;
        if address.ip().is_unspecified() || address.ip().is_multicast() || address.port() == 0 {
            return Err("invalid cluster address".into());
        }
        let requested = slot.parse::<u16>()?;
        let mut members = self.members.lock().unwrap();
        let pool = members.entry(name.into()).or_default();
        let used = |node| pool.values().any(|m| m.node == node);
        let node = if let Some(old) = pool.get(key) {
            old.node
        } else if requested != 0 {
            if requested > 1023 || used(requested) {
                return Err("node already allocated".into());
            }
            requested
        } else {
            (1..=1023).find(|n| !used(*n)).ok_or("cluster full")?
        };
        if pool.iter().any(|(id, m)| id != key && m.address == address) {
            return Err("duplicate cluster address".into());
        }
        pool.insert(key.into(), Member { node, address });
        // Each pair needs just one dialer. The link carries traffic both ways.
        let peers: Vec<_> = pool
            .values()
            .filter(|m| m.node > node)
            .map(|m| serde_json::json!({"node":m.node,"address":m.address}))
            .collect();
        drop(members);
        let cluster = cluster.as_object_mut().ok_or("expected cluster settings")?;
        cluster.insert("node".into(), node.into());
        cluster.insert("listen".into(), address.to_string().into());
        cluster.insert("name".into(), name.into());
        cluster.insert("peers".into(), peers.into());
        Ok((serde_json::to_string(&doc)?, node))
    }

    async fn assignment(&self, inv: Invocation) -> Result<Value> {
        let Some(Value::Str(caller)) = inv.details.get("caller_authid") else {
            return Err("missing identity".into());
        };
        let (name, key) = caller.split_once('.').ok_or("invalid identity")?;
        let path = self.files.get(name).ok_or("unknown pool")?;
        let record: Record = config::yaml(&tokio::fs::read_to_string(path).await?)?;
        if !(1..=1 << 53).contains(&record.revision) {
            return Err("invalid revision".into());
        }
        let (document, node) = self.render(name, key, &record, &inv.args)?;
        let tag = format!(
            "{}:{}:{}",
            record.revision,
            STANDARD.encode(Sha256::digest(&record.config)),
            STANDARD.encode(Sha256::digest(&document))
        );
        if inv.args.first() == Some(&Value::Str(tag.clone())) {
            return Ok(Value::Bool(true));
        }
        Ok(Value::List(vec![
            Value::Str(tag),
            Value::Str(node.to_string()),
            Value::Str(document),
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
