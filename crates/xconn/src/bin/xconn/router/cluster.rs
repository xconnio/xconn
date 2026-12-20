//! Cluster members request only their own assignment over the authenticated session.
use super::{
    config::{self, Result},
    controller::Record,
    store::Store,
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

pub const ASSIGN: &str = "io.xconn.controller.cluster.assign";
pub const RELEASE: &str = "io.xconn.controller.cluster.release";
pub const MEMBER: &str = "xconn.cluster.member";

pub fn token(path: PathBuf) -> Result<String> {
    let token = std::fs::read_to_string(&path)
        .map_err(|e| format!("cannot read enrollment token {}: {e}", path.display()))?
        .trim()
        .to_owned();
    if token.len() < 32 {
        return Err("use an enrollment token of at least 32 characters".into());
    }
    Ok(token)
}

pub type Tokens = Arc<std::sync::RwLock<HashMap<String, [u8; 32]>>>;

#[derive(Clone, Default)]
pub struct Policy {
    pub pinned: config::Authenticators,
    pub tokens: Tokens,
}

impl ServerAuthenticator for Policy {
    fn methods(&self) -> Vec<String> {
        vec!["cryptosign".into()]
    }
    fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        let Some((cluster, key)) = request.authid.split_once('.') else {
            return self.pinned.authenticate(request);
        };
        if request.method == "cryptosign"
            && request.public_key.as_deref() == Some(key)
            && let Some(Value::Str(token)) = request.extra.get("enrollment")
            && self.tokens.read().unwrap().get(cluster) == Some(&<[u8; 32]>::from(Sha256::digest(token)))
        {
            return Ok(AuthResponse::new(&request.authid, MEMBER));
        }
        Err(Error::new("authentication denied"))
    }
}

/// The keyword arguments of an assignment request.
struct Request<'a> {
    /// The tag of the last assignment this member applied, or empty.
    applied: &'a str,
    /// The member's cluster address, or empty when it has none.
    address: &'a str,
    /// The node ID the member holds, or 0.
    node: u16,
    /// Node IDs this member has open links to.
    connected: std::collections::HashSet<u16>,
}

impl<'a> Request<'a> {
    fn parse(kwargs: &'a HashMap<String, Value>) -> Result<Self> {
        let text = |key: &str| match kwargs.get(key) {
            Some(Value::Str(value)) => Ok(value.as_str()),
            _ => Err(format!("missing {key}")),
        };
        let node = |value: &Value| match value {
            Value::Int(n) => u16::try_from(*n).ok(),
            Value::UInt(n) => u16::try_from(*n).ok(),
            _ => None,
        };
        let Some(Value::List(connected)) = kwargs.get("connected") else {
            return Err("missing connected".into());
        };
        Ok(Self {
            applied: text("applied")?,
            address: text("address")?,
            node: kwargs.get("node").and_then(node).ok_or("missing node")?,
            connected: connected.iter().filter_map(node).collect(),
        })
    }
}

const LEASE: std::time::Duration = std::time::Duration::from_secs(10);

struct Member {
    seen: Option<std::time::Instant>,
    applied: String,
    node: u16,
    address: Option<SocketAddr>,
}

impl Member {
    fn live(&self) -> bool {
        self.seen.is_some_and(|t| t.elapsed() < LEASE)
    }
}

#[derive(Default)]
pub struct Clusters {
    state: PathBuf,
    pub store: Option<Store>,
    members: Mutex<HashMap<String, BTreeMap<String, Member>>>,
    pub files: HashMap<String, PathBuf>,
}

impl Clusters {
    pub fn new(state: PathBuf) -> Self {
        Self {
            state,
            ..Self::default()
        }
    }

    // A missed heartbeat is not proof that the router process has stopped.
    // Keep one reservation per node until its owner explicitly releases it.
    fn load(&self, name: &str) -> Result<BTreeMap<String, Member>> {
        let mut members = BTreeMap::new();
        let dir = self.state.join(name);
        std::fs::create_dir_all(&dir)?;
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().and_then(|v| v.to_str()) != Some("json") {
                continue;
            }
            let node = path
                .file_stem()
                .and_then(|v| v.to_str())
                .ok_or("invalid reservation")?
                .parse::<u16>()?;
            let (key, address): (String, SocketAddr) = serde_json::from_slice(&std::fs::read(path)?)?;
            if !(1..=1023).contains(&node)
                || members
                    .insert(
                        key,
                        Member {
                            seen: None,
                            applied: String::new(),
                            node,
                            address: Some(address),
                        },
                    )
                    .is_some()
            {
                return Err("invalid node reservation".into());
            }
        }
        Ok(members)
    }

    fn reserve(&self, name: &str, key: &str, node: u16, address: SocketAddr) -> Result<()> {
        use std::io::Write;
        let dir = self.state.join(name);
        std::fs::create_dir_all(&dir)?;
        let tmp = dir.join(format!("{node}-{}.tmp", wampproto::idgen::generate_session_id()?));
        let mut file = std::fs::File::create_new(&tmp)?;
        file.write_all(&serde_json::to_vec(&(key, address))?)?;
        file.sync_all()?;
        drop(file);
        // A single controller owns this directory. Publish only complete files.
        let path = dir.join(format!("{node}.json"));
        if path.try_exists()? {
            return Err("node ID is reserved".into());
        }
        std::fs::rename(tmp, path)?;
        #[cfg(unix)]
        std::fs::File::open(dir)?.sync_all()?;
        Ok(())
    }

    fn release(&self, name: &str, key: &str) -> Result<()> {
        let mut members = self.members.lock().unwrap();
        if let Some(cluster) = members.get_mut(name)
            && let Some(member) = cluster.get(key)
        {
            if member.node != 0 {
                std::fs::remove_file(self.state.join(name).join(format!("{}.json", member.node)))?;
            }
            cluster.remove(key);
        }
        Ok(())
    }

    fn render(&self, name: &str, key: &str, record: &Record, request: &Request) -> Result<(String, u16)> {
        let mut doc: serde_json::Value = config::yaml(&record.config)?;
        let Request {
            applied,
            address,
            node: requested,
            connected,
        } = request;
        let requested = *requested;
        if applied.len() > 128 {
            return Err("invalid tag".into());
        }
        let address = if let Some(cluster) = doc.get("cluster") {
            if !cluster.is_object() {
                return Err("expected cluster settings".into());
            }
            let addr: SocketAddr = address.parse()?;
            if addr.ip().is_unspecified() || addr.ip().is_multicast() || addr.port() == 0 {
                return Err("invalid cluster address".into());
            }
            Some(addr)
        } else {
            None
        };
        let mut members = self.members.lock().unwrap();
        if !members.contains_key(name) {
            let initial = if address.is_some() || self.state.join(name).try_exists()? {
                self.load(name)?
            } else {
                BTreeMap::new()
            };
            members.insert(name.into(), initial);
        }
        let cluster = members.entry(name.into()).or_default();
        cluster.retain(|_, member| member.node != 0 || member.live());
        let used = |node| cluster.values().any(|m| m.node == node);
        let node = if let Some(old) = cluster.get(key) {
            if old.address != address || (requested != 0 && requested != old.node) {
                return Err("identity changed cluster settings".into());
            }
            old.node
        } else if address.is_none() {
            0
        } else if requested != 0 {
            if requested > 1023 || used(requested) {
                return Err("node already allocated".into());
            }
            requested
        } else {
            // Spread new allocations across the ID space during controller recovery.
            let start = u16::from_str_radix(key.get(..4).ok_or("invalid identity")?, 16)? % 1023;
            (0..1023)
                .map(|offset| 1 + (start + offset) % 1023)
                .find(|n| !used(*n))
                .ok_or("cluster full")?
        };
        if address.is_some()
            && cluster
                .iter()
                .any(|(id, m)| id != key && m.live() && m.address == address)
        {
            return Err("duplicate cluster address".into());
        }
        if let Some(addr) = address
            && !cluster.contains_key(key)
        {
            self.reserve(name, key, node, addr)?;
        }
        cluster.insert(
            key.into(),
            Member {
                node,
                address,
                seen: Some(std::time::Instant::now()),
                applied: (*applied).to_owned(),
            },
        );
        let Some(settings) = doc.get_mut("cluster") else {
            return Ok((record.config.clone(), 0));
        };
        // Each pair needs just one dialer. The link carries traffic both ways.
        // During controller recovery peers may still be serving traffic before
        // their next heartbeat. Preserve only links the requesting router owns.
        let peers: Vec<_> = cluster
            .values()
            .filter(|m| m.node > node && ((m.live() && !m.applied.is_empty()) || connected.contains(&m.node)))
            .map(|m| serde_json::json!({"node":m.node,"address":m.address}))
            .collect();
        drop(members);
        let cluster = settings.as_object_mut().ok_or("expected cluster settings")?;
        cluster.insert("node".into(), node.into());
        cluster.insert("listen".into(), address.ok_or("missing address")?.to_string().into());
        cluster.insert("name".into(), name.into());
        cluster.insert("peers".into(), peers.into());
        Ok((serde_json::to_string(&doc)?, node))
    }

    async fn assignment(&self, inv: Invocation) -> Result<Value> {
        let Some(Value::Str(caller)) = inv.details.get("caller_authid") else {
            return Err("missing identity".into());
        };
        let (name, key) = caller.split_once('.').ok_or("invalid identity")?;
        if !matches!(inv.details.get("caller_authrole"),Some(Value::Str(role)) if role==MEMBER) {
            return Err("permission denied".into());
        }
        let record: Record = if let Some(store) = &self.store {
            store.desired(name).await?
        } else {
            let path = self.files.get(name).ok_or("unknown cluster")?;
            Record::parse(&tokio::fs::read_to_string(path).await?)?
        };
        if !(1..=1 << 53).contains(&record.revision) {
            return Err("invalid revision".into());
        }
        let request = Request::parse(&inv.kwargs)?;
        let (document, node) = self.render(name, key, &record, &request)?;
        let tag = format!(
            "{}:{}:{}",
            record.revision,
            STANDARD.encode(Sha256::digest(&record.config)),
            STANDARD.encode(Sha256::digest(&document))
        );
        let changed = request.applied != tag;
        let mut reply = HashMap::from([("tag".into(), Value::Str(tag))]);
        if changed {
            reply.insert("node".into(), Value::UInt(node.into()));
            reply.insert("config".into(), Value::Str(document));
        }
        Ok(Value::Dict(reply))
    }

    pub fn status(&self, name: &str) -> Value {
        let members = self.members.lock().unwrap();
        let live = members.get(name).into_iter().flatten().filter(|(_, m)| m.live());
        Value::List(
            live.map(|(key, m)| {
                Value::Dict(HashMap::from([
                    ("id".into(), Value::Str(key.clone())),
                    ("node".into(), Value::UInt(m.node.into())),
                    (
                        "address".into(),
                        m.address.map_or(Value::Null, |a| Value::Str(a.to_string())),
                    ),
                    (
                        "applied".into(),
                        Value::UInt(m.applied.split(':').next().and_then(|v| v.parse().ok()).unwrap_or(0)),
                    ),
                ]))
            })
            .collect(),
        )
    }

    pub async fn register(self, session: &Session) -> Result<()> {
        let clusters = Arc::new(self);
        let state = clusters.clone();
        let release = session
            .register(RELEASE, move |inv| {
                let state = state.clone();
                async move {
                    if matches!(inv.details.get("caller_authrole"),Some(Value::Str(role)) if role==MEMBER)
                        && let Some(Value::Str(id)) = inv.details.get("caller_authid")
                        && let Some((name, key)) = id.split_once('.')
                        && state.release(name, key).is_ok()
                    {
                        return RpcResult::arg(Value::Bool(true));
                    }
                    RpcResult::error("io.xconn.error.cluster_unavailable")
                }
            })
            .send()
            .await?;
        if let Some(error) = release.error {
            return Err(error.uri.into());
        }
        if clusters.store.is_some() {
            Store::register(&clusters, session).await?;
        }
        let registration = session
            .register(ASSIGN, move |inv| {
                let clusters = clusters.clone();
                async move {
                    match clusters.assignment(inv).await {
                        Ok(value) => RpcResult::arg(value),
                        Err(_) => RpcResult::error("io.xconn.error.cluster_unavailable"),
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_live_provisioned_replicas_are_advertised() {
        let dir = std::env::temp_dir().join(format!(
            "xconn-slots-{}",
            wampproto::idgen::generate_session_id().unwrap()
        ));
        let clusters = Clusters::new(dir.clone());
        let record = Record {
            revision: 1,
            config: "cluster: {secret_file: key}".into(),
        };
        let request = |address: &'static str, node: u16, applied: &'static str, connected: &[u16]| Request {
            applied,
            address,
            node,
            connected: connected.iter().copied().collect(),
        };
        let render = |key: &str, port: u16, node: u16, tag: &'static str| {
            let address = format!("127.0.0.1:{port}").leak();
            clusters.render("workers", key, &record, &request(address, node, tag, &[]))
        };
        let count = || {
            let (json, _) = render("aaaa", 8001, 1, "applied").unwrap();
            serde_json::from_str::<serde_json::Value>(&json).unwrap()["cluster"]["peers"]
                .as_array()
                .unwrap()
                .len()
        };
        assert_eq!(count(), 0);
        render("bbbb", 8002, 2, "").unwrap();
        assert_eq!(count(), 0);
        render("bbbb", 8002, 2, "applied").unwrap();
        assert_eq!(count(), 1);
        assert!(render("cccc", 8003, 2, "").is_err());
        assert!(render("cccc", 8002, 3, "").is_err());
        clusters
            .members
            .lock()
            .unwrap()
            .get_mut("workers")
            .unwrap()
            .get_mut("bbbb")
            .unwrap()
            .seen = None;
        assert_eq!(count(), 0);
        assert!(render("cccc", 8002, 2, "").is_err());
        let restarted = Clusters::new(dir.clone());
        let (json, _) = restarted
            .render(
                "workers",
                "aaaa",
                &record,
                &request("127.0.0.1:8001", 1, "applied", &[2]),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap()["cluster"]["peers"][0]["node"],
            2
        );
        let moved = || request("127.0.0.1:8002", 2, "applied", &[2]);
        assert!(restarted.render("workers", "cccc", &record, &moved()).is_err());
        restarted.release("workers", "bbbb").unwrap();
        assert!(restarted.render("workers", "cccc", &record, &moved()).is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
