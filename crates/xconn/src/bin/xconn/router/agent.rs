//! A managed router owns its application runtime independently of the control session.
use super::{
    config::{self, Result},
    desired::Desired,
    logging,
    runtime::Runtime,
};
use crate::client::transport::Trust;
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;
use xconn::{
    Codec, Result as RpcResult, Session, Value,
    wampproto::authenticators::{authenticator::ClientAuthenticator, cryptosign::CryptoSignAuthenticator},
};

pub(super) type Control = Arc<Mutex<Option<Runtime>>>;
pub(super) fn control(initial: Option<Runtime>) -> Control {
    Arc::new(Mutex::new(initial))
}
pub(super) async fn stop(control: Control) {
    if let Some(runtime) = control.lock().await.take() {
        runtime.shutdown().await;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bootstrap {
    version: String,
    agent: Settings,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    url: String,
    realm: String,
    key: Option<PathBuf>,
    cluster: Option<String>,
    cluster_address: Option<std::net::SocketAddr>,
    enrollment_token_file: Option<PathBuf>,
    ca_cert: Option<PathBuf>,
    id: Option<String>,
}

pub(super) struct Agent {
    settings: Settings,
    id: String,
    auth: CryptoSignAuthenticator,
    trust: Trust,
}

pub(super) fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

impl Agent {
    pub fn parse(text: &str, base: &Path) -> Result<Self> {
        let file: Bootstrap = config::yaml(text)?;
        let settings = file.agent;
        if file.version != "1" || settings.realm.is_empty() {
            return Err("invalid controller bootstrap version or realm".into());
        }
        let url = url::Url::parse(&settings.url)?;
        if url.scheme() != "wss" || !url.username().is_empty() || url.password().is_some() {
            return Err("controller requires a wss URL without credentials".into());
        }
        let trust = Trust::controller(settings.ca_cert.as_ref().map(|path| base.join(path)))?;
        let mut extra = HashMap::new();
        let (id, key) = match (&settings.cluster, &settings.enrollment_token_file, &settings.key) {
            (Some(cluster), Some(file), None) if valid_id(cluster) && settings.id.is_none() => {
                let (public, key) = wampproto::authenticators::cryptosign::generate_cryptosign_keypair()?;
                extra.insert("enrollment".into(), Value::Str(super::cluster::token(base.join(file))?));
                (format!("{cluster}.{public}"), key)
            }
            (None, None, Some(path)) => {
                let path = base.join(path);
                let key = std::fs::read_to_string(&path)
                    .map_err(|e| format!("cannot read private key {}: {e}", path.display()))?;
                let id = if let Some(id) = &settings.id {
                    id.clone()
                } else {
                    let auth = CryptoSignAuthenticator::try_new("", key.trim(), HashMap::new())?;
                    let Some(Value::Str(key)) = auth.auth_extra().remove("pubkey") else {
                        return Err("missing public key".into());
                    };
                    key
                };
                if !valid_id(&id) {
                    return Err("invalid controller router ID".into());
                }
                (id, key)
            }
            _ => return Err("provide a key or a cluster and enrollment_token_file".into()),
        };
        let auth = CryptoSignAuthenticator::try_new(&id, key.trim(), extra)?;
        Ok(Self {
            settings,
            id,
            auth,
            trust,
        })
    }

    pub async fn run(self, base: &Path, shutdown: impl Future<Output = Result<()>>) -> Result<()> {
        let control = control(None);
        let mut enrolled = None;
        let reconnect = async {
            let mut assignment = Assignment::default();
            let address = self
                .settings
                .cluster_address
                .map(|addr| addr.to_string())
                .or_else(|| std::env::var("XCONN_CLUSTER_ADDRESS").ok())
                .unwrap_or_default();
            let mut delay = Duration::from_millis(250);
            loop {
                let connected = self
                    .trust
                    .connect(
                        &self.settings.url,
                        &self.settings.realm,
                        Box::new(Codec::MsgPack),
                        Box::new(self.auth.clone()),
                    )
                    .await;
                match connected {
                    Ok(session) => {
                        let prefix = format!("io.xconn.router.{}", self.id);
                        if session.details().authid() == self.id
                            && session.details().auth_method() == "cryptosign"
                            && (self.settings.cluster.is_some()
                                || register(&session, &prefix, &control, base, true).await.is_ok())
                        {
                            tracing::info!(target: logging::LIFECYCLE, "Router agent registered as {}", self.id);
                            delay = Duration::from_millis(250);
                            if self.settings.cluster.is_some() {
                                enrolled = Some(session.clone());
                                follow(&session, &control, base, &address, &mut assignment).await;
                                let _ = session.close().await;
                            } else {
                                loop {
                                    tokio::select! {
                                        _ = session.wait_disconnect() => break,
                                        _ = tokio::time::sleep(Duration::from_secs(15)) => {
                                            if session.ping(Duration::from_secs(5)).await.is_err() {
                                                let _ = session.close().await;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        } else {
                            tracing::warn!(target: logging::LIFECYCLE, "Controller authentication or registration failed");
                            let _ = session.close().await;
                        }
                    }
                    Err(err) => tracing::warn!(target: logging::LIFECYCLE, "Controller connection failed: {err}"),
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(15));
            }
        };
        let result = tokio::select! {
            result = shutdown => result,
            _ = reconnect => unreachable!(),
        };
        stop(control).await;
        // Release ownership only once all listeners and cluster links have stopped.
        if let Some(session) = enrolled {
            let _ = tokio::time::timeout(Duration::from_secs(3), session.call(super::cluster::RELEASE).send()).await;
        }
        result
    }
}

pub(super) async fn register(
    session: &Session,
    prefix: &str,
    control: &Control,
    base: &Path,
    managed: bool,
) -> Result<()> {
    for action in ["status", "diff", "apply"] {
        let state = Arc::downgrade(control);
        let root = base.to_path_buf();
        let uri = format!("{prefix}.config.{action}");
        let reply = session
            .register(&uri, move |inv| {
                let state = state.clone();
                let root = root.clone();
                async move {
                    let role = inv.details.get("caller_authrole");
                    if managed && !matches!(role, Some(Value::Str(role)) if role == "xconn.controller") {
                        return RpcResult::error("wamp.error.authorization_failed");
                    }
                    let Some(control) = state.upgrade() else {
                        return RpcResult::error("wamp.error.unavailable");
                    };
                    match handle(&control, &root, action, &inv.args).await {
                        Ok(value) => RpcResult::arg(value),
                        Err(error) => config::reject("io.xconn.error.config_rejected", error),
                    }
                }
            })
            .send()
            .await?;
        if let Some(error) = reply.error {
            return Err(error.uri.into());
        }
    }
    Ok(())
}

async fn handle(control: &Control, base: &Path, action: &str, args: &[Value]) -> Result<Value> {
    let mut guard = control.lock().await;
    if action == "status" {
        return Ok(match guard.as_ref() {
            Some(runtime) => runtime.status(),
            None => Value::Dict(HashMap::from([("revision".into(), Value::UInt(0))])),
        });
    }
    let [version, Value::Str(text)] = args else {
        return Err("expected revision and configuration".into());
    };
    let revision = match version {
        Value::Int(n) if *n > 0 => *n as u64,
        Value::UInt(n) if *n > 0 => *n,
        _ => return Err("invalid revision".into()),
    };
    if revision > 1 << 53 {
        return Err("revision out of range".into());
    }
    let mut desired = Desired::parse(text, base, revision)?;
    if action == "diff" {
        let listeners = guard
            .as_ref()
            .is_none_or(|r| r.snapshot.listeners != desired.snapshot.listeners);
        let peers = guard.as_ref().map_or(desired.config.cluster.is_some(), |r| {
            r.snapshot.peers != desired.snapshot.peers
        });
        let (install, remove) = if let Some(runtime) = guard.as_ref() {
            let change = runtime.snapshot.diff(&desired.snapshot)?;
            (change.install, change.remove)
        } else {
            (
                desired.config.realm_configs()?.0.into_keys().collect(),
                Default::default(),
            )
        };
        if let Some(settings) = desired.config.cluster.take() {
            settings.validate()?;
        }
        let names = |set: std::collections::HashSet<String>| Value::List(set.into_iter().map(Value::Str).collect());
        return Ok(Value::Dict(HashMap::from([
            ("install".into(), names(install)),
            ("remove".into(), names(remove)),
            ("listeners_changed".into(), Value::Bool(listeners)),
            ("peers_changed".into(), Value::Bool(peers)),
        ])));
    }
    if let Some(runtime) = guard.as_mut() {
        runtime.apply(desired).await?;
    } else {
        let (runtime, _) = Runtime::start(&mut desired).await?;
        *guard = Some(runtime);
    }
    tracing::info!(target: logging::LIFECYCLE, "Applied router revision {revision}");
    Ok(Value::UInt(revision))
}

#[derive(Default)]
struct Assignment {
    tag: String,
    node: u16,
    revision: u64,
}

impl Assignment {
    async fn apply(&mut self, control: &Control, base: &Path, reply: &HashMap<String, Value>) -> Result<()> {
        let (Some(Value::Str(tag)), Some(node), Some(Value::Str(document))) =
            (reply.get("tag"), reply.get("node"), reply.get("config"))
        else {
            return Err("invalid assignment".into());
        };
        let node = match node {
            Value::Int(n) => u16::try_from(*n)?,
            Value::UInt(n) => u16::try_from(*n)?,
            _ => return Err("invalid node".into()),
        };
        let version = |tag: &str| -> Result<u64> { Ok(tag.split(':').next().ok_or("missing revision")?.parse()?) };
        let source = version(tag)?;
        if !self.tag.is_empty() {
            let old = version(&self.tag)?;
            if old > source
                || (old == source && self.tag.rsplit_once(':').map(|p| p.0) != tag.rsplit_once(':').map(|p| p.0))
            {
                return Err("stale or conflicting cluster revision".into());
            }
        }
        // A topology change can occur without an operator editing the cluster.
        let revision = source.max(self.revision + 1);
        handle(
            control,
            base,
            "apply",
            &[Value::UInt(revision), Value::Str(document.clone())],
        )
        .await?;
        self.revision = revision;
        self.node = node;
        self.tag.clone_from(tag);
        Ok(())
    }
}

async fn follow(session: &Session, control: &Control, base: &Path, address: &str, assignment: &mut Assignment) {
    loop {
        let connected = control
            .lock()
            .await
            .as_ref()
            .map(Runtime::connected_peers)
            .unwrap_or_default();
        let Ok(reply) = session
            .call(super::cluster::ASSIGN)
            .kwarg("applied", assignment.tag.clone())
            .kwarg("address", address.to_string())
            .kwarg("node", Value::UInt(assignment.node.into()))
            .kwarg("connected", Value::List(connected))
            .option("timeout", 5000)
            .send()
            .await
        else {
            return;
        };
        match reply.args.as_deref() {
            Some([Value::Dict(reply)]) if !reply.contains_key("config") => {}
            Some([Value::Dict(reply)]) => {
                if assignment.apply(control, base, reply).await.is_err() {
                    tracing::warn!(target: logging::LIFECYCLE, "Cluster assignment rejected");
                }
            }
            _ => {
                tracing::warn!(target: logging::LIFECYCLE, "Cluster unavailable");
                return;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
