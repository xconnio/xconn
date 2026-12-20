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
    Codec, Invocation, Result as RpcResult, Session, Value,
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
    controller: Settings,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    url: String,
    realm: String,
    key: PathBuf,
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
    pub fn parse(text: &str, base: &Path) -> Result<Option<Self>> {
        let keys: HashMap<String, serde::de::IgnoredAny> = config::yaml(text)?;
        if !keys.contains_key("controller") {
            return Ok(None);
        }
        let file: Bootstrap = config::yaml(text)?;
        let settings = file.controller;
        if file.version != "1" || settings.realm.is_empty() {
            return Err("invalid controller bootstrap version or realm".into());
        }
        let url = url::Url::parse(&settings.url)?;
        if url.scheme() != "wss" || !url.username().is_empty() || url.password().is_some() {
            return Err("controller requires a wss URL without credentials".into());
        }
        let trust = Trust::controller(settings.ca_cert.as_ref().map(|path| base.join(path)))?;
        let key = std::fs::read_to_string(base.join(&settings.key))?;
        let id = if let Some(id) = &settings.id {
            id.clone()
        } else {
            let auth = CryptoSignAuthenticator::try_new("", key.trim(), HashMap::new())?;
            let Some(Value::Str(pubkey)) = auth.auth_extra().remove("pubkey") else {
                return Err("missing public key".into());
            };
            pubkey
        };
        if !valid_id(&id) {
            return Err("invalid controller router ID".into());
        }
        let auth = CryptoSignAuthenticator::try_new(&id, key.trim(), HashMap::new())?;
        Ok(Some(Self {
            settings,
            id,
            auth,
            trust,
        }))
    }

    pub async fn run(self, base: &Path, shutdown: impl Future<Output = Result<()>>) -> Result<()> {
        let control = control(None);
        let reconnect = async {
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
                            && register(&session, &prefix, &control, base, true).await.is_ok()
                        {
                            tracing::info!(target: logging::LIFECYCLE, "Router agent registered as {}", self.id);
                            delay = Duration::from_millis(250);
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
    for action in ["status", "get", "diff", "apply"] {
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
                    match handle(&control, &root, action, inv).await {
                        Ok(value) => RpcResult::arg(value),
                        Err(_) => RpcResult::error("io.xconn.error.config_rejected"),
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

async fn handle(control: &Control, base: &Path, action: &str, inv: Invocation) -> Result<Value> {
    let mut guard = control.lock().await;
    if matches!(action, "status" | "get") {
        return Ok(match guard.as_ref() {
            Some(runtime) => runtime.status(),
            None => Value::Dict(HashMap::from([("revision".into(), Value::Int(0))])),
        });
    }
    let [version, Value::Str(text)] = inv.args.as_slice() else {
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
