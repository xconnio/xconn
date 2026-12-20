//! Embedded WAMP dealer for authenticated agents and optional database administrators.
use super::{
    agent, cluster,
    config::{self, Result},
    listener::Listener,
    logging, store,
};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use wampproto::routing::MatchPolicy;
use xconn::{
    Codec, Router, Session, Value,
    router::{Action, Permission, RealmConfig},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: String,
    controller: Controller,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Controller {
    realm: String,
    listen: std::net::SocketAddr,
    tls: config::Tls,
    state_dir: Option<PathBuf>,
    database: Option<PathBuf>,
    #[serde(default)]
    administrators: HashMap<String, Administrator>,
    #[serde(default)]
    clusters: HashMap<String, Cluster>,
    #[serde(default)]
    routers: HashMap<String, Node>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Administrator {
    public_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    public_key: String,
    desired: Option<PathBuf>,
    cluster: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cluster {
    enrollment_token_file: Option<PathBuf>,
    desired: PathBuf,
}

impl Node {
    fn source(&self, clusters: &HashMap<String, Cluster>) -> Result<PathBuf> {
        match (&self.desired, &self.cluster) {
            (Some(path), None) => Ok(path.clone()),
            (None, Some(name)) => clusters
                .get(name)
                .map(|cluster| cluster.desired.clone())
                .ok_or_else(|| format!("unknown cluster {name}").into()),
            _ => Err("specify exactly one of desired or cluster for each router".into()),
        }
    }
}

/// A desired router document and its revision.
#[derive(PartialEq)]
pub(super) struct Record {
    pub revision: u64,
    pub config: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DesiredFile {
    revision: u64,
    config: serde_json::Map<String, serde_json::Value>,
}

impl Record {
    /// Read a desired file: a revision and the router document as a nested mapping.
    pub(super) fn parse(text: &str) -> Result<Self> {
        let file: DesiredFile = config::yaml(text)?;
        Ok(Self {
            revision: file.revision,
            config: serde_json::to_string(&file.config)?,
        })
    }
}

pub(super) async fn run(text: &str, base: &Path, serve: bool) -> Result<()> {
    let Document {
        version,
        controller: cfg,
    } = config::yaml(text)?;
    if version != "1"
        || cfg.realm.is_empty()
        || (cfg.database.is_none() && cfg.routers.is_empty() && cfg.clusters.is_empty())
    {
        return Err("expected controller version 1, a realm and a database or static inventory".into());
    }
    if cfg.clusters.keys().any(|name| !agent::valid_id(name)) {
        return Err("invalid cluster name".into());
    }
    let mut auth = cluster::Policy::default();
    let mut clusters = cluster::Clusters::new(base.join(cfg.state_dir.unwrap_or_else(|| "controller-state".into())));
    for (name, settings) in &cfg.clusters {
        if let Some(path) = &settings.enrollment_token_file {
            use sha2::{Digest, Sha256};
            let digest = Sha256::digest(cluster::token(base.join(path))?).into();
            if auth.tokens.read().unwrap().values().any(|old| old == &digest) {
                return Err("each cluster needs a unique enrollment token".into());
            }
            auth.tokens.write().unwrap().insert(name.clone(), digest);
            clusters.files.insert(name.clone(), base.join(&settings.desired));
        }
    }
    let mut keys = HashSet::new();
    let mut roles = HashMap::new();
    if let Some(database) = &cfg.database {
        if !cfg.routers.is_empty() || !cfg.clusters.is_empty() || cfg.administrators.is_empty() {
            return Err("database mode needs administrators and excludes static inventory".into());
        }
        for (id, Administrator { public_key: key }) in &cfg.administrators {
            if !agent::valid_id(id)
                || key.len() != 64
                || !key.bytes().all(|b| b.is_ascii_hexdigit())
                || !keys.insert(key.to_ascii_lowercase())
            {
                return Err("invalid administrator ID or repeated or invalid key".into());
            }
            auth.pinned
                .add_identity(&cfg.realm, id, store::ADMIN.into(), key.clone());
        }
        roles.insert(
            store::ADMIN.into(),
            vec![Permission::new(store::PREFIX, MatchPolicy::Prefix).allow([Action::Call])],
        );
        if database.as_os_str().is_empty() {
            return Err("missing database path".into());
        }
        if serve {
            clusters.store = Some(store::Store::open(&base.join(database), auth.tokens.clone()).await?);
        }
    } else if !cfg.administrators.is_empty() {
        return Err("administrators require database mode".into());
    }
    for (id, node) in &cfg.routers {
        let key = node.public_key.to_ascii_lowercase();
        if !agent::valid_id(id)
            || key.len() != 64
            || !key.bytes().all(|b| b.is_ascii_hexdigit())
            || !keys.insert(key.clone())
        {
            return Err(format!("invalid router ID or invalid or repeated public key for {id}").into());
        }
        let role = format!("agent_{id}");
        auth.pinned.add_identity(&cfg.realm, id, role.clone(), key);
        roles.insert(
            role,
            ["status", "get", "diff", "apply"]
                .map(|action| {
                    Permission::new(format!("io.xconn.router.{id}.config.{action}"), MatchPolicy::Exact)
                        .allow([Action::Register])
                })
                .to_vec(),
        );
    }
    roles.insert(
        cluster::MEMBER.into(),
        vec![
            Permission::new(cluster::ASSIGN, MatchPolicy::Exact).allow([Action::Call]),
            Permission::new(cluster::RELEASE, MatchPolicy::Exact).allow([Action::Call]),
        ],
    );
    roles.insert(
        "xconn.controller".into(),
        vec![
            Permission::new("io.xconn.router.", MatchPolicy::Prefix).allow([Action::Call]),
            Permission::new(store::PREFIX, MatchPolicy::Prefix).allow([Action::Register]),
        ],
    );
    for node in cfg.routers.values() {
        node.source(&cfg.clusters)?;
    }
    let tls = config::Tls {
        cert: base.join(cfg.tls.cert),
        key: base.join(cfg.tls.key),
    };
    if !serve {
        super::listener::tls_config(&tls)?;
        println!("Configuration valid");
        return Ok(());
    }
    let shutdown = super::shutdown_signal()?;
    let router = Router::new().with_keepalive(Duration::from_secs(10), Duration::from_secs(5))?;
    router.add_realm(
        &cfg.realm,
        RealmConfig {
            authentication: Arc::new(move || Box::new(auth.clone())),
            disclose_caller: true,
            roles,
            ..Default::default()
        },
    )?;
    let session = router
        .connect_own(&cfg.realm, "controller", "xconn.controller", Box::new(Codec::MsgPack))
        .await?;
    clusters.register(&session).await?;
    let transport = config::Transport {
        kind: "websocket".into(),
        listener: "tcp".into(),
        address: cfg.listen.to_string(),
        serializers: Some(vec!["msgpack".into()]),
        tls: Some(tls),
        path: None,
        cert_hash_address: None,
        yamux: false,
    };
    let listener = Listener::bind(router, &transport, None).await?;
    let mut workers = tokio::task::JoinSet::new();
    for (id, node) in cfg.routers {
        workers.spawn(reconcile(session.clone(), id, base.join(node.source(&cfg.clusters)?)));
    }
    tracing::info!(target: logging::LIFECYCLE, "Controller ready at {}",listener.endpoints(&transport).0);
    let result = tokio::select! {
        result = shutdown => result,
        _ = workers.join_next(), if !workers.is_empty() => Err("controller worker stopped".into()),
    };
    workers.shutdown().await;
    listener.stop();
    listener.finish(false).await;
    result
}

fn revision(value: &Value) -> Option<u64> {
    match value {
        Value::Int(n) => u64::try_from(*n).ok(),
        Value::UInt(n) => Some(*n),
        _ => None,
    }
}

async fn sync(session: &Session, prefix: &str, record: &Record, confirmed: bool) -> Result<()> {
    let status = session
        .call(&format!("{prefix}.status"))
        .option("timeout", 5000)
        .send()
        .await?;
    let Some(Value::Dict(fields)) = status.args.iter().flatten().next() else {
        return Err("agent unavailable".into());
    };
    let current = fields.get("revision").and_then(revision).ok_or("invalid status")?;
    if current > record.revision {
        return Err("desired revision is stale".into());
    }
    if confirmed && current == record.revision {
        return Ok(());
    }
    let reply = session
        .call(&format!("{prefix}.apply"))
        .option("timeout", 15000)
        .arg(Value::UInt(record.revision))
        .arg(record.config.clone())
        .send()
        .await?;
    if reply.args.iter().flatten().next().and_then(revision) != Some(record.revision) || reply.error.is_some() {
        return Err("agent rejected configuration".into());
    }
    Ok(())
}

async fn reconcile(session: Session, id: String, path: PathBuf) {
    let prefix = format!("io.xconn.router.{id}.config");
    let mut applied: Option<Record> = None;
    let mut previous = String::new();
    loop {
        let record = tokio::fs::read_to_string(&path)
            .await
            .ok()
            .and_then(|s| Record::parse(&s).ok())
            .filter(|r| (1..=1 << 53).contains(&r.revision));
        let state = if let Some(record) = record {
            let confirmed = applied.as_ref() == Some(&record);
            if applied
                .as_ref()
                .is_some_and(|old| !confirmed && old.revision >= record.revision)
            {
                "expected a higher revision".into()
            } else {
                match sync(&session, &prefix, &record, confirmed).await {
                    Ok(()) => {
                        let message = format!("applied revision {}", record.revision);
                        applied = Some(record);
                        message
                    }
                    Err(error) => error.to_string(),
                }
            }
        } else {
            "missing or invalid desired file".into()
        };
        if state != previous {
            tracing::info!(target: logging::LIFECYCLE, "Router {id} {state}");
            previous = state;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
