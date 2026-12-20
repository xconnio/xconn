//! The controller is an embedded WAMP dealer and one local caller. Only agents
//! authenticate over the network. Operators provision by atomic file replacement.
use super::{
    agent,
    config::{self, Result},
    listener::Listener,
    logging, pool,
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
struct Controller {
    version: String,
    realm: String,
    listen: std::net::SocketAddr,
    tls: config::Tls,
    #[serde(default)]
    pools: HashMap<String, Pool>,
    #[serde(default)]
    routers: HashMap<String, Node>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    public_key: String,
    desired: Option<PathBuf>,
    pool: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pool {
    enrollment_token_file: Option<PathBuf>,
    desired: PathBuf,
}

impl Node {
    fn source(&self, pools: &HashMap<String, Pool>) -> Result<PathBuf> {
        match (&self.desired, &self.pool) {
            (Some(path), None) => Ok(path.clone()),
            (None, Some(name)) => pools
                .get(name)
                .map(|pool| pool.desired.clone())
                .ok_or_else(|| format!("unknown pool {name}").into()),
            _ => Err("specify exactly one of desired or pool for each router".into()),
        }
    }
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub revision: u64,
    pub config: String,
}

pub(super) async fn run(file: &Path, shutdown: impl Future<Output = Result<()>>) -> Result<()> {
    let base = file.parent().unwrap_or(Path::new("."));
    let cfg: Controller = config::yaml(&std::fs::read_to_string(file)?)?;
    if cfg.version != "1" || cfg.realm.is_empty() || (cfg.routers.is_empty() && cfg.pools.is_empty()) {
        return Err("expected controller version 1, a realm and at least one router or pool".into());
    }
    if cfg.pools.keys().any(|name| !agent::valid_id(name)) {
        return Err("invalid pool name".into());
    }
    let mut auth = pool::Policy::default();
    let mut pools = pool::Pools { files: HashMap::new() };
    for (name, settings) in &cfg.pools {
        if let Some(path) = &settings.enrollment_token_file {
            use sha2::{Digest, Sha256};
            let digest = Sha256::digest(pool::token(base.join(path))?).into();
            if auth.tokens.values().any(|old| old == &digest) {
                return Err("each pool needs a unique enrollment token".into());
            }
            auth.tokens.insert(name.clone(), digest);
            pools.files.insert(name.clone(), base.join(&settings.desired));
        }
    }
    let mut keys = HashSet::new();
    let mut roles = HashMap::new();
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
        auth.pinned.add_agent(&cfg.realm, id, role.clone(), key);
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
        pool::MEMBER.into(),
        vec![Permission::new(pool::ASSIGN, MatchPolicy::Exact).allow([Action::Call])],
    );
    roles.insert(
        "xconn.controller".into(),
        vec![
            Permission::new("io.xconn.router.", MatchPolicy::Prefix).allow([Action::Call]),
            Permission::new(pool::ASSIGN, MatchPolicy::Exact).allow([Action::Register]),
        ],
    );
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
    pools.register(&session).await?;
    let transport = config::Transport {
        kind: "websocket".into(),
        listener: "tcp".into(),
        address: cfg.listen.to_string(),
        serializers: Some(vec!["msgpack".into()]),
        tls: Some(config::Tls {
            cert: base.join(cfg.tls.cert),
            key: base.join(cfg.tls.key),
        }),
        path: None,
        cert_hash_address: None,
        yamux: false,
    };
    let listener = Listener::bind(router, &transport, None).await?;
    let mut workers = tokio::task::JoinSet::new();
    for (id, node) in cfg.routers {
        workers.spawn(reconcile(session.clone(), id, base.join(node.source(&cfg.pools)?)));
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
            .and_then(|s| config::yaml::<Record>(&s).ok())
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
