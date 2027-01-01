use serde::{Deserialize, Deserializer, de::MapAccess};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    marker::PhantomData,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use wampproto::{
    authenticators::server::{AuthRequest, AuthResponse, CRAKey, Salt, ServerAuthenticator},
    broker::{EventHistory, HistoryRule},
    messages::types::Error,
    routing::MatchPolicy,
    serializers::codec::Codec,
};
use xconn::{
    Value,
    {
        management,
        router::{self, Permission as Rule, RealmConfig, Router, TransferQuota},
    },
};

pub(super) const LOG_LEVELS: [&str; 5] = ["trace", "debug", "info", "warn", "error"];
const TRANSPORTS: [&str; 5] = ["websocket", "rawsocket", "yamux", "quic", "webtransport"];

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    version: String,
    #[serde(default)]
    loglevel: String,
    tls: Option<Tls>,
    #[serde(deserialize_with = "named")]
    listen: Vec<(String, serde_json::Value)>,
    #[serde(deserialize_with = "named")]
    realms: Vec<(String, RealmFile)>,
    management: Option<ManagementFile>,
    iam: Option<IamConfig>,
    clients: Option<ClientsFile>,
    cluster: Option<ClusterFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClusterFile {
    node: u16,
    name: String,
    listen: std::net::SocketAddr,
    secret_file: PathBuf,
    #[serde(default)]
    peers: Vec<PeerFile>,
    max_queued_bytes: Option<usize>,
    max_frame: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerFile {
    node: Option<u16>,
    address: std::net::SocketAddr,
}

impl ClusterFile {
    fn load(self, base: &Path) -> Result<xconn::cluster::ClusterConfig> {
        let path = base.join(&self.secret_file);
        let secret = std::fs::read(&path).map_err(|e| format!("cannot read cluster secret {}: {e}", path.display()))?;
        Ok(self.with_secret(secret))
    }

    fn with_secret(self, secret: Vec<u8>) -> xconn::cluster::ClusterConfig {
        let mut config = xconn::cluster::ClusterConfig::new(self.node, self.name, secret, self.listen);
        config.peers = self
            .peers
            .into_iter()
            .map(|peer| xconn::cluster::ClusterPeer {
                address: peer.address.to_string(),
                node: peer.node,
            })
            .collect();
        if let Some(limit) = self.max_queued_bytes {
            config.max_queued_bytes = limit;
        }
        if let Some(limit) = self.max_frame {
            config.max_frame = limit;
        }
        config
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientsFile {
    max_connections: Option<usize>,
    max_connections_per_ip: Option<usize>,
    max_sessions_per_realm: Option<usize>,
    max_pending_handshakes: Option<usize>,
    max_queued_bytes: Option<usize>,
    write_deadline_secs: Option<u64>,
    ping_interval_secs: Option<u64>,
    ping_timeout_secs: Option<u64>,
    messages_per_second: Option<u32>,
    message_burst: Option<u32>,
    connections_per_second: Option<u32>,
    connection_burst: Option<u32>,
    authentications_per_minute: Option<u32>,
    authentication_burst: Option<u32>,
    user_daily_bytes: Option<u64>,
    user_monthly_bytes: Option<u64>,
    realm_daily_bytes: Option<u64>,
    realm_monthly_bytes: Option<u64>,
    #[serde(default)]
    quota_store: StoreConfig,
}

/// How long the router waits between pings to each client, and for each answer.
const DEFAULT_PING_INTERVAL: Duration = Duration::from_secs(30);
const DEFAULT_PING_TIMEOUT: Duration = Duration::from_secs(10);

/// Limits for listener handshakes and established clients.
#[derive(Debug, PartialEq)]
struct ClientLimits {
    /// Open connections, in total and for each IP address.
    max_connections: Option<usize>,
    max_connections_per_ip: Option<usize>,
    max_sessions_per_realm: Option<usize>,
    max_pending_handshakes: usize,
    max_queued_bytes: usize,
    write_deadline: Duration,
    ping_interval: Duration,
    ping_timeout: Duration,
    /// Messages per second and burst for each session.
    message_rate: Option<(u32, u32)>,
    /// Connection attempts per second and burst for each IP address.
    connection_rate: Option<(u32, u32)>,
    /// Attempts to join a realm per minute and burst for each IP address.
    authentication_rate: Option<(u32, u32)>,
    /// What each user and each realm may transfer.
    user_quota: TransferQuota,
    realm_quota: TransferQuota,
    /// Keeps their usage across restarts.
    quota_store: StoreConfig,
}

impl ClientLimits {
    fn from_file(file: Option<ClientsFile>) -> Result<Self> {
        let file = file.unwrap_or(ClientsFile {
            max_connections: None,
            max_connections_per_ip: None,
            max_sessions_per_realm: None,
            max_pending_handshakes: None,
            max_queued_bytes: None,
            write_deadline_secs: None,
            ping_interval_secs: None,
            ping_timeout_secs: None,
            messages_per_second: None,
            message_burst: None,
            connections_per_second: None,
            connection_burst: None,
            authentications_per_minute: None,
            authentication_burst: None,
            user_daily_bytes: None,
            user_monthly_bytes: None,
            realm_daily_bytes: None,
            realm_monthly_bytes: None,
            quota_store: StoreConfig::Memory,
        });
        let secs = |value: Option<u64>, default| value.map_or(default, Duration::from_secs);
        let rate = |(rate_field, rate), (burst_field, burst)| -> Result<Option<(u32, u32)>> {
            match (rate, burst) {
                (Some(0), _) | (_, Some(0)) => {
                    Err(format!("clients.{rate_field} and clients.{burst_field} must be positive").into())
                }
                (Some(rate), burst) => Ok(Some((rate, burst.unwrap_or(rate)))),
                (None, Some(_)) => Err(format!("clients.{burst_field} needs clients.{rate_field}").into()),
                (None, None) => Ok(None),
            }
        };
        let limits = Self {
            max_connections: file.max_connections,
            max_connections_per_ip: file.max_connections_per_ip,
            max_sessions_per_realm: file.max_sessions_per_realm,
            max_pending_handshakes: file
                .max_pending_handshakes
                .unwrap_or(xconn::server::MAX_PENDING_HANDSHAKES),
            max_queued_bytes: file.max_queued_bytes.unwrap_or(xconn::router::DEFAULT_MAX_QUEUED_BYTES),
            write_deadline: secs(file.write_deadline_secs, xconn::router::DEFAULT_WRITE_DEADLINE),
            ping_interval: secs(file.ping_interval_secs, DEFAULT_PING_INTERVAL),
            ping_timeout: secs(file.ping_timeout_secs, DEFAULT_PING_TIMEOUT),
            message_rate: rate(
                ("messages_per_second", file.messages_per_second),
                ("message_burst", file.message_burst),
            )?,
            connection_rate: rate(
                ("connections_per_second", file.connections_per_second),
                ("connection_burst", file.connection_burst),
            )?,
            authentication_rate: rate(
                ("authentications_per_minute", file.authentications_per_minute),
                ("authentication_burst", file.authentication_burst),
            )?,
            user_quota: TransferQuota {
                daily: file.user_daily_bytes,
                monthly: file.user_monthly_bytes,
            },
            realm_quota: TransferQuota {
                daily: file.realm_daily_bytes,
                monthly: file.realm_monthly_bytes,
            },
            quota_store: file.quota_store,
        };
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limits.max_pending_handshakes) {
            return Err(format!(
                "clients.max_pending_handshakes must be between 1 and {}",
                tokio::sync::Semaphore::MAX_PERMITS
            )
            .into());
        }
        if limits.max_connections == Some(0)
            || limits.max_connections_per_ip == Some(0)
            || limits.max_sessions_per_realm == Some(0)
            || limits.max_queued_bytes == 0
            || limits.write_deadline.is_zero()
            || limits.ping_timeout.is_zero()
            || [limits.user_quota, limits.realm_quota]
                .iter()
                .any(|quota| quota.daily == Some(0) || quota.monthly == Some(0))
        {
            return Err("clients: every limit but ping_interval_secs must be positive".into());
        }
        if limits.quota_store != StoreConfig::Memory && !limits.has_quotas() {
            return Err("clients.quota_store needs a limit such as clients.user_daily_bytes".into());
        }
        Ok(limits)
    }

    fn has_quotas(&self) -> bool {
        let unlimited = TransferQuota::default();
        self.user_quota != unlimited || self.realm_quota != unlimited
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListenerFile {
    address: String,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    tls: Option<bool>,
    serializers: Option<Vec<String>>,
    path: Option<String>,
    cert_hash_address: Option<std::net::SocketAddr>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RealmFile {
    anonymous_role: Option<String>,
    anonymous_authid: Option<String>,
    #[serde(deserialize_with = "named")]
    roles: Vec<(String, Vec<Permission>)>,
    #[serde(default)]
    users: Vec<User>,
    #[serde(default)]
    meta_api: bool,
    #[serde(default)]
    disclose_caller: bool,
    #[serde(default)]
    event_history: HistoryFile,
}

/// A realm's `event_history`.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryFile {
    max_bytes: Option<usize>,
    #[serde(default)]
    rules: Vec<History>,
}

/// Keeps the last `max_samples` events of each matching topic, as an `event_history` rule.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct History {
    uri: String,
    #[serde(rename = "match", default = "exact")]
    matching: String,
    #[serde(default = "one")]
    max_samples: usize,
    max_age_secs: Option<u64>,
}

fn one() -> usize {
    1
}

fn exact() -> String {
    "exact".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagementFile {
    #[serde(default)]
    runtime_config: bool,
    #[serde(deserialize_with = "named")]
    roles: Vec<(String, Vec<Permission>)>,
    users: Vec<User>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct User {
    authid: String,
    role: String,
    ticket: Option<String>,
    secret: Option<String>,
    #[serde(default)]
    derive_secret: bool,
    #[serde(default)]
    salt: String,
    #[serde(default)]
    iterations: u32,
    #[serde(default)]
    keylen: usize,
    #[serde(default)]
    authorized_keys: Vec<String>,
}

// Run router validation without opening any agent-local files.
pub(super) fn check_cluster(name: &str, text: &str) -> Result<()> {
    let mut doc: serde_json::Value = yaml(text)?;
    if let Some(cluster) = doc.get_mut("cluster") {
        let map = cluster.as_object_mut().ok_or("invalid cluster settings")?;
        for (key, value) in [
            ("node", 1.into()),
            ("name", name.into()),
            ("listen", "127.0.0.1:9000".into()),
            ("peers", serde_json::json!([])),
        ] {
            if map.insert(key.into(), value).is_some() {
                return Err("the controller generates the cluster topology".into());
            }
        }
    }
    let mut file: File = if doc.get("cluster").is_some() {
        yaml(&serde_json::to_string(&doc)?)?
    } else {
        yaml(text)?
    };
    if let Some(cluster) = file.cluster.take() {
        if cluster.secret_file.as_os_str().is_empty() {
            return Err("missing cluster secret file".into());
        }
        // Exercise the same cluster checks without reading the agent's secret.
        cluster.with_secret(vec![0; 32]).validate()?;
    }
    Config::from_file(file, Path::new("."))?.realm_configs()?;
    Ok(())
}

/// Parses YAML 1.2 (so `yes` is a string, not a boolean), with one-line errors.
/// An error reply with `uri` and the reason as its only argument.
pub(super) fn reject(uri: &str, reason: impl std::fmt::Display) -> xconn::Result {
    let mut reply = xconn::Result::error(uri);
    if let Some(error) = &mut reply.error {
        error.args = Some(vec![xconn::Value::Str(reason.to_string())]);
    }
    reply
}

pub(super) fn yaml<T: serde::de::DeserializeOwned>(text: &str) -> Result<T> {
    serde_saphyr::from_str_with_options(text, serde_saphyr::options! { strict_booleans: true }).map_err(|error| {
        error
            .render_with_options(serde_saphyr::render_options! {
                formatter: &serde_saphyr::UserMessageFormatter,
                snippets: serde_saphyr::SnippetMode::Off,
            })
            .into()
    })
}

/// Deserializes a map keyed by name into its entries, in file order.
fn named<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<(String, T)>, D::Error> {
    struct Entries<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Entries<T> {
        type Value = Vec<(String, T)>;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a map keyed by name")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Self::Value, A::Error> {
            let mut entries = Vec::new();
            while let Some(entry) = map.next_entry()? {
                entries.push(entry);
            }
            Ok(entries)
        }
    }
    deserializer.deserialize_map(Entries(PhantomData))
}

fn named_roles<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Vec<Role>, D::Error> {
    Ok(named(deserializer)?
        .into_iter()
        .map(|(name, permissions)| Role { name, permissions })
        .collect())
}

pub struct Config {
    pub runtime_config: bool,
    pub cluster: Option<xconn::cluster::ClusterConfig>,
    loglevel: String,
    /// The most bytes queued for a client, and the write deadline.
    client_limits: ClientLimits,
    management: bool,
    realms: Vec<Realm>,
    pub transports: Vec<Transport>,
    pub iam: Option<IamConfig>,
    authenticators: Authenticators,
}

pub const IAM_ROLE: &str = "xconn.iam";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IamConfig {
    pub realm: String,
    pub prefix: Option<String>,
    /// The role of accounts signed in with a key, or a password without `password_role`.
    pub role: String,
    /// A role for password sign-ins, to only let them get a key with an emailed login code.
    pub password_role: Option<String>,
    /// The role of trusted services, which may grant keys and look up any account's keys,
    /// resources and access.
    pub service_role: Option<String>,
    /// Roles a trusted service may grant a key, which then signs in with that role.
    #[serde(default)]
    pub key_roles: Vec<String>,
    #[serde(default)]
    pub store: StoreConfig,
    pub sender: IamSender,
    pub resources: Option<IamResources>,
}

pub const RESOURCE_ROLES: [&str; 4] = ["owner", "admin", "member", "resource"];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IamResources {
    /// Seconds a resource's realm stays open after the resource disconnects.
    #[serde(default = "resource_grace")]
    pub grace: u64,
    #[serde(deserialize_with = "named_roles")]
    pub roles: Vec<Role>,
    /// Checks tickets for the realms' other roles, such as a link's guest.
    pub ticket: Option<String>,
    /// Procedures called in a resource's realm that run in the IAM realm.
    #[serde(default)]
    pub forward: Vec<String>,
    /// Session meta events and procedures in the resources' realms, as a realm's `meta_api`.
    #[serde(default)]
    pub meta_api: bool,
    /// Key roles (`iam.key_roles`) let into the resources their account may access, with that
    /// role there: a role of `roles`, which says what it may do.
    #[serde(default)]
    pub key_roles: Vec<String>,
}

fn resource_grace() -> u64 {
    30
}

/// Where IAM accounts or the usage of transfer quotas are kept.
#[derive(Debug, Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub enum StoreConfig {
    #[default]
    Memory,
    Sqlite(PathBuf),
    Postgres {
        url: String,
        schema: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub enum IamSender {
    /// Logs codes instead of sending them; for development.
    Log,
    Procedure(String),
}

struct Realm {
    name: String,
    roles: Vec<Role>,
    meta_api: bool,
    disclose_caller: bool,
    event_history: EventHistory,
}

/// A realm created through the management API: a realm of the config file, without `disclose_caller`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RealmProvision {
    anonymous_role: Option<String>,
    anonymous_authid: Option<String>,
    #[serde(deserialize_with = "named")]
    roles: Vec<(String, Vec<Permission>)>,
    #[serde(default)]
    users: Vec<User>,
    #[serde(default)]
    meta_api: bool,
}

pub fn provision_realm(name: &str, spec: &Value) -> std::result::Result<RealmConfig, xconn::Error> {
    let provision = || -> Result<RealmConfig> {
        let provision: RealmProvision = serde_json::from_value(serde_json::to_value(spec)?)?;
        let (realm, authenticators) = Realm::from_file(
            name,
            provision.roles,
            provision.anonymous_role,
            provision.anonymous_authid,
            provision.users,
            provision.meta_api,
            false,
        )?;
        validate_realms(std::slice::from_ref(&realm), &authenticators, false, None)?;
        realm.router_config(authenticators)
    };
    provision().map_err(|error| xconn::Error::new(error.to_string()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Role {
    pub name: String,
    permissions: Vec<Permission>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Permission {
    uri: String,
    #[serde(rename = "match", default = "prefix")]
    matching: String,
    allow: Vec<Action>,
}

fn prefix() -> String {
    "prefix".into()
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Action {
    Call,
    Register,
    Publish,
    Subscribe,
    History,
    Probe,
    Guard,
}

impl From<Action> for router::Action {
    fn from(action: Action) -> Self {
        match action {
            Action::Call => Self::Call,
            Action::Register => Self::Register,
            Action::Publish => Self::Publish,
            Action::Subscribe => Self::Subscribe,
            Action::History => Self::History,
            Action::Probe => Self::Probe,
            Action::Guard => Self::Guard,
        }
    }
}

#[derive(Clone, PartialEq)]
pub struct Transport {
    pub kind: String,
    pub listener: String,
    pub address: String,
    pub serializers: Option<Vec<String>>,
    pub tls: Option<Tls>,
    pub path: Option<String>,
    pub cert_hash_address: Option<std::net::SocketAddr>,
    /// A WebSocket or RawSocket listener that also serves yamux on its port.
    pub yamux: bool,
}

#[derive(Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    pub cert: PathBuf,
    pub key: PathBuf,
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Authenticators {
    anonymous: Vec<Credential>,
    ticket: Vec<Credential>,
    wampcra: Vec<Credential>,
    cryptosign: Vec<Credential>,
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
    authid: String,
    realm: String,
    role: String,
    #[serde(default)]
    ticket: String,
    #[serde(default)]
    secret: String,
    #[serde(default)]
    derive_secret: bool,
    #[serde(default)]
    salt: String,
    #[serde(default)]
    iterations: u32,
    #[serde(default)]
    keylen: usize,
    #[serde(default)]
    authorized_keys: Vec<String>,
}

fn event_history(realm: &str, history: HistoryFile) -> Result<EventHistory> {
    let mut event_history = EventHistory::new();
    if let Some(max_bytes) = history.max_bytes {
        event_history = event_history.max_bytes(max_bytes);
    }
    for rule in history.rules {
        let mut history_rule = HistoryRule::new(rule.uri, matching(&rule.matching)?).max_samples(rule.max_samples);
        if let Some(secs) = rule.max_age_secs {
            history_rule = history_rule.max_age(Duration::from_secs(secs));
        }
        event_history = event_history.rule(history_rule);
    }
    event_history
        .validate()
        .map_err(|e| format!("realm {realm}: {}", e.message))?;
    Ok(event_history)
}

fn matching(value: &str) -> Result<MatchPolicy> {
    match MatchPolicy::parse(value) {
        Ok(policy) if !value.is_empty() => Ok(policy),
        _ => Err(format!("unknown match policy: {value}").into()),
    }
}

fn name(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(|c| c.is_whitespace() || c == '#')
}

pub fn valid_uri(value: &str) -> bool {
    MatchPolicy::Exact.is_valid(value)
}

impl Config {
    pub(super) fn parse(text: &str, base: &Path) -> Result<Self> {
        // Keys of the earlier format, even with no value, get an error naming what replaced them.
        let keys: HashMap<String, serde::de::IgnoredAny> = yaml(text)?;
        for (key, new) in [
            ("transports", "listen:"),
            ("authenticators", "users: in each realm"),
            ("config", "loglevel: and management: at the top level"),
        ] {
            if keys.contains_key(key) {
                return Err(format!(
                    "`{key}:` is replaced by {new}; `xconn init router` writes a sample of the current format"
                )
                .into());
            }
        }
        Self::from_file(yaml(text)?, base)
    }

    fn from_file(file: File, base: &Path) -> Result<Self> {
        if file.version != "1" {
            return Err("only configuration version '1' is supported".into());
        }

        let resolve = |file: &mut PathBuf| {
            if file.is_relative() {
                *file = base.join(&*file);
            }
        };
        let mut global = file.tls;
        if let Some(tls) = &mut global {
            resolve(&mut tls.cert);
            resolve(&mut tls.key);
        }

        let mut transports = Vec::new();
        for (kind, value) in file.listen {
            if !TRANSPORTS.contains(&kind.as_str()) {
                return Err(format!(
                    "unknown transport {kind:?} in listen; expected one of {}",
                    TRANSPORTS.join(", ")
                )
                .into());
            }
            let items = match value {
                serde_json::Value::Array(items) => items,
                item => vec![item],
            };
            for item in items {
                let mut listener = match item {
                    serde_json::Value::String(address) => ListenerFile {
                        address,
                        ..ListenerFile::default()
                    },
                    item => serde_json::from_value(item).map_err(|error| format!("listen.{kind}: {error}"))?,
                };
                for file in listener.cert.iter_mut().chain(listener.key.iter_mut()) {
                    resolve(file);
                }
                transports.push(Transport::from_file(&kind, listener, global.as_ref())?);
            }
        }
        if transports.is_empty() {
            return Err("listen requires at least one transport".into());
        }
        let mut transports = yamux_on_shared_port(universal(transports)?)?;
        // TCP and UDP ports are separate; port 0 asks for a new port per listener.
        // One QUIC and one WebTransport listener can share a UDP port.
        let mut bound = HashSet::new();
        for transport in &transports {
            let udp = transport.listener == "udp";
            let kind = if udp { transport.kind.as_str() } else { "" };
            if !transport.address.ends_with(":0") && !bound.insert((udp, kind, transport.address.as_str())) {
                return Err(listed_twice(&transport.address).into());
            }
        }

        for transport in &mut transports {
            if transport.listener == "unix" {
                if let Some(rest) = transport.address.strip_prefix("~/") {
                    transport.address = PathBuf::from(std::env::var("HOME")?)
                        .join(rest)
                        .to_string_lossy()
                        .into_owned();
                } else if Path::new(&transport.address).is_relative() {
                    transport.address = base.join(&transport.address).to_string_lossy().into_owned();
                }
            }
        }

        let mut realms = Vec::new();
        let mut authenticators = Authenticators::default();
        for (name, realm) in file.realms {
            if name == management::REALM {
                return Err(format!("realm {name} is configured in the management: section").into());
            }
            let event_history = event_history(&name, realm.event_history)?;
            let (mut realm, credentials) = Realm::from_file(
                &name,
                realm.roles,
                realm.anonymous_role,
                realm.anonymous_authid,
                realm.users,
                realm.meta_api,
                realm.disclose_caller,
            )?;
            realm.event_history = event_history;
            realms.push(realm);
            authenticators.extend(credentials);
        }
        let management = file.management.is_some();
        let runtime_config = file.management.as_ref().is_some_and(|m| m.runtime_config);
        if let Some(section) = file.management {
            let (realm, credentials) =
                Realm::from_file(management::REALM, section.roles, None, None, section.users, false, true)?;
            realms.push(realm);
            authenticators.extend(credentials);
        }

        let mut iam = file.iam;
        if let Some(IamConfig {
            store: StoreConfig::Sqlite(path),
            ..
        }) = &mut iam
        {
            resolve(path);
        }
        let mut client_limits = ClientLimits::from_file(file.clients)?;
        if let StoreConfig::Sqlite(path) = &mut client_limits.quota_store {
            resolve(path);
        }
        let config = Self {
            cluster: file.cluster.map(|c| c.load(base)).transpose()?,
            runtime_config,
            loglevel: file.loglevel,
            client_limits,
            management,
            realms,
            transports,
            iam,
            authenticators,
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if !self.loglevel.is_empty() && !LOG_LEVELS.contains(&self.loglevel.as_str()) {
            return Err(format!("Invalid loglevel. Expected one of {}.", LOG_LEVELS.join(", ")).into());
        }

        if self.realms.is_empty() || self.transports.is_empty() {
            return Err("at least one realm and transport are required".into());
        }

        if let Some(iam) = &self.iam {
            if self.management && iam.realm == management::REALM {
                return Err("iam can't run on the management realm".into());
            }
            let realm = self
                .realms
                .iter()
                .find(|realm| realm.name == iam.realm)
                .ok_or_else(|| format!("iam realm {} is not configured in realms:", iam.realm))?;
            if !realm.disclose_caller {
                return Err(format!("iam realm {} requires disclose_caller: true", iam.realm).into());
            }
            for role in std::iter::once(&iam.role)
                .chain(&iam.password_role)
                .chain(&iam.service_role)
                .chain(&iam.key_roles)
            {
                if !realm.roles.iter().any(|candidate| &candidate.name == role) {
                    return Err(format!("iam role {role} is not a role of realm {}", iam.realm).into());
                }
            }
            if realm.roles.iter().any(|role| role.name == IAM_ROLE) {
                return Err(format!("role {IAM_ROLE} is reserved for the iam service").into());
            }
            if iam.password_role.as_ref() == Some(&iam.role) {
                return Err("iam password_role must differ from role".into());
            }
            if let Some(service) = &iam.service_role {
                let anonymous = self
                    .authenticators
                    .anonymous
                    .iter()
                    .any(|item| item.realm == iam.realm && &item.role == service);
                if service == &iam.role || iam.password_role.as_ref() == Some(service) || anonymous {
                    return Err("iam service_role must be a role of trusted services only".into());
                }
            }
            if !iam.key_roles.is_empty() && iam.service_role.is_none() {
                return Err("iam key_roles needs a service_role to grant them".into());
            }
            for role in &iam.key_roles {
                let other = [Some(&iam.role), iam.password_role.as_ref(), iam.service_role.as_ref()];
                if other.contains(&Some(role)) {
                    return Err(format!("iam key role {role} must differ from the account and service roles").into());
                }
                // Only IAM-issued keys sign in with it here: the account reads trust its role and authid.
                let auth = &self.authenticators;
                let static_login = [&auth.anonymous, &auth.ticket, &auth.wampcra, &auth.cryptosign]
                    .into_iter()
                    .flatten()
                    .any(|item| item.realm == iam.realm && &item.role == role);
                if static_login {
                    return Err(format!("iam key role {role} is reserved for IAM-issued keys on {}", iam.realm).into());
                }
            }
            if iam.prefix.as_deref().is_some_and(|prefix| !valid_uri(prefix)) {
                return Err("iam prefix must be a URI".into());
            }
            if let IamSender::Procedure(uri) = &iam.sender
                && !valid_uri(uri)
            {
                return Err("iam sender procedure must be a URI".into());
            }
            if let Some(resources) = &iam.resources {
                let names: HashSet<_> = resources.roles.iter().map(|role| role.name.as_str()).collect();
                if !names.is_superset(&HashSet::from(RESOURCE_ROLES)) {
                    return Err(format!("iam resources roles must include {}", RESOURCE_ROLES.join(", ")).into());
                }
                if names.contains(IAM_ROLE) {
                    return Err(format!("role {IAM_ROLE} is reserved for the iam service").into());
                }
                if resources.ticket.as_deref().is_some_and(|uri| !valid_uri(uri)) {
                    return Err("iam resources ticket must be a URI".into());
                }
                if resources.forward.iter().any(|uri| !valid_uri(uri)) {
                    return Err("iam resources forward must list URIs".into());
                }
                for role in &resources.roles {
                    role.rules()?;
                    // Else a ticket could grant it, and pass for the account's own key.
                    if iam.key_roles.contains(&role.name) && !resources.key_roles.contains(&role.name) {
                        return Err(format!(
                            "iam resources role {} is an iam key role: list it in resources key_roles",
                            role.name
                        )
                        .into());
                    }
                }
                for role in &resources.key_roles {
                    if !iam.key_roles.contains(role) {
                        return Err(format!("iam resources key role {role} is not one of iam key_roles").into());
                    }
                    if RESOURCE_ROLES.contains(&role.as_str()) || !names.contains(role.as_str()) {
                        return Err(format!("iam resources key role {role} needs a role of its own in roles").into());
                    }
                }
            }
        }

        validate_realms(
            &self.realms,
            &self.authenticators,
            self.management,
            self.iam.as_ref().map(|iam| iam.realm.as_str()),
        )?;

        for transport in &self.transports {
            if transport.kind != "webtransport" && (transport.path.is_some() || transport.cert_hash_address.is_some()) {
                return Err("path and cert_hash_address are only supported for WebTransport".into());
            }
            if let Some(serializers) = &transport.serializers
                && (serializers.is_empty() || serializers.iter().any(|name| Codec::from_name(name).is_none()))
            {
                return Err("serializers must contain json, cbor or msgpack".into());
            }
            match transport.kind.as_str() {
                "quic" | "webtransport" => {
                    if transport.listener != "udp" || transport.address.parse::<std::net::SocketAddr>().is_err() {
                        return Err(
                            format!("{} requires a UDP listener and an IP socket address", transport.kind).into(),
                        );
                    }
                    if transport.kind == "quic" && transport.tls.is_none() {
                        return Err("QUIC requires a TLS certificate and key".into());
                    }
                    if let Some(path) = &transport.path
                        && (!path.starts_with('/')
                            || !url::Url::parse(&format!("https://localhost{path}")).is_ok_and(|url| {
                                url.path() == path && url.query().is_none() && url.fragment().is_none()
                            }))
                    {
                        return Err("WebTransport path must be a URL path without a query or fragment".into());
                    }
                    if transport.cert_hash_address.is_some() && transport.tls.is_some() {
                        return Err(
                            "cert_hash_address requires an automatically generated WebTransport certificate".into(),
                        );
                    }
                    continue;
                }
                "websocket" | "rawsocket" | "universal" | "yamux" => {}
                _ => return Err(format!("unsupported transport: {}", transport.kind).into()),
            }

            if !["tcp", "unix"].contains(&transport.listener.as_str()) || transport.address.is_empty() {
                return Err("invalid listener/address".into());
            }

            #[cfg(not(unix))]
            if transport.listener == "unix" {
                return Err("Unix listeners require a Unix platform".into());
            }

            if transport.kind == "yamux" && transport.listener == "unix" && transport.tls.is_some() {
                return Err("yamux TLS requires a TCP listener".into());
            }

            if transport.kind != "yamux" && transport.serializers.is_none() {
                return Err("serializers are required for stream listeners".into());
            }
        }

        Ok(())
    }

    /// For each QUIC transport sharing its UDP port with WebTransport, the WebTransport one.
    pub fn shared_udp_ports(&self) -> HashMap<usize, usize> {
        let shared = |kind: &'static str| {
            self.transports.iter().enumerate().filter(move |(_, transport)| {
                transport.kind == kind && transport.listener == "udp" && !transport.address.ends_with(":0")
            })
        };
        shared("quic")
            .filter_map(|(quic, transport)| {
                shared("webtransport")
                    .find(|(_, other)| other.address == transport.address)
                    .map(|(webtransport, _)| (quic, webtransport))
            })
            .collect()
    }

    pub fn log_level(&self) -> tracing::Level {
        self.loglevel.parse().unwrap_or(tracing::Level::INFO)
    }

    pub fn log_realms(&self) {
        for realm in &self.realms {
            let roles: Vec<_> = realm.roles.iter().map(|role| role.name.as_str()).collect();
            let names = if roles.is_empty() {
                "none".to_owned()
            } else {
                roles.join(", ")
            };
            tracing::info!(
                target: super::logging::LIFECYCLE,
                realm = %realm.name,
                roles = ?roles,
                "Realm {} (roles: {names})",
                realm.name
            );
        }
    }

    pub fn anonymous_realm(&self) -> Option<&str> {
        self.realms
            .iter()
            .find(|realm| {
                self.authenticators
                    .anonymous
                    .iter()
                    .any(|item| item.realm == realm.name)
            })
            .map(|realm| realm.name.as_str())
    }

    pub fn credentials(&self, realm: &str) -> Authenticators {
        self.authenticators.for_realm(realm)
    }

    pub fn quota_store(&self) -> &StoreConfig {
        &self.client_limits.quota_store
    }

    pub fn router(&self, router: Router) -> Result<(Router, Option<RealmConfig>)> {
        let limits = &self.client_limits;
        let mut router = router
            .with_max_pending_handshakes(limits.max_pending_handshakes)?
            .with_slow_consumer_limits(limits.max_queued_bytes, limits.write_deadline)?;
        if !limits.ping_interval.is_zero() {
            router = router.with_keepalive(limits.ping_interval, limits.ping_timeout)?;
        }
        if let Some(limit) = limits.max_connections {
            router = router.with_max_connections(limit)?;
        }
        if let Some(limit) = limits.max_connections_per_ip {
            router = router.with_max_connections_per_ip(limit)?;
        }
        if let Some(limit) = limits.max_sessions_per_realm {
            router = router.with_max_sessions_per_realm(limit)?;
        }
        if let Some((per_second, burst)) = limits.message_rate {
            router = router.with_message_rate_limit(per_second, burst)?;
        }
        if let Some((per_second, burst)) = limits.connection_rate {
            router = router.with_connection_rate_limit(per_second, burst)?;
        }
        if let Some((per_minute, burst)) = limits.authentication_rate {
            router = router.with_authentication_rate_limit(per_minute, burst)?;
        }
        if limits.has_quotas() {
            router = router.with_transfer_quotas(limits.user_quota, limits.realm_quota)?;
        }
        let (realms, management_config) = self.realm_configs()?;
        router.configure_realms(&HashSet::new(), realms)?;
        Ok((router, management_config))
    }

    pub(super) fn realm_configs(&self) -> Result<(HashMap<String, RealmConfig>, Option<RealmConfig>)> {
        let mut configured = HashMap::new();
        let mut management_config = None;

        for realm in &self.realms {
            let mut config = realm.router_config(self.authenticators.for_realm(&realm.name))?;
            if self.iam.as_ref().is_some_and(|iam| iam.realm == realm.name) {
                config.roles.insert(IAM_ROLE.into(), vec![Rule::all()]);
            }
            if self.management && realm.name == management::REALM {
                config.roles.insert(management::INTERNAL_ROLE.into(), vec![Rule::all()]);
                config.disclose_caller = true;
                management_config = Some(config);
            } else {
                configured.insert(realm.name.clone(), config);
            }
        }

        Ok((configured, management_config))
    }
}

impl Transport {
    fn from_file(kind: &str, file: ListenerFile, global: Option<&Tls>) -> Result<Self> {
        let address = &file.address;
        let context = |message: &str| format!("listen.{kind} {address}: {message}");
        let datagram = matches!(kind, "quic" | "webtransport");
        // host:port never contains a slash; a Unix socket path always does.
        let unix = address.contains('/');
        let port = address.rsplit_once(':').and_then(|(_, port)| port.parse::<u16>().ok());
        if !unix && port.is_none() {
            return Err(
                context("expected host:port, or a path with a slash such as ./xconn.sock for a Unix socket").into(),
            );
        }
        let own = match (file.cert, file.key) {
            (Some(cert), Some(key)) => Some(Tls { cert, key }),
            (None, None) => None,
            _ => return Err(context("cert and key are both required").into()),
        };
        if unix && (own.is_some() || file.tls == Some(true)) {
            return Err(context("a Unix socket never uses TLS").into());
        }
        if file.tls == Some(false) && (datagram || own.is_some()) {
            return Err(context("tls: false is only for TCP listeners without their own certificate").into());
        }
        // The cert hash endpoint serves the hash of a generated certificate, so that listener never inherits tls:.
        let inherits = !unix && file.tls != Some(false) && file.cert_hash_address.is_none();
        let tls = own.or_else(|| global.filter(|_| inherits).cloned());
        if file.tls == Some(true) && file.cert_hash_address.is_some() {
            return Err(context(
                "cert_hash_address serves a generated certificate, so it can't be combined with tls: true",
            )
            .into());
        }
        if file.tls == Some(true) && tls.is_none() {
            return Err(context("tls: true requires a certificate: a top-level tls: or its own cert and key").into());
        }
        let serializers = match kind {
            "websocket" | "rawsocket" => Some(
                file.serializers
                    .unwrap_or_else(|| Codec::ALL.iter().map(|codec| codec.name().into()).collect()),
            ),
            _ => file.serializers,
        };
        Ok(Self {
            kind: kind.into(),
            listener: if datagram {
                "udp"
            } else if unix {
                "unix"
            } else {
                "tcp"
            }
            .into(),
            address: file.address,
            serializers,
            tls,
            path: file.path,
            cert_hash_address: file.cert_hash_address,
            yamux: false,
        })
    }
}

/// Serves WebSocket and RawSocket listeners on the same address from one port.
fn universal(transports: Vec<Transport>) -> Result<Vec<Transport>> {
    let stream = |transport: &Transport| matches!(transport.kind.as_str(), "websocket" | "rawsocket");
    let mut merged: Vec<Transport> = Vec::new();
    for transport in transports {
        // Port 0 asks for a new port per listener, so those never share one.
        let other = merged.iter_mut().find(|other| {
            stream(&transport)
                && stream(other)
                && other.kind != transport.kind
                && other.address == transport.address
                && !transport.address.ends_with(":0")
        });
        let Some(other) = other else {
            merged.push(transport);
            continue;
        };
        if other.tls != transport.tls || other.serializers != transport.serializers {
            return Err(format!(
                "websocket and rawsocket on {} share the port, so they need the same TLS and serializers",
                transport.address
            )
            .into());
        }
        other.kind = "universal".into();
    }
    Ok(merged)
}

fn listed_twice(address: &str) -> String {
    format!(
        "{address} is listed twice in listen; only websocket, rawsocket and yamux, or quic and webtransport, \
         can share an address"
    )
}

/// Serves yamux from the WebSocket or RawSocket listener on the same address.
/// Shared yamux entries are removed before validation, so they are checked here.
fn yamux_on_shared_port(mut transports: Vec<Transport>) -> Result<Vec<Transport>> {
    // Yamux without serializers allows them all, as WebSocket and RawSocket do by default.
    let codecs = |transport: &Transport| {
        let mut codecs = transport
            .serializers
            .clone()
            .unwrap_or_else(|| Codec::ALL.iter().map(|codec| codec.name().into()).collect());
        codecs.sort();
        codecs
    };
    let mut shared = Vec::new();
    for (index, transport) in transports.iter().enumerate() {
        // Port 0 asks for a new port per listener, so those never share one.
        if transport.kind != "yamux" || transport.address.ends_with(":0") {
            continue;
        }
        if transport.path.is_some() || transport.cert_hash_address.is_some() {
            return Err("path and cert_hash_address are only supported for WebTransport".into());
        }
        let Some(other) = transports.iter().position(|other| {
            matches!(other.kind.as_str(), "websocket" | "rawsocket" | "universal")
                && other.listener == transport.listener
                && other.address == transport.address
        }) else {
            continue;
        };
        if shared.iter().any(|&(_, listener)| listener == other) {
            return Err(listed_twice(&transport.address).into());
        }
        if transports[other].tls != transport.tls || codecs(&transports[other]) != codecs(transport) {
            let kind = match transports[other].kind.as_str() {
                "universal" => "websocket and rawsocket",
                kind => kind,
            };
            return Err(format!(
                "yamux and {kind} on {} share the port, so they need the same TLS and serializers",
                transport.address
            )
            .into());
        }
        shared.push((index, other));
    }
    for &(_, other) in &shared {
        transports[other].yamux = true;
    }
    let mut index = 0;
    transports.retain(|_| {
        let keep = !shared.iter().any(|&(yamux, _)| yamux == index);
        index += 1;
        keep
    });
    Ok(transports)
}

impl Realm {
    fn from_file(
        name: &str,
        roles: Vec<(String, Vec<Permission>)>,
        anonymous_role: Option<String>,
        anonymous_authid: Option<String>,
        users: Vec<User>,
        meta_api: bool,
        disclose_caller: bool,
    ) -> Result<(Self, Authenticators)> {
        let mut authenticators = Authenticators::default();
        let credential = |authid: &str, role: &str| Credential {
            authid: authid.into(),
            realm: name.into(),
            role: role.into(),
            ticket: String::new(),
            secret: String::new(),
            derive_secret: false,
            salt: String::new(),
            iterations: 0,
            keylen: 0,
            authorized_keys: Vec::new(),
        };
        match (anonymous_role, anonymous_authid) {
            (Some(role), authid) => authenticators
                .anonymous
                .push(credential(authid.as_deref().unwrap_or("anonymous"), &role)),
            (None, Some(_)) => return Err(format!("realm {name}: anonymous_authid requires anonymous_role").into()),
            (None, None) => {}
        }
        let mut authids = HashSet::new();
        for user in users {
            let context = |message: &str| format!("realm {name}, user {}: {message}", user.authid);
            if !authids.insert(user.authid.clone()) {
                return Err(context("authid is listed twice").into());
            }
            if user.secret.is_none()
                && (user.derive_secret || !user.salt.is_empty() || user.iterations != 0 || user.keylen != 0)
            {
                return Err(context("derive_secret, salt, iterations and keylen are only for a secret").into());
            }
            if user.ticket.is_none() && user.secret.is_none() && user.authorized_keys.is_empty() {
                return Err(context("no credential: give ticket, secret or authorized_keys").into());
            }
            let base = credential(&user.authid, &user.role);
            if let Some(ticket) = user.ticket {
                authenticators.ticket.push(Credential { ticket, ..base.clone() });
            }
            if let Some(secret) = user.secret {
                authenticators.wampcra.push(Credential {
                    secret,
                    derive_secret: user.derive_secret,
                    salt: user.salt,
                    iterations: user.iterations,
                    keylen: user.keylen,
                    ..base.clone()
                });
            }
            if !user.authorized_keys.is_empty() {
                authenticators.cryptosign.push(Credential {
                    authorized_keys: user.authorized_keys,
                    ..base
                });
            }
        }
        let realm = Self {
            name: name.into(),
            roles: roles
                .into_iter()
                .map(|(name, permissions)| Role { name, permissions })
                .collect(),
            meta_api,
            disclose_caller,
            event_history: EventHistory::default(),
        };
        Ok((realm, authenticators))
    }

    fn router_config(&self, auth: Authenticators) -> Result<RealmConfig> {
        let mut roles = HashMap::new();

        for role in &self.roles {
            roles.insert(role.name.clone(), role.rules()?);
        }

        Ok(RealmConfig {
            authentication: Arc::new(move || Box::new(auth.clone())),
            roles,
            meta_api: self.meta_api,
            disclose_caller: self.disclose_caller,
            event_history: self.event_history.clone(),
            ..RealmConfig::default()
        })
    }
}

impl Role {
    pub fn rules(&self) -> Result<Vec<Rule>> {
        self.permissions
            .iter()
            .map(|permission| {
                Ok(Rule::new(&permission.uri, matching(&permission.matching)?)
                    .allow(permission.allow.iter().copied().map(Into::into)))
            })
            .collect()
    }
}

/// `iam_realm` signs its accounts in through IAM, so it needs no configured users.
fn validate_realms(
    realm_configs: &[Realm],
    authenticators: &Authenticators,
    management_enabled: bool,
    iam_realm: Option<&str>,
) -> Result<()> {
    let mut realms = HashMap::new();

    for realm in realm_configs {
        if !valid_uri(&realm.name) || realms.contains_key(&realm.name) {
            return Err("invalid or duplicate realm".into());
        }

        let mut roles = HashSet::new();

        for role in &realm.roles {
            if !name(&role.name) || !roles.insert(role.name.clone()) {
                return Err("invalid or duplicate role".into());
            }

            if management_enabled && realm.name == management::REALM && role.name == management::INTERNAL_ROLE {
                return Err(format!("role {} is reserved for the internal management session", role.name).into());
            }

            for permission in &role.permissions {
                matching(&permission.matching)?;
                if permission.allow.is_empty() {
                    return Err(format!("role {}: a permission must allow at least one action", role.name).into());
                }
            }
        }

        realms.insert(realm.name.clone(), roles);
    }

    for (method, credentials) in authenticators.entries() {
        let mut seen = HashSet::new();

        for item in credentials {
            if !name(&item.authid) || !realms.get(&item.realm).is_some_and(|r| r.contains(&item.role)) {
                return Err(
                    "authenticator must reference an existing realm and role and have a nonempty authid".into(),
                );
            }

            if management_enabled && item.realm == management::REALM && method == "anonymous" {
                return Err("the management realm requires authenticated credentials".into());
            }

            if !seen.insert((&item.realm, if method == "anonymous" { "" } else { &item.authid })) {
                return Err("duplicate authenticator identity".into());
            }

            match method {
                "ticket" if item.ticket.is_empty() => return Err("ticket is required".into()),
                "wampcra" => {
                    if item.secret.is_empty() {
                        return Err("CRA secret is required".into());
                    }

                    item.cra()?;
                }
                "cryptosign"
                    if item.authorized_keys.is_empty()
                        || item
                            .authorized_keys
                            .iter()
                            .any(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit())) =>
                {
                    return Err("cryptosign requires 32-byte hexadecimal public keys".into());
                }
                _ => {}
            }
        }
    }

    for realm in realm_configs {
        if Some(realm.name.as_str()) != iam_realm
            && !authenticators
                .entries()
                .iter()
                .any(|(_, items)| items.iter().any(|i| i.realm == realm.name))
        {
            return Err(format!("realm {} has no users and no anonymous role", realm.name).into());
        }
    }

    Ok(())
}

impl Credential {
    fn cra(&self) -> std::result::Result<CRAKey, Error> {
        let salt = if self.salt.is_empty() {
            None
        } else {
            wampproto::authenticators::wampcra::validate_cra_parameters(
                i64::from(self.iterations),
                self.keylen as i64,
            )?;
            Some(Salt {
                salt: self.salt.clone(),
                iterations: self.iterations,
                key_length: self.keylen,
            })
        };

        if self.derive_secret {
            CRAKey::from_secret(&self.secret, salt)
        } else {
            Ok(CRAKey {
                key: self.secret.as_bytes().to_vec(),
                salt,
            })
        }
    }
}

impl Authenticators {
    pub(super) fn add_identity(&mut self, realm: &str, id: &str, role: String, key: String) {
        self.cryptosign.push(Credential {
            authid: id.into(),
            realm: realm.into(),
            role,
            authorized_keys: vec![key],
            ..Default::default()
        });
    }

    fn extend(&mut self, other: Self) {
        self.anonymous.extend(other.anonymous);
        self.ticket.extend(other.ticket);
        self.wampcra.extend(other.wampcra);
        self.cryptosign.extend(other.cryptosign);
    }

    fn for_realm(&self, realm: &str) -> Self {
        let credentials = |items: &[Credential]| items.iter().filter(|item| item.realm == realm).cloned().collect();
        Self {
            anonymous: credentials(&self.anonymous),
            ticket: credentials(&self.ticket),
            wampcra: credentials(&self.wampcra),
            cryptosign: credentials(&self.cryptosign),
        }
    }

    pub fn identity_methods(&self, authid: &str) -> Vec<String> {
        self.entries()
            .into_iter()
            .filter(|(method, credentials)| {
                *method != "anonymous" && credentials.iter().any(|item| item.authid == authid)
            })
            .map(|(method, _)| method.into())
            .collect()
    }

    pub fn is_static_identity(&self, request: &AuthRequest) -> bool {
        self.entries().iter().any(|(method, credentials)| {
            credentials.iter().any(|item| {
                item.realm == request.realm
                    && if *method == "anonymous" {
                        request.method == "anonymous"
                    } else {
                        item.authid == request.authid
                    }
            })
        })
    }

    fn entries(&self) -> [(&str, &Vec<Credential>); 4] {
        [
            ("anonymous", &self.anonymous),
            ("ticket", &self.ticket),
            ("wampcra", &self.wampcra),
            ("cryptosign", &self.cryptosign),
        ]
    }
}

impl ServerAuthenticator for Authenticators {
    fn methods(&self) -> Vec<String> {
        self.entries()
            .iter()
            .filter(|(_, items)| !items.is_empty())
            .map(|(m, _)| m.to_string())
            .collect()
    }

    fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        let entry = self
            .entries()
            .into_iter()
            .find(|(m, _)| *m == request.method)
            .and_then(|(_, items)| {
                items.iter().find(|i| {
                    i.realm == request.realm
                        && (request.method == "anonymous" || i.authid == request.authid)
                        && match request.method.as_str() {
                            "ticket" => request.ticket.as_deref() == Some(&i.ticket),
                            "cryptosign" => request
                                .public_key
                                .as_ref()
                                .is_some_and(|key| i.authorized_keys.iter().any(|s| s.eq_ignore_ascii_case(key))),
                            _ => true,
                        }
                })
            })
            .ok_or_else(|| Error::new("authentication denied"))?;
        let authid = if request.method == "anonymous" && request.authid != entry.authid {
            format!("{:013x}", wampproto::idgen::generate_session_id()?)
        } else {
            entry.authid.clone()
        };
        let mut response = AuthResponse::new(authid, &entry.role);

        if request.method == "wampcra" {
            response.cra = Some(entry.cra()?);
        }

        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Config> {
        Config::parse(text, Path::new("/etc/xconn"))
    }

    #[test]
    fn invalid_configuration_fails_before_listening() {
        // Windows checkouts may have CRLF line endings, which the replacements below would miss.
        let sample = &include_str!("config.yaml").replace("\r\n", "\n");
        let cases = [
            sample.replace("version: '1'", "version: '2'"),
            sample.replace("loglevel: info", "loglevel: nonsense"),
            sample.replace("anonymous_role: anonymous", "anonymous_role: absent"),
            sample.replace("  websocket: 127.0.0.1:8080", "  nonsense: 127.0.0.1:8080"),
            sample.replace("    cert: tls-cert.pem\n    key: tls-key.pem\n", ""),
            sample.replace("  yamux: 127.0.0.1:8080", "  yamux: xconn.sock"),
            sample.replace("  yamux: 127.0.0.1:8080", "  yamux: [127.0.0.1:8080, 127.0.0.1:8080]"),
            sample.replace(
                "  rawsocket: 127.0.0.1:8080",
                "  rawsocket: [127.0.0.1:8080, 127.0.0.1:8080]",
            ),
            sample.replace("            - call", "            - nonsense"),
            sample.replace("        - uri: ''", "        - uri: ''\n          match: nonsense"),
            sample.replace("realm1", "io.xconn.mgmt"),
            sample.replace("    anonymous_role: anonymous", ""),
            sample.replace("listen:", "transports:"),
            sample.replace(
                "# clients:\n#   max_queued_bytes: 16777216",
                "clients:\n  max_queued_bytes: 0",
            ),
            sample.replace("# clients:\n#   max_queued_bytes: 16777216", "clients:\n  nonsense: 1"),
        ];

        for text in cases {
            assert!(parse(&text).is_err(), "{text}");
        }

        assert!(parse(sample).is_ok());
    }

    #[test]
    fn client_limits_default_and_can_be_set() {
        let sample = &include_str!("config.yaml").replace("\r\n", "\n");
        let defaults = parse(sample).unwrap().client_limits;
        assert_eq!(
            defaults,
            ClientLimits {
                max_connections: None,
                max_connections_per_ip: None,
                max_sessions_per_realm: None,
                max_pending_handshakes: 1024,
                max_queued_bytes: 16 * 1024 * 1024,
                write_deadline: Duration::from_secs(10),
                ping_interval: Duration::from_secs(30),
                ping_timeout: Duration::from_secs(10),
                message_rate: None,
                connection_rate: None,
                authentication_rate: None,
                user_quota: TransferQuota::default(),
                realm_quota: TransferQuota::default(),
                quota_store: StoreConfig::Memory,
            }
        );

        let set = sample.replace(
            "# clients:\n#   max_queued_bytes: 16777216\n#   write_deadline_secs: 10\n#   ping_interval_secs: 30\n#   ping_timeout_secs: 10",
            "clients:\n  max_connections: 100\n  max_connections_per_ip: 5\n  max_sessions_per_realm: 50\n  max_pending_handshakes: 32\n  max_queued_bytes: 1024\n  write_deadline_secs: 3\n  ping_interval_secs: 5\n  ping_timeout_secs: 2",
        );
        let config = parse(&set).unwrap();
        assert_eq!(config.router(Router::new()).unwrap().0.max_pending_handshakes(), 32);
        assert_eq!(
            config.client_limits,
            ClientLimits {
                max_connections: Some(100),
                max_connections_per_ip: Some(5),
                max_sessions_per_realm: Some(50),
                max_pending_handshakes: 32,
                max_queued_bytes: 1024,
                write_deadline: Duration::from_secs(3),
                ping_interval: Duration::from_secs(5),
                ping_timeout: Duration::from_secs(2),
                message_rate: None,
                connection_rate: None,
                authentication_rate: None,
                user_quota: TransferQuota::default(),
                realm_quota: TransferQuota::default(),
                quota_store: StoreConfig::Memory,
            }
        );

        for limit in [0, usize::MAX] {
            let invalid = set.replace(
                "max_pending_handshakes: 32",
                &format!("max_pending_handshakes: {limit}"),
            );
            assert!(parse(&invalid).is_err());
        }
        for limit in [
            "max_connections: 100",
            "max_connections_per_ip: 5",
            "max_sessions_per_realm: 50",
        ] {
            let zero = format!("{}: 0", limit.split(':').next().unwrap());
            assert!(parse(&set.replace(limit, &zero)).is_err());
        }
        let off = sample
            .replace("#   ping_interval_secs: 30", "  ping_interval_secs: 0")
            .replace("# clients:", "clients:");
        assert!(parse(&off).unwrap().client_limits.ping_interval.is_zero());
    }

    #[test]
    fn transfer_quotas_are_optional_and_positive() {
        let sample = &include_str!("config.yaml").replace("\r\n", "\n");
        let with = |fields: &str| parse(&format!("{sample}\nclients: {{{fields}}}\n"));
        let quotas = |fields: &str| {
            let config = with(fields).unwrap();
            let counts = config.router(Router::new()).unwrap().0.traffic().is_some();
            let ClientLimits {
                user_quota,
                realm_quota,
                ..
            } = config.client_limits;
            let quota = |quota: TransferQuota| (quota.daily, quota.monthly);
            (quota(user_quota), quota(realm_quota), counts)
        };
        assert_eq!(quotas(""), ((None, None), (None, None), false));
        assert_eq!(quotas("user_monthly_bytes: 50"), ((None, Some(50)), (None, None), true));
        assert_eq!(
            quotas("user_daily_bytes: 1, realm_daily_bytes: 2, realm_monthly_bytes: 3"),
            ((Some(1), None), (Some(2), Some(3)), true)
        );
        let store = |fields: &str| with(fields).map(|config| config.client_limits.quota_store);
        assert_eq!(
            store("user_daily_bytes: 1, quota_store: {sqlite: quotas.db}").unwrap(),
            StoreConfig::Sqlite("/etc/xconn/quotas.db".into())
        );
        let postgres = "quota_store: {postgres: {url: 'postgres://localhost/db', schema: edge}}";
        assert_eq!(
            store(&format!("user_daily_bytes: 1, {postgres}")).unwrap(),
            StoreConfig::Postgres {
                url: "postgres://localhost/db".into(),
                schema: Some("edge".into())
            }
        );
        assert!(store(postgres).is_err());
        for field in [
            "user_daily_bytes",
            "user_monthly_bytes",
            "realm_daily_bytes",
            "realm_monthly_bytes",
        ] {
            for invalid in ["0", "-1", "1.5"] {
                assert!(with(&format!("{field}: {invalid}")).is_err());
            }
        }
    }

    #[test]
    fn rate_limits_need_a_positive_rate_and_default_the_burst_to_it() {
        let sample = &include_str!("config.yaml").replace("\r\n", "\n");
        let with = |fields: &str| parse(&format!("{sample}\nclients: {{{fields}}}\n"));

        let rates = |fields: &str| {
            let limits = with(fields).unwrap().client_limits;
            (limits.message_rate, limits.connection_rate, limits.authentication_rate)
        };
        assert_eq!(rates("messages_per_second: 1000"), (Some((1000, 1000)), None, None));
        assert_eq!(rates("connections_per_second: 20"), (None, Some((20, 20)), None));
        assert_eq!(rates("authentications_per_minute: 10"), (None, None, Some((10, 10))));
        assert_eq!(
            rates(
                "messages_per_second: 1000, message_burst: 2000, connections_per_second: 20, connection_burst: 40, \
                 authentications_per_minute: 10, authentication_burst: 30"
            ),
            (Some((1000, 2000)), Some((20, 40)), Some((10, 30)))
        );

        for (rate, burst) in [
            ("messages_per_second", "message_burst"),
            ("connections_per_second", "connection_burst"),
            ("authentications_per_minute", "authentication_burst"),
        ] {
            for invalid in [
                format!("{rate}: 0"),
                format!("{rate}: -1"),
                format!("{rate}: 1.5"),
                format!("{rate}: 1000, {burst}: 0"),
                format!("{burst}: 2000"),
            ] {
                assert!(with(&invalid).is_err(), "{invalid}");
            }
        }
    }

    // It includes a Unix socket, which other platforms refuse.
    #[cfg(unix)]
    #[test]
    fn listeners_use_the_global_certificate_unless_they_have_their_own() {
        let config = parse(
            "version: '1'
tls: {cert: global.pem, key: global-key.pem}
listen:
  websocket: 0.0.0.0:8080
  rawsocket: 0.0.0.0:8080
  yamux: [0.0.0.0:8083, /run/xconn.sock, {address: 0.0.0.0:8085, tls: false}]
  quic: 0.0.0.0:8082
  webtransport: {address: 0.0.0.0:8084, cert: own.pem, key: own-key.pem}
realms: {realm1: {anonymous_role: guest, roles: {guest: [{uri: '', allow: [call]}]}}}
",
        )
        .unwrap();
        let tls = |kind: &str, address: &str| {
            let transport = config
                .transports
                .iter()
                .find(|transport| transport.kind == kind && transport.address == address)
                .unwrap();
            transport
                .tls
                .as_ref()
                .map(|tls| tls.cert.to_string_lossy().into_owned())
        };
        let global = Some("/etc/xconn/global.pem".to_owned());
        assert_eq!(config.transports.len(), 6);
        assert_eq!(tls("universal", "0.0.0.0:8080"), global);
        assert_eq!(tls("yamux", "0.0.0.0:8083"), global);
        assert_eq!(tls("yamux", "/run/xconn.sock"), None);
        assert_eq!(tls("yamux", "0.0.0.0:8085"), None);
        assert_eq!(tls("quic", "0.0.0.0:8082"), global);
        assert_eq!(
            tls("webtransport", "0.0.0.0:8084"),
            Some("/etc/xconn/own.pem".to_owned())
        );
    }

    #[test]
    fn iam_requires_a_realm_that_discloses_callers_and_has_its_role() {
        let config = |realm: &str, iam: &str| {
            parse(&format!(
                "version: '1'
listen: {{websocket: {{address: 127.0.0.1:8080, serializers: [json]}}}}
realms: {{realm1: {{{realm}}}}}
iam: {{{iam}}}
"
            ))
        };
        let disclose = "disclose_caller: true, roles: {user: []}";
        let valid = "realm: realm1, role: user, sender: log";
        let parsed = config(disclose, &format!("{valid}, store: {{sqlite: iam.db}}")).unwrap();
        let Some(IamConfig {
            store: StoreConfig::Sqlite(path),
            ..
        }) = parsed.iam
        else {
            panic!("expected a SQLite store");
        };
        assert_eq!(path, Path::new("/etc/xconn/iam.db"));
        let postgres = format!("{valid}, store: {{postgres: {{url: 'postgres://localhost/db'}}}}");
        assert!(config(disclose, &postgres).is_ok());
        let resources = |roles: &str, more: &str| {
            format!("{valid}, resources: {{roles: {{owner: [], admin: [], member: [], resource: []{roles}}}{more}}}")
        };
        let guests = resources(", guest: []", ", ticket: com.example.ticket");
        assert!(config(disclose, &guests).is_ok());
        let keyed = "disclose_caller: true, roles: {user: [], backend: [], files: []}";
        let key_roles = |valid: &str, roles: &str, let_in: &str| {
            format!(
                "{valid}, service_role: backend, key_roles: [files], resources: \
                 {{roles: {{owner: [], admin: [], member: [], resource: []{roles}}}, key_roles: [{let_in}]}}"
            )
        };
        assert!(config(keyed, &key_roles(valid, ", files: []", "files")).is_ok());
        for (iam, error) in [
            (key_roles(valid, "", "files"), "needs a role of its own"),
            (key_roles(valid, ", share: []", "share"), "is not one of iam key_roles"),
            (key_roles(valid, "", "member"), "is not one of iam key_roles"),
            (key_roles(valid, ", files: []", ""), "list it in resources key_roles"),
        ] {
            let message = config(keyed, &iam).err().map(|error| error.to_string());
            assert!(
                message.as_deref().is_some_and(|message| message.contains(error)),
                "{iam}: {message:?}"
            );
        }

        for (realm, iam, error) in [
            ("roles: {user: []}", valid, "requires disclose_caller"),
            (disclose, "realm: realm1, role: absent, sender: log", "is not a role"),
            (
                disclose,
                "realm: realm1, role: user, password_role: absent, sender: log",
                "is not a role",
            ),
            (
                disclose,
                "realm: realm1, role: user, password_role: user, sender: log",
                "must differ",
            ),
            (
                disclose,
                "realm: realm1, role: user, service_role: absent, sender: log",
                "is not a role",
            ),
            (
                disclose,
                "realm: realm1, role: user, service_role: user, sender: log",
                "trusted services only",
            ),
            (
                "disclose_caller: true, anonymous_role: user, roles: {user: [], other: []}",
                "realm: realm1, role: other, service_role: user, sender: log",
                "trusted services only",
            ),
            (
                "disclose_caller: true, roles: {user: [], backend: [], share: []}",
                "realm: realm1, role: user, key_roles: [share], sender: log",
                "needs a service_role",
            ),
            (
                "disclose_caller: true, roles: {user: [], backend: [], share: []}",
                "realm: realm1, role: user, service_role: backend, key_roles: [absent], sender: log",
                "is not a role",
            ),
            (
                "disclose_caller: true, roles: {user: [], backend: [], share: []}",
                "realm: realm1, role: user, service_role: backend, key_roles: [user], sender: log",
                "must differ",
            ),
            (disclose, "realm: other, role: user, sender: log", "is not configured"),
            (
                disclose,
                "realm: realm1, role: user, sender: log, prefix: 'io..iam'",
                "prefix must be a URI",
            ),
            (
                disclose,
                "realm: realm1, role: user, sender: {procedure: 'a b'}",
                "procedure must be a URI",
            ),
            (
                disclose,
                "realm: realm1, role: user, sender: log, store: {redis: x}",
                "unknown variant",
            ),
            (
                "disclose_caller: true, roles: {user: [], xconn.iam: []}",
                valid,
                "is reserved",
            ),
            (
                disclose,
                "realm: realm1, role: user, sender: log, resources: {roles: {owner: [], admin: []}}",
                "must include",
            ),
            (disclose, &resources(", xconn.iam: []", ""), "is reserved"),
            (disclose, &resources(", owner: []", ""), "duplicate"),
            (disclose, &resources("", ", ticket: 'a b'"), "ticket must be a URI"),
            (disclose, &resources("", ", forward: ['a b']"), "forward must list URIs"),
        ] {
            let error_text = config(realm, iam)
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default();
            assert!(error_text.contains(error), "{iam}: {error_text}");
        }
    }

    #[test]
    fn quic_and_webtransport_can_share_a_udp_address() {
        let config = |listen: &str| {
            parse(&format!(
                "version: '1'
tls: {{cert: global.pem, key: global-key.pem}}
listen: {listen}
realms: {{realm1: {{anonymous_role: guest, roles: {{guest: [{{uri: '', allow: [call]}}]}}}}}}
"
            ))
        };
        let shared = config("{quic: 0.0.0.0:8082, webtransport: 0.0.0.0:8082, websocket: 0.0.0.0:8082}").unwrap();
        let kinds: Vec<_> = shared
            .transports
            .iter()
            .map(|transport| transport.kind.as_str())
            .collect();
        assert_eq!(kinds, ["quic", "webtransport", "websocket"]);
        assert_eq!(shared.shared_udp_ports(), HashMap::from([(0, 1)]));

        let apart = config("{quic: 0.0.0.0:8082, webtransport: 0.0.0.0:8084}").unwrap();
        assert!(apart.shared_udp_ports().is_empty());
        // Port 0 asks for a new port per listener, so those never share one.
        let fresh = config("{quic: 127.0.0.1:0, webtransport: 127.0.0.1:0}").unwrap();
        assert!(fresh.shared_udp_ports().is_empty());

        let error = config("{webtransport: [0.0.0.0:8084, 0.0.0.0:8084]}").err().unwrap();
        assert!(error.to_string().contains("is listed twice"), "{error}");
    }

    #[test]
    fn yamux_shares_the_websocket_and_rawsocket_port() {
        let config = |listen: &str| {
            parse(&format!(
                "version: '1'
listen: {listen}
realms: {{realm1: {{anonymous_role: guest, roles: {{guest: [{{uri: '', allow: [call]}}]}}}}}}
"
            ))
        };
        let listeners = |config: &Config| {
            config
                .transports
                .iter()
                .map(|transport| (transport.kind.clone(), transport.address.clone(), transport.yamux))
                .collect::<Vec<_>>()
        };
        let shared =
            config("{yamux: [0.0.0.0:8083, 0.0.0.0:8080], websocket: 0.0.0.0:8080, rawsocket: 0.0.0.0:8080}").unwrap();
        assert_eq!(
            listeners(&shared),
            [
                ("yamux".into(), "0.0.0.0:8083".into(), false),
                ("universal".into(), "0.0.0.0:8080".into(), true),
            ]
        );
        let alone = config("{rawsocket: 0.0.0.0:8080, yamux: 0.0.0.0:8080}").unwrap();
        assert_eq!(listeners(&alone), [("rawsocket".into(), "0.0.0.0:8080".into(), true)]);
        // Port 0 asks for a new port per listener, so those never share one.
        let fresh = config("{websocket: 127.0.0.1:0, yamux: 127.0.0.1:0}").unwrap();
        assert_eq!(fresh.transports.len(), 2);

        let error = config("{websocket: {address: 0.0.0.0:8080, serializers: [json]}, yamux: 0.0.0.0:8080}")
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("need the same TLS and serializers"),
            "{error}"
        );
        let error = config(
            "{websocket: 0.0.0.0:8080, rawsocket: 0.0.0.0:8080, yamux: {address: 0.0.0.0:8080, serializers: [json]}}",
        )
        .err()
        .unwrap();
        assert!(
            error.to_string().starts_with("yamux and websocket and rawsocket on"),
            "{error}"
        );
        let error = config("{websocket: 0.0.0.0:8080, yamux: {address: 0.0.0.0:8080, path: /yamux}}")
            .err()
            .unwrap();
        assert!(error.to_string().contains("only supported for WebTransport"), "{error}");
        let error = config("{websocket: 0.0.0.0:8080, yamux: [0.0.0.0:8080, 0.0.0.0:8080]}")
            .err()
            .unwrap();
        assert!(error.to_string().contains("is listed twice"), "{error}");
    }

    #[test]
    fn earlier_format_keys_name_their_replacement() {
        for (text, replacement) in [
            ("transports: []\n", "listen:"),
            ("transports:\n", "listen:"),
            ("authenticators:\n", "users: in each realm"),
            ("config: {}\n", "loglevel: and management"),
        ] {
            let error = parse(&format!("version: '1'\nlisten: {{}}\nrealms: {{}}\n{text}"))
                .err()
                .unwrap()
                .to_string();
            assert!(
                error.contains(&format!("is replaced by {replacement}")),
                "{text}: {error}"
            );
        }
    }

    #[test]
    fn iam_key_roles_are_only_for_iam_issued_keys_on_the_iam_realm() {
        let config = |iam_realm: &str| {
            parse(&format!(
                "version: '1'
listen: {{websocket: 127.0.0.1:8080}}
realms:
  realm1: {{disclose_caller: true, roles: {{user: [], backend: [], files: []}}{iam_realm}}}
  realm2: {{anonymous_role: files, roles: {{files: []}}, users: [{{authid: alice@example.com, role: files, ticket: t}}]}}
iam: {{realm: realm1, role: user, service_role: backend, key_roles: [files], sender: log}}
"
            ))
        };
        assert!(config("").is_ok(), "the same role name is fine on another realm");
        for (login, what) in [
            (
                ", anonymous_role: files, anonymous_authid: alice@example.com",
                "anonymous",
            ),
            (
                ", users: [{authid: alice@example.com, role: files, ticket: t}]",
                "static user",
            ),
        ] {
            let message = config(login).err().map(|error| error.to_string());
            assert!(
                message
                    .as_deref()
                    .is_some_and(|message| message.contains("reserved for IAM-issued keys")),
                "{what}: {message:?}"
            );
        }
    }

    #[test]
    fn users_need_a_credential_and_unique_authids() {
        let realm = |users: &str| {
            parse(&format!(
                "version: '1'
listen: {{websocket: 127.0.0.1:8080}}
realms: {{realm1: {{roles: {{admin: [{{uri: '', allow: [call]}}]}}, users: [{users}]}}}}
"
            ))
        };
        let key = "a".repeat(64);
        assert!(
            realm(&format!(
                "{{authid: alice, role: admin, ticket: t, authorized_keys: [{key}]}}"
            ))
            .is_ok()
        );
        assert!(realm("{authid: alice, role: admin}").is_err());
        assert!(realm("{authid: alice, role: admin, ticket: t, salt: s}").is_err());
        assert!(realm("{authid: alice, role: admin, ticket: t}, {authid: alice, role: admin, secret: s}").is_err());
    }

    #[test]
    fn explicit_match_policy_must_be_nonempty_and_known() {
        for policy in ["", "unknown"] {
            assert_eq!(
                matching(policy).unwrap_err().to_string(),
                format!("unknown match policy: {policy}")
            );
        }
    }

    #[test]
    fn role_rules_keep_the_configured_actions_and_uri_matching() {
        use router::Action::{Call, Guard, Publish, Register, Subscribe};

        let role: Role = serde_saphyr::from_str(
            "name: app
permissions:
  - {uri: news., allow: [publish, subscribe]}
  - {uri: echo, match: exact, allow: [call, register]}
  - {uri: orders., allow: [publish, guard]}",
        )
        .unwrap();
        let rules = role.rules().unwrap();
        assert!(rules[0].allows(Publish, "news.item"));
        assert!(rules[0].allows(Subscribe, "news.item"));
        assert!(!rules[0].allows(Call, "news.item"));
        assert!(rules[1].allows(Call, "echo"));
        assert!(rules[1].allows(Register, "echo"));
        assert!(!rules[1].allows(Call, "echo.other"));
        assert!(rules[2].allows(Guard, "orders.1"));
        assert!(!rules[2].allows(Subscribe, "orders.1"));
        assert!(!rules[0].allows(Guard, "news.item"));
    }

    #[test]
    fn anonymous_logins_need_a_role_and_may_name_an_authid() {
        let realm = |anonymous: &str| {
            parse(&format!(
                "version: '1'
listen: {{websocket: 127.0.0.1:8080}}
realms: {{realm1: {{{anonymous}roles: {{cli: [{{uri: '', allow: [call]}}]}}}}}}
"
            ))
        };
        let config = realm("anonymous_role: cli, anonymous_authid: deskconn-cli, ").unwrap();
        assert_eq!(config.authenticators.anonymous[0].authid, "deskconn-cli");
        assert_eq!(config.authenticators.anonymous[0].role, "cli");
        assert_eq!(
            realm("anonymous_role: cli, ").unwrap().authenticators.anonymous[0].authid,
            "anonymous"
        );
        assert!(realm("anonymous_authid: deskconn-cli, ").is_err());
    }

    #[test]
    fn event_history_rules_default_to_the_last_event_of_each_exact_topic() {
        let realm = |rules: &str| {
            parse(&format!(
                "version: '1'
listen: {{websocket: 127.0.0.1:8080}}
realms:
  realm1:
    anonymous_role: guest
    roles:
      guest: [{{uri: com.a, allow: [history, probe]}}]
    event_history: {{{rules}}}
"
            ))
        };
        let config =
            realm("rules: [{uri: com.a}, {uri: com.b., match: prefix, max_samples: 5, max_age_secs: 60}]").unwrap();
        let permissions = config.realms[0].roles[0].rules().unwrap();
        assert!(permissions[0].allows(router::Action::History, "com.a"));
        assert!(permissions[0].allows(router::Action::Probe, "com.a"));
        assert!(!permissions[0].allows(router::Action::Subscribe, "com.a"));
        assert!(!permissions[0].allows(router::Action::Call, "com.a"));
        let history = &config.realms[0].event_history;
        assert_eq!(history.max_bytes, wampproto::broker::DEFAULT_HISTORY_MAX_BYTES);
        let rules = &history.rules;
        assert_eq!(
            (rules[0].match_policy, rules[0].max_samples, rules[0].max_age),
            (MatchPolicy::Exact, 1, None)
        );
        assert_eq!(
            (rules[1].match_policy, rules[1].max_samples, rules[1].max_age),
            (MatchPolicy::Prefix, 5, Some(Duration::from_secs(60)))
        );
        let config = realm("max_bytes: 1024, rules: [{uri: com.a}]").unwrap();
        assert_eq!(config.realms[0].event_history.max_bytes, 1024);
        assert!(realm("max_bytes: 0, rules: [{uri: com.a}]").is_err());
        assert!(realm("rules: [{uri: com.a, max_samples: 0}]").is_err());
        assert!(realm("rules: [{uri: com.a, max_age_secs: 0}]").is_err());
        assert!(realm("rules: [{uri: com.a, limit: 1}]").is_err());
        assert!(realm("rules: [{uri: com.a, match: nonsense}]").is_err());
        assert!(realm("limit: 1").is_err());
    }

    #[test]
    fn salted_cra_supports_go_derived_keys_and_explicit_plain_secrets() {
        let mut item: Credential = serde_saphyr::from_str(
            "authid: user\nrealm: realm\nrole: role\nsecret: secret\nsalt: test\niterations: 1000\nkeylen: 32\n",
        )
        .unwrap();
        item.derive_secret = true;
        let derived = item.cra().unwrap();
        item.derive_secret = false;
        item.secret = String::from_utf8(derived.key.clone()).unwrap();
        assert_eq!(item.cra().unwrap().key, derived.key);
        item.iterations = 0;
        assert!(item.cra().is_err());
    }
}
