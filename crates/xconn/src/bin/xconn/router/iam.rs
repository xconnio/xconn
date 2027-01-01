use super::attempts::PasswordAttempts;
use super::config::{Authenticators, IAM_ROLE, IamConfig, IamResources, IamSender, Result, StoreConfig};
use super::logging::LIFECYCLE;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};
use wampproto::{
    authenticators::server::{AuthRequest, AuthResponse, CRAKey, Salt, ServerAuthenticator},
    messages::types::Error,
    types::SessionDetails,
};
use xconn::{
    Codec, Invocation, Result as RpcResult, Value,
    router::{AsyncAuthenticator, Permission as Rule, ROUTER_AUTH_METHOD, RealmConfig, RealmResolver, Router},
    session::Session,
};
use xconn_iam::{
    EventPublisher, Events, Iam, IamService, Message, ProcedureSender, Roles, Sender,
    error::{RESOURCE_NOT_FOUND, RESOURCE_OFFLINE},
    model::{Account, Principal, Resource, Role},
    store,
};

const RESOURCE_ROLE: &str = "resource";

pub struct IamRouter {
    _service: IamService,
}

impl IamRouter {
    pub async fn start(router: Router, config: IamConfig, local: Authenticators) -> Result<Self> {
        let store: Arc<dyn store::Store> = match &config.store {
            StoreConfig::Memory => {
                tracing::warn!(target: LIFECYCLE, "IAM accounts are kept in memory and lost when the router stops");
                Arc::new(store::MemoryStore::new())
            }
            StoreConfig::Sqlite(path) => Arc::new(store::SqliteStore::open_file(path).await?),
            StoreConfig::Postgres { url, schema } => Arc::new(store::PgStore::connect(url, schema.as_deref()).await?),
        };
        let session = router
            .connect_own(&config.realm, "xconn-iam", IAM_ROLE, Box::new(Codec::Json))
            .await?;
        let sender: Arc<dyn Sender> = match config.sender {
            IamSender::Log => {
                tracing::warn!(target: LIFECYCLE, "IAM codes are written to this log; anyone who reads it can use them");
                Arc::new(LogSender)
            }
            IamSender::Procedure(uri) => Arc::new(ProcedureSender::new(session.clone(), uri)),
        };
        let prefix = config
            .prefix
            .clone()
            .unwrap_or_else(|| xconn_iam::DEFAULT_PREFIX.into());
        let events = Arc::new(RouterEvents {
            router: router.clone(),
            iam: OnceLock::new(),
            iam_realm: config.realm.clone(),
            publisher: EventPublisher::new(session.clone(), Some(&prefix)),
            sessions: ResourceSessions::default(),
            deleted: DeletedRealms::default(),
            prefix: prefix.clone(),
        });
        let mut iam = Iam::new(store, sender, xconn_iam::Config::default()).with_events(events.clone());
        match (
            std::env::var("XCONN_IAM_REVIEW_EMAIL"),
            std::env::var("XCONN_IAM_REVIEW_CODE"),
        ) {
            (Err(std::env::VarError::NotPresent), Err(std::env::VarError::NotPresent)) => {}
            (Ok(email), Ok(code)) => {
                iam.set_fixed_code(&email, &code)?;
                tracing::warn!(target: LIFECYCLE, "A fixed IAM code is enabled for the review account");
            }
            _ => return Err("Set both XCONN_IAM_REVIEW_EMAIL and XCONN_IAM_REVIEW_CODE or neither".into()),
        }
        let iam = Arc::new(iam);
        let _ = events.iam.set(Arc::downgrade(&iam));
        let roles = Roles {
            account: config.role.clone(),
            password: config.password_role.clone(),
            service: config.service_role.clone(),
            key_roles: config.key_roles.clone(),
            resource_key_roles: config
                .resources
                .as_ref()
                .map(|r| r.key_roles.clone())
                .unwrap_or_default(),
        };
        let service = IamService::start(session.clone(), iam.clone(), Some(&prefix), Some(roles)).await?;
        let sign_in = Arc::new(SignIn {
            iam: iam.clone(),
            attempts: Mutex::default(),
        });
        router.set_async_authenticator(
            &config.realm,
            Arc::new(IamAuthenticator {
                sign_in: sign_in.clone(),
                local,
                password_role: config.password_role.clone().unwrap_or_else(|| config.role.clone()),
                role: config.role,
                key_roles: config.key_roles,
            }),
        )?;
        if let Some(resources) = config.resources {
            router.set_realm_resolver(ResourceRealms::new(
                router.clone(),
                session,
                sign_in,
                &resources,
                &events,
                config.password_role.is_none(),
            )?);
        }
        tracing::info!(target: LIFECYCLE, realm = %config.realm, "IAM accounts sign in on realm {}", config.realm);
        Ok(Self { _service: service })
    }
}

struct LogSender;

#[async_trait::async_trait]
impl Sender for LogSender {
    async fn send(&self, message: Message) -> std::result::Result<(), String> {
        match message {
            Message::Code { to, code, purpose } => {
                tracing::info!(target: LIFECYCLE, "IAM {} code for {to}: {code}", purpose.as_str());
            }
            Message::Invite {
                to,
                inviter,
                resource,
                role,
            } => {
                tracing::info!(target: LIFECYCLE, "IAM invite for {to}: {inviter} offers {} on {resource}", role.as_str());
            }
            _ => {}
        }
        Ok(())
    }
}

fn denied() -> Error {
    Error::new("authentication denied")
}

struct SignIn {
    iam: Arc<Iam>,
    attempts: Mutex<PasswordAttempts>,
}

impl SignIn {
    /// For a password, also the key its proof is checked with; for a key with its own role, that role.
    async fn account(&self, request: &AuthRequest) -> std::result::Result<(Account, Credential), Error> {
        let failed = |error: xconn_iam::IamError| {
            tracing::warn!("IAM sign-in failed: {error}");
            denied()
        };
        match request.method.as_str() {
            "wampcra" => {
                let account = self.iam.account_for_login(&request.authid).await.map_err(failed)?;
                let (account, password) = account
                    .and_then(|account| account.password.clone().map(|password| (account, password)))
                    .ok_or_else(denied)?;
                // Counted only for real accounts, so made-up emails cannot fill the table and
                // lock everyone out. A locked account can still sign in with a key.
                if !self.attempts.lock().unwrap().admit(&account.email) {
                    return Err(Error::new("too many authentication attempts"));
                }
                let key = CRAKey {
                    key: password.hash.into_bytes(),
                    salt: Some(Salt {
                        salt: password.salt,
                        iterations: password.iterations,
                        key_length: password.key_length as usize,
                    }),
                };
                Ok((account, Credential::Password(key)))
            }
            "cryptosign" => {
                let key = request.public_key.as_deref().ok_or_else(denied)?;
                let (account, principal) = self
                    .iam
                    .principal_for_login(key)
                    .await
                    .map_err(failed)?
                    .ok_or_else(denied)?;
                // A client may leave authid out; one it names must be the key's account.
                if !request.authid.is_empty() && request.authid.trim().to_lowercase() != account.email {
                    return Err(denied());
                }
                Ok((account, Credential::Key(principal.role)))
            }
            _ => Err(denied()),
        }
    }
}

enum Credential {
    Password(CRAKey),
    /// The key's own role, if it has one.
    Key(Option<String>),
}

fn response(account: Account, role: &str, cra: Option<CRAKey>) -> AuthResponse {
    let mut response = AuthResponse::new(account.email, role);
    response.account = Some(account.id.to_string());
    response.cra = cra;
    response
}

struct IamAuthenticator {
    sign_in: Arc<SignIn>,
    local: Authenticators,
    role: String,
    password_role: String,
    key_roles: Vec<String>,
}

#[async_trait::async_trait]
impl AsyncAuthenticator for IamAuthenticator {
    fn methods(&self, _realm: &str, authid: &str) -> Vec<String> {
        let local = self.local.identity_methods(authid);
        if !local.is_empty() {
            return local;
        }
        let mut methods = vec!["cryptosign".to_owned(), "wampcra".to_owned()];
        if self.local.methods().iter().any(|method| method == "anonymous") {
            methods.push("anonymous".into());
        }
        methods
    }

    async fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        if self.local.is_static_identity(request) {
            return self.local.authenticate(request);
        }
        Ok(match self.sign_in.account(request).await? {
            (account, Credential::Password(cra)) => response(account, &self.password_role, Some(cra)),
            // A role dropped from the config since the grant could now name a stronger one.
            (account, Credential::Key(Some(role))) if self.key_roles.contains(&role) => response(account, &role, None),
            (_, Credential::Key(Some(_))) => return Err(denied()),
            (account, Credential::Key(None)) => response(account, &self.role, None),
        })
    }
}

#[derive(Clone, Default)]
struct ResourceSessions(Arc<Mutex<HashMap<String, Session>>>);

/// Opens a resource's realm when its machine connects, and closes it once the machine has
/// been gone for the grace period.
struct ResourceRealms {
    me: Weak<Self>,
    router: Router,
    /// The IAM realm's session.
    control: Session,
    sign_in: Arc<SignIn>,
    ticket: Option<String>,
    /// Failed tickets per realm.
    ticket_failures: Mutex<PasswordAttempts>,
    forward: Vec<String>,
    meta_api: bool,
    roles: HashMap<String, Vec<Rule>>,
    /// Key roles let in, with that role.
    key_roles: Arc<Vec<String>>,
    grace: Duration,
    prefix: String,
    sessions: ResourceSessions,
    /// False when a password alone only signs in to get a key.
    passwords: bool,
    /// Per realm, serializes opening and closing it, and holds when its machine last joined.
    gates: Mutex<HashMap<String, Arc<tokio::sync::Mutex<Instant>>>>,
    deleted: DeletedRealms,
}

/// Cache realm deletion times to avoid repeated lookups on reconnect. Realm names are never reused.
#[derive(Clone, Default)]
struct DeletedRealms(Arc<Mutex<HashMap<String, Instant>>>);

impl DeletedRealms {
    const TTL: Duration = Duration::from_secs(5 * 60);
    const MAX: usize = 10_000;

    fn remember(&self, realm: &str) {
        let mut deleted = self.0.lock().unwrap();
        deleted.retain(|_, at| at.elapsed() < Self::TTL);
        if deleted.len() < Self::MAX {
            deleted.insert(realm.to_owned(), Instant::now());
        }
    }

    fn contains(&self, realm: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .get(realm)
            .is_some_and(|at| at.elapsed() < Self::TTL)
    }
}

impl ResourceRealms {
    fn new(
        router: Router,
        control: Session,
        sign_in: Arc<SignIn>,
        config: &IamResources,
        events: &RouterEvents,
        passwords: bool,
    ) -> Result<Arc<Self>> {
        let mut roles = HashMap::new();
        for role in &config.roles {
            roles.insert(role.name.clone(), role.rules()?);
        }
        roles.insert(IAM_ROLE.into(), vec![Rule::all()]);
        Ok(Arc::new_cyclic(|me| Self {
            me: me.clone(),
            router,
            control,
            sign_in,
            ticket: config.ticket.clone(),
            ticket_failures: Mutex::default(),
            forward: config.forward.clone(),
            meta_api: config.meta_api,
            roles,
            key_roles: Arc::new(config.key_roles.clone()),
            grace: Duration::from_secs(config.grace),
            prefix: events.prefix.clone(),
            sessions: events.sessions.clone(),
            passwords,
            gates: Mutex::default(),
            deleted: events.deleted.clone(),
        }))
    }

    fn gate(&self, realm: &str) -> Arc<tokio::sync::Mutex<Instant>> {
        let mut gates = self.gates.lock().unwrap();
        gates
            .entry(realm.into())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(Instant::now())))
            .clone()
    }

    /// Checks back after the grace period, in case the machine never joins.
    async fn open(self: Arc<Self>, realm: String) -> std::result::Result<(), Error> {
        let gate = self.gate(&realm);
        let mut joined_at = gate.lock().await;
        *joined_at = Instant::now();
        if !self.router.has_realm(&realm)
            && let Err(error) = self.open_new(&realm).await
        {
            drop(joined_at);
            self.drop_gate(&realm, gate);
            return Err(error);
        }
        drop(joined_at);
        tokio::spawn(self.clone().close_when_idle(realm));
        Ok(())
    }

    async fn open_new(&self, realm: &str) -> std::result::Result<(), Error> {
        self.create(realm).await?;
        // Deleted while it opened: the deletion found no realm to remove.
        let error = match self.sign_in.iam.resource_for_realm(realm).await {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {
                self.deleted.remember(realm);
                not_found()
            }
            Err(error) => {
                tracing::warn!("IAM resource lookup failed: {error}");
                denied()
            }
        };
        self.sessions.0.lock().unwrap().remove(realm);
        let _ = self.router.remove_realm(realm);
        Err(error)
    }

    /// Forgets a realm's gate, unless another open or close is waiting on it.
    fn drop_gate(&self, realm: &str, gate: Arc<tokio::sync::Mutex<Instant>>) {
        let mut gates = self.gates.lock().unwrap();
        // Only the map and this function hold references when no other operation needs the gate.
        if Arc::strong_count(&gate) == 2 {
            gates.remove(realm);
        }
    }

    async fn create(&self, realm: &str) -> std::result::Result<(), Error> {
        let me = self.me.upgrade().ok_or_else(denied)?;
        let config = RealmConfig {
            authentication: Arc::new(|| Box::<Authenticators>::default()),
            roles: self.roles.clone(),
            disclose_caller: true,
            meta_api: self.meta_api,
            ..RealmConfig::default()
        };
        self.router
            .add_realm_with_async_authenticator(realm, config, me.clone())
            .map_err(|_| denied())?;
        let watcher = Arc::downgrade(&me);
        let name = realm.to_owned();
        let hook = Arc::new(move |details: &SessionDetails| {
            if details.auth_role == RESOURCE_ROLE
                && let (Some(realms), Ok(runtime)) = (watcher.upgrade(), tokio::runtime::Handle::try_current())
            {
                runtime.spawn(realms.close_when_idle(name.clone()));
            }
        });
        let opened = async {
            self.router.set_leave_hook(realm, hook)?;
            let session = self
                .router
                .connect_own(realm, "xconn-iam", IAM_ROLE, Box::new(Codec::Json))
                .await?;
            self.serve_access_keys(&session, realm).await?;
            self.serve_forwarded(&session, realm).await?;
            self.sessions.0.lock().unwrap().insert(realm.into(), session);
            Ok::<_, xconn::Error>(())
        };
        if let Err(error) = opened.await {
            tracing::warn!("couldn't open resource realm {realm}: {error}");
            let _ = self.router.remove_realm(realm);
            return Err(denied());
        }
        tracing::debug!(realm, "resource realm opened");
        Ok(())
    }

    async fn close_when_idle(self: Arc<Self>, realm: String) {
        tokio::time::sleep(self.grace).await;
        // None: an earlier check closed it.
        let Some(gate) = self.gates.lock().unwrap().get(&realm).cloned() else {
            return;
        };
        let joined_at = gate.lock().await;
        // Each later join schedules its own idle check.
        if joined_at.elapsed() < self.grace {
            return;
        }
        let online = self
            .router
            .sessions(&realm)
            .is_ok_and(|sessions| sessions.iter().any(|session| session.auth_role == RESOURCE_ROLE));
        if !online {
            self.sessions.0.lock().unwrap().remove(&realm);
            if self.router.remove_realm(&realm).is_ok() {
                tracing::debug!(realm, "resource realm closed");
            }
            drop(joined_at);
            self.drop_gate(&realm, gate);
        }
    }

    async fn serve_access_keys(&self, session: &Session, realm: &str) -> std::result::Result<(), xconn::Error> {
        let iam = self.sign_in.iam.clone();
        let realm = realm.to_owned();
        let key_roles = self.key_roles.clone();
        let registered = session
            .register(&format!("{}.resource.access.keys", self.prefix), move |invocation| {
                let (iam, realm, key_roles) = (iam.clone(), realm.clone(), key_roles.clone());
                // Only to a resource that asks: one that keeps an entry per authid would let a
                // key role's entry replace its account's.
                let asked = invocation.kwargs.get("key_roles") == Some(&Value::Bool(true));
                async move { access_keys(&iam, &realm, if asked { &key_roles } else { &[] }).await }
            })
            .send()
            .await?;
        match registered.error {
            Some(error) => Err(xconn::Error::application(error)),
            None => Ok(()),
        }
    }

    /// Registers the forwarded procedures, each calling the same one in the IAM realm for
    /// its caller, who is named in `forward_for`.
    async fn serve_forwarded(&self, session: &Session, realm: &str) -> std::result::Result<(), xconn::Error> {
        for uri in &self.forward {
            let (control, target, realm) = (self.control.clone(), uri.clone(), realm.to_owned());
            let registered = session
                .register(uri, move |invocation| {
                    let (control, target, realm) = (control.clone(), target.clone(), realm.clone());
                    async move { forward(&control, &target, &realm, invocation).await }
                })
                .send()
                .await?;
            if let Some(error) = registered.error {
                return Err(xconn::Error::application(error));
            }
        }
        Ok(())
    }

    /// Asks the ticket procedure, with `[authid, ticket, realm]`, for `{authid, authrole}`.
    async fn check_ticket(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        let (Some(uri), Some(ticket)) = (&self.ticket, &request.ticket) else {
            return Err(denied());
        };
        // An account's email as a guest's authid would make it look like that account.
        if request.authid.contains('@') || self.ticket_failures.lock().unwrap().exhausted(&request.realm) {
            return Err(denied());
        }
        let checked = self.ask_ticket(uri, ticket, request).await;
        if checked.is_err() {
            self.ticket_failures.lock().unwrap().admit(&request.realm);
        }
        checked
    }

    async fn ask_ticket(
        &self,
        uri: &str,
        ticket: &str,
        request: &AuthRequest,
    ) -> std::result::Result<AuthResponse, Error> {
        let args = vec![
            request.authid.clone().into(),
            ticket.into(),
            request.realm.clone().into(),
        ];
        let call = self.control.call(uri).args(args).send();
        let reply = match tokio::time::timeout(Duration::from_secs(10), call).await {
            Ok(Ok(reply)) if reply.error.is_none() => reply,
            Ok(Ok(_)) => return Err(denied()),
            _ => {
                tracing::warn!("IAM ticket procedure {uri} failed");
                return Err(denied());
            }
        };
        let Some([Value::Dict(response)]) = reply.args.as_deref() else {
            return Err(denied());
        };
        let (Some(Value::Str(authid)), Some(Value::Str(role))) = (response.get("authid"), response.get("authrole"))
        else {
            return Err(denied());
        };
        // Tickets grant guest roles only: not a key role, which only the account's own key has.
        let guest = !matches!(role.as_str(), RESOURCE_ROLE | IAM_ROLE | "owner" | "admin" | "member")
            && !self.key_roles.contains(role);
        if *authid != request.authid || !guest || !self.roles.contains_key(role) {
            return Err(denied());
        }
        Ok(AuthResponse::new(authid, role))
    }

    async fn resource(&self, realm: &str) -> std::result::Result<Resource, Error> {
        if self.deleted.contains(realm) {
            return Err(not_found());
        }
        let resource = self.sign_in.iam.resource_for_realm(realm).await.map_err(|error| {
            tracing::warn!("IAM resource lookup failed: {error}");
            denied()
        })?;
        resource.ok_or_else(not_found)
    }
}

/// Said before any proof: a deleted resource has no key left to prove itself with. It tells
/// only someone who knows the realm's random name that no resource has it.
fn not_found() -> Error {
    Error::with_reason(RESOURCE_NOT_FOUND, "no such resource")
}

async fn forward(control: &Session, uri: &str, realm: &str, invocation: Invocation) -> RpcResult {
    let caller = ["caller", "caller_authid", "caller_authrole"].map(|key| invocation.details.get(key).cloned());
    let [Some(session), Some(authid), Some(authrole)] = caller else {
        return RpcResult::error("wamp.error.not_authorized");
    };
    let forward_for = Value::List(vec![Value::Dict(HashMap::from([
        ("session".into(), session),
        ("authid".into(), authid),
        ("authrole".into(), authrole),
        ("realm".into(), Value::Str(realm.into())),
    ]))]);
    let call = control
        .call(uri)
        .args(invocation.args)
        .kwargs(invocation.kwargs)
        .option("forward_for", forward_for)
        .send();
    match tokio::time::timeout(Duration::from_secs(30), call).await {
        Ok(Ok(reply)) => RpcResult {
            args: reply.args,
            kwargs: reply.kwargs,
            error: reply.error,
            ..Default::default()
        },
        Ok(Err(error)) => {
            tracing::warn!("forwarding {uri} failed: {error}");
            RpcResult::error("wamp.error.canceled")
        }
        Err(_) => RpcResult::error("wamp.error.timeout"),
    }
}

async fn access_keys(iam: &Iam, realm: &str, key_roles: &[String]) -> RpcResult {
    let keys = match iam.resource_for_realm(realm).await {
        Ok(Some(resource)) => iam.access_keys(&resource, key_roles).await,
        Ok(None) => Ok(Vec::new()),
        Err(error) => Err(error),
    };
    match keys {
        Ok(keys) => RpcResult::arg(Value::List(keys.iter().flat_map(access_entries).collect())),
        Err(error) => RpcResult::error(error.uri),
    }
}

/// An account's keys with its role, and those with a role of their own with that role, each
/// role's in an entry of its own.
fn access_entries((account, role, principals): &(Account, Role, Vec<Principal>)) -> Vec<Value> {
    let mut roles: Vec<Option<&str>> = vec![None];
    for key in principals {
        if !roles.contains(&key.role.as_deref()) {
            roles.push(key.role.as_deref());
        }
    }
    roles
        .into_iter()
        .map(|key_role| {
            let keys: Vec<_> = principals
                .iter()
                .filter(|key| key.role.as_deref() == key_role)
                .collect();
            access_entry(account, key_role.unwrap_or(role.as_str()), &keys)
        })
        .collect()
}

fn access_entry(account: &Account, role: &str, principals: &[&Principal]) -> Value {
    let keys = principals.iter().map(|key| Value::Str(key.public_key.clone()));
    let expiries = principals
        .iter()
        .filter_map(|key| Some((key.public_key.clone(), Value::Int(key.expires_at?))));
    Value::Dict(HashMap::from([
        ("authid".into(), Value::Str(account.email.clone())),
        ("authrole".into(), Value::Str(role.into())),
        ("authorized_keys".into(), Value::List(keys.collect())),
        ("key_expires_at".into(), Value::Dict(expiries.collect())),
    ]))
}

#[async_trait::async_trait]
impl AsyncAuthenticator for ResourceRealms {
    fn methods(&self, _realm: &str, _authid: &str) -> Vec<String> {
        let mut methods = vec!["cryptosign".to_owned()];
        if self.passwords {
            methods.push("wampcra".into());
        }
        if self.ticket.is_some() {
            methods.push("ticket".into());
        }
        methods
    }

    async fn authenticate(&self, request: &AuthRequest) -> std::result::Result<AuthResponse, Error> {
        let resource = self.resource(&request.realm).await?;
        if request.method == "ticket" {
            return self.check_ticket(request).await;
        }
        let own_key = request.public_key.as_deref();
        if request.method == "cryptosign" && own_key.is_some_and(|key| key.eq_ignore_ascii_case(&resource.public_key)) {
            if !request.authid.is_empty() && request.authid != resource.authid {
                return Err(denied());
            }
            return Ok(AuthResponse::new(resource.authid, RESOURCE_ROLE));
        }
        if request.method == "wampcra" && !self.passwords {
            return Err(denied());
        }
        let (account, cra, key_role) = match self.sign_in.account(request).await? {
            (account, Credential::Password(cra)) => (account, Some(cra), None),
            (account, Credential::Key(None)) => (account, None, None),
            // Let in with its own role, where its account has access.
            (account, Credential::Key(Some(role))) if self.key_roles.contains(&role) => (account, None, Some(role)),
            // Granted for one purpose on the IAM realm, not to reach resources.
            (_, Credential::Key(Some(_))) => return Err(denied()),
        };
        let role = self.sign_in.iam.role(&resource, &account).await.map_err(|error| {
            tracing::warn!("IAM role lookup failed: {error}");
            denied()
        })?;
        // A closed realm is reported by `resolve`, once the account has proven itself.
        let role = role.ok_or_else(denied)?;
        Ok(response(account, key_role.as_deref().unwrap_or(role.as_str()), cra))
    }
}

#[async_trait::async_trait]
impl RealmResolver for ResourceRealms {
    fn handles(&self, realm: &str) -> bool {
        uuid::Uuid::parse_str(realm).is_ok()
    }

    async fn resolve(&self, details: &SessionDetails) -> std::result::Result<(), Error> {
        if details.auth_role != RESOURCE_ROLE {
            return Err(Error::with_reason(RESOURCE_OFFLINE, "the resource is offline"));
        }
        let resource = self.resource(&details.realm).await?;
        if resource.authid != details.authid {
            return Err(denied());
        }
        // Finish opening the realm even if the router times out.
        let me = self.me.upgrade().ok_or_else(denied)?;
        tokio::spawn(me.open(details.realm.clone()))
            .await
            .map_err(|_| denied())?
    }
}

struct RouterEvents {
    router: Router,
    /// Set once the service exists, which needs these events first.
    iam: OnceLock<Weak<Iam>>,
    iam_realm: String,
    publisher: EventPublisher,
    sessions: ResourceSessions,
    deleted: DeletedRealms,
    prefix: String,
}

impl RouterEvents {
    /// The realms IAM signs accounts in to: its own and the open resource realms.
    fn realms(&self) -> Vec<String> {
        let mut realms: Vec<_> = self.sessions.0.lock().unwrap().keys().cloned().collect();
        realms.push(self.iam_realm.clone());
        realms
    }

    async fn keys_changed(&self, account: &Account) {
        let Some(iam) = self.iam.get().and_then(Weak::upgrade) else {
            return;
        };
        let resources = iam.resources(&account.email).await.unwrap_or_default();
        for (resource, role) in resources {
            self.publish_change(&resource, account, Some(role)).await;
        }
    }

    async fn publish_change(&self, resource: &Resource, account: &Account, role: Option<Role>) {
        let session = self.sessions.0.lock().unwrap().get(&resource.realm).cloned();
        if let Some(session) = session {
            let role = role.map_or(Value::Null, |role| Value::Str(role.as_str().into()));
            let _ = session
                .publish(&format!("{}.resource.access.on_change", self.prefix))
                .args(vec![Value::Str(account.email.clone()), role])
                .await;
        }
    }

    fn end_sessions(&self, realms: &[String], ended: impl Fn(&SessionDetails) -> bool) {
        for realm in realms {
            let Ok(sessions) = self.router.sessions(realm) else {
                continue;
            };
            for session in sessions.iter().filter(|session| ended(session)) {
                let _ = self
                    .router
                    .kill_session(realm, session.id, "wamp.close.authentication_revoked");
            }
        }
    }

    fn account_sessions(&self, realms: &[String], email: &str, key: Option<&str>) {
        self.end_sessions(realms, |session| {
            session.authid == email
                && !matches!(session.auth_method.as_str(), "internal" | ROUTER_AUTH_METHOD)
                && key.is_none_or(|key| session.auth_extra.get("pubkey") == Some(&Value::Str(key.into())))
        });
    }
}

#[async_trait::async_trait]
impl Events for RouterEvents {
    async fn principal_added(&self, account: &Account, principal: &Principal) {
        self.keys_changed(account).await;
        self.publisher.principal_added(account, principal).await;
    }

    async fn principal_removed(&self, account: &Account, principal: &Principal) {
        self.account_sessions(&self.realms(), &account.email, Some(&principal.public_key));
        self.keys_changed(account).await;
        self.publisher.principal_removed(account, principal).await;
    }

    /// Its access elsewhere was reported as revoked before this.
    async fn account_deleted(&self, account: &Account, principals: &[Principal]) {
        self.account_sessions(&self.realms(), &account.email, None);
        self.publisher.account_deleted(account, principals).await;
    }

    async fn resource_updated(&self, old: &Resource, new: &Resource) {
        if old.public_key != new.public_key {
            self.end_sessions(std::slice::from_ref(&old.realm), |session| {
                session.auth_role == RESOURCE_ROLE
            });
        }
    }

    async fn resource_deleted(&self, resource: &Resource) {
        self.deleted.remember(&resource.realm);
        self.sessions.0.lock().unwrap().remove(&resource.realm);
        let _ = self.router.remove_realm(&resource.realm);
        self.publisher.resource_deleted(resource).await;
    }

    async fn access_changed(&self, resource: &Resource, account: &Account, role: Option<Role>) {
        self.account_sessions(std::slice::from_ref(&resource.realm), &account.email, None);
        self.publish_change(resource, account, role).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Codes(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl Sender for Codes {
        async fn send(&self, message: Message) -> std::result::Result<(), String> {
            if let Message::Code { code, .. } = message {
                self.0.lock().unwrap().push(code);
            }
            Ok(())
        }
    }

    /// Resource realms on a router with no IAM events, as a deletion whose event found no realm
    /// to remove leaves them, and a machine's resource.
    async fn realms(grace: u64) -> (Arc<ResourceRealms>, Arc<Iam>, Resource) {
        let router = Router::new();
        router.add_realm("iam", RealmConfig::default()).unwrap();
        let control = router
            .connect_own("iam", "xconn-iam", IAM_ROLE, Box::new(Codec::Json))
            .await
            .unwrap();
        let events = Arc::new(RouterEvents {
            router: router.clone(),
            iam: OnceLock::new(),
            iam_realm: "iam".into(),
            publisher: EventPublisher::new(control.clone(), Some("io.xconn.iam")),
            sessions: ResourceSessions::default(),
            deleted: DeletedRealms::default(),
            prefix: "io.xconn.iam".into(),
        });
        let codes = Arc::new(Codes::default());
        let iam = Iam::new(Arc::new(store::MemoryStore::new()), codes.clone(), Default::default());
        let iam = Arc::new(iam.with_events(events.clone()));
        let _ = events.iam.set(Arc::downgrade(&iam));
        iam.create_account("alice@example.com", "Alice", None).await.unwrap();
        let code = codes.0.lock().unwrap().pop().unwrap();
        iam.verify_account("alice@example.com", &code, None).await.unwrap();
        let resource = iam
            .create_resource("alice@example.com", "laptop", "machine-1", &"c1".repeat(32))
            .await
            .unwrap();
        let config = IamResources {
            grace,
            roles: Vec::new(),
            ticket: None,
            forward: Vec::new(),
            meta_api: false,
            key_roles: Vec::new(),
        };
        let sign_in = Arc::new(SignIn {
            iam: iam.clone(),
            attempts: Mutex::default(),
        });
        let realms = ResourceRealms::new(router, control, sign_in, &config, &events, false).unwrap();
        (realms, iam, resource)
    }

    #[tokio::test]
    async fn a_realm_opened_while_its_resource_is_deleted_closes() {
        let (realms, iam, resource) = realms(30).await;
        iam.delete_resource("alice@example.com", resource.id).await.unwrap();
        let opened = realms.clone().open(resource.realm.clone()).await.unwrap_err();
        assert_eq!(opened.reason.as_deref(), Some(RESOURCE_NOT_FOUND));
        assert!(!realms.router.has_realm(&resource.realm));
        assert!(realms.sessions.0.lock().unwrap().is_empty());
        assert!(realms.gates.lock().unwrap().is_empty());
        assert!(realms.deleted.contains(&resource.realm));
    }

    #[tokio::test]
    async fn a_closed_realm_leaves_nothing_behind() {
        let (realms, _, resource) = realms(1).await;
        realms.clone().open(resource.realm.clone()).await.unwrap();
        assert!(realms.router.has_realm(&resource.realm));
        // A later check, as the leave hook's, runs after the first one closed the realm.
        tokio::time::sleep(Duration::from_millis(500)).await;
        tokio::spawn(realms.clone().close_when_idle(resource.realm.clone()));
        tokio::time::sleep(Duration::from_millis(1800)).await;
        assert!(!realms.router.has_realm(&resource.realm));
        assert!(realms.gates.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn logins_name_the_account_but_not_for_the_resource_itself() {
        let (realms, iam, resource) = realms(30).await;
        let key = "a1".repeat(32);
        iam.grant_principal("alice@example.com", &key, None, None)
            .await
            .unwrap();
        let login = async |key: &str| {
            let request = AuthRequest {
                realm: resource.realm.clone(),
                method: "cryptosign".into(),
                authid: String::new(),
                extra: HashMap::new(),
                ticket: None,
                public_key: Some(key.into()),
            };
            realms.authenticate(&request).await.unwrap()
        };
        let alice = login(&key).await;
        assert_eq!(alice.authid, "alice@example.com");
        assert_eq!(alice.account, Some(resource.owner_id.to_string()));
        assert_eq!(login(&resource.public_key).await.account, None);
    }

    #[tokio::test]
    async fn a_deleted_realm_is_refused_without_the_store() {
        let (realms, _, resource) = realms(30).await;
        assert!(realms.resource(&resource.realm).await.is_ok());
        // Still in the store: only the record of its deletion refuses it.
        realms.deleted.remember(&resource.realm);
        let refused = realms.resource(&resource.realm).await.unwrap_err();
        assert_eq!(refused.reason.as_deref(), Some(RESOURCE_NOT_FOUND));
    }
}
