use super::config::{Authenticators, IAM_ROLE, IamConfig, IamResources, IamSender, IamStore, Result};
use super::logging::LIFECYCLE;
use super::rpc_authentication::PasswordAttempts;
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
    Invocation, JSONSerializerSpec, Result as RpcResult, Value,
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
            IamStore::Memory => {
                tracing::warn!(target: LIFECYCLE, "IAM accounts are kept in memory and lost when the router stops");
                Arc::new(store::MemoryStore::new())
            }
            IamStore::Sqlite(path) => Arc::new(store::SqliteStore::open_file(path).await?),
            IamStore::Postgres { url, schema } => Arc::new(store::PgStore::connect(url, schema.as_deref()).await?),
        };
        let session = router
            .connect_own(&config.realm, "xconn-iam", IAM_ROLE, Box::new(JSONSerializerSpec))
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
        let resource_sessions = ResourceSessions::default();
        let events = Arc::new(RouterEvents {
            router: router.clone(),
            iam: OnceLock::new(),
            iam_realm: config.realm.clone(),
            publisher: EventPublisher::new(session.clone(), Some(&prefix)),
            sessions: resource_sessions.clone(),
            prefix: prefix.clone(),
        });
        let iam = Iam::new(store, sender, xconn_iam::Config::default()).with_events(events.clone());
        let iam = Arc::new(iam);
        let _ = events.iam.set(Arc::downgrade(&iam));
        let roles = Roles {
            account: config.role.clone(),
            password: config.password_role.clone(),
            service: config.service_role.clone(),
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
            }),
        )?;
        if let Some(resources) = config.resources {
            router.set_realm_resolver(ResourceRealms::new(
                router.clone(),
                session,
                sign_in,
                &resources,
                prefix,
                resource_sessions,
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
    /// For a password, also the key its proof is checked with.
    async fn account(&self, request: &AuthRequest) -> std::result::Result<(Account, Option<CRAKey>), Error> {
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
                // Counted only for real accounts, so made-up emails can't fill the table and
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
                Ok((account, Some(key)))
            }
            "cryptosign" => {
                let key = request.public_key.as_deref().ok_or_else(denied)?;
                let (account, _) = self
                    .iam
                    .principal_for_login(key)
                    .await
                    .map_err(failed)?
                    .ok_or_else(denied)?;
                // A client may leave authid out; one it names must be the key's account.
                if !request.authid.is_empty() && request.authid.trim().to_lowercase() != account.email {
                    return Err(denied());
                }
                Ok((account, None))
            }
            _ => Err(denied()),
        }
    }
}

fn response(account: Account, role: &str, cra: Option<CRAKey>) -> AuthResponse {
    let mut response = AuthResponse::new(account.email, role);
    response.cra = cra;
    response
}

struct IamAuthenticator {
    sign_in: Arc<SignIn>,
    local: Authenticators,
    role: String,
    password_role: String,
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
        let (account, cra) = self.sign_in.account(request).await?;
        let role = if cra.is_some() { &self.password_role } else { &self.role };
        Ok(response(account, role, cra))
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
    grace: Duration,
    prefix: String,
    sessions: ResourceSessions,
    /// False when a password alone only signs in to get a key.
    passwords: bool,
    /// Per realm, serializes opening and closing it, and holds when its machine last joined.
    gates: Mutex<HashMap<String, Arc<tokio::sync::Mutex<Instant>>>>,
}

impl ResourceRealms {
    fn new(
        router: Router,
        control: Session,
        sign_in: Arc<SignIn>,
        config: &IamResources,
        prefix: String,
        sessions: ResourceSessions,
        passwords: bool,
    ) -> Result<Arc<Self>> {
        let mut roles = HashMap::new();
        for role in &config.roles {
            roles.insert(role.name.clone(), role.rules(None)?);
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
            grace: Duration::from_secs(config.grace),
            prefix,
            sessions,
            passwords,
            gates: Mutex::default(),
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
        if !self.router.has_realm(&realm) {
            self.create(&realm).await?;
        }
        drop(joined_at);
        tokio::spawn(self.clone().close_when_idle(realm));
        Ok(())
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
                .connect_own(realm, "xconn-iam", IAM_ROLE, Box::new(JSONSerializerSpec))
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
        let gate = self.gate(&realm);
        let joined_at = gate.lock().await;
        // A later join checks back itself.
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
        }
    }

    async fn serve_access_keys(&self, session: &Session, realm: &str) -> std::result::Result<(), xconn::Error> {
        let iam = self.sign_in.iam.clone();
        let realm = realm.to_owned();
        let registered = session
            .register(&format!("{}.resource.access.keys", self.prefix), move |_| {
                let (iam, realm) = (iam.clone(), realm.clone());
                async move { access_keys(&iam, &realm).await }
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
        // A ticket can't make its holder the resource, or an account's role on it.
        let guest = !matches!(role.as_str(), RESOURCE_ROLE | IAM_ROLE | "owner" | "admin" | "member");
        if *authid != request.authid || !guest || !self.roles.contains_key(role) {
            return Err(denied());
        }
        Ok(AuthResponse::new(authid, role))
    }

    async fn resource(&self, realm: &str) -> std::result::Result<Resource, Error> {
        let resource = self.sign_in.iam.resource_for_realm(realm).await.map_err(|error| {
            tracing::warn!("IAM resource lookup failed: {error}");
            denied()
        })?;
        // Said before any proof: a deleted resource has no key left to prove itself with. It
        // tells only someone who knows the realm's random name that no resource has it.
        resource.ok_or_else(|| Error::with_reason(RESOURCE_NOT_FOUND, "no such resource"))
    }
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

async fn access_keys(iam: &Iam, realm: &str) -> RpcResult {
    let keys = match iam.resource_for_realm(realm).await {
        Ok(Some(resource)) => iam.access_keys(&resource).await,
        Ok(None) => Ok(Vec::new()),
        Err(error) => Err(error),
    };
    match keys {
        Ok(keys) => RpcResult::arg(Value::List(keys.iter().map(access_entry).collect())),
        Err(error) => RpcResult::error(error.uri),
    }
}

fn access_entry((account, role, principals): &(Account, Role, Vec<Principal>)) -> Value {
    let keys = principals.iter().map(|key| Value::Str(key.public_key.clone()));
    let expiries = principals
        .iter()
        .filter_map(|key| Some((key.public_key.clone(), Value::Int(key.expires_at?))));
    Value::Dict(HashMap::from([
        ("authid".into(), Value::Str(account.email.clone())),
        ("authrole".into(), Value::Str(role.as_str().into())),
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
        let (account, cra) = self.sign_in.account(request).await?;
        let role = self.sign_in.iam.role(&resource, &account).await.map_err(|error| {
            tracing::warn!("IAM role lookup failed: {error}");
            denied()
        })?;
        // A closed realm is reported by `resolve`, once the account has proven itself.
        let role = role.ok_or_else(denied)?;
        Ok(response(account, role.as_str(), cra))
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
        // Spawned so the router's timeout can't stop it halfway through opening the realm.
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
        self.sessions.0.lock().unwrap().remove(&resource.realm);
        let _ = self.router.remove_realm(&resource.realm);
    }

    async fn access_changed(&self, resource: &Resource, account: &Account, role: Option<Role>) {
        self.account_sessions(std::slice::from_ref(&resource.realm), &account.email, None);
        self.publish_change(resource, account, role).await;
    }
}
