//! Named discovery and direct connection establishment.
use crate::{
    wamp::{Destination, Provider, SignalingConfig, Timeouts, WebRTCSession, connect_to},
    webrtc::peer_connection::RTCIceServer,
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::watch;
use xconn::wampproto::messages::schema::WireValue;
use xconn::{
    Client, Codec, Error, Result as RpcResult, Serializer, Value,
    wampproto::authenticators::authenticator::ClientAuthenticator,
    {
        router::{RealmConfig, Router},
        services::peer::{Connector, ManagedConnection, RetryPolicy},
        session::Session,
    },
};

fn namespace(name: &str) -> Result<String, Error> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(Error::new(
            "peer names must contain only ASCII letters, digits, underscores and hyphens",
        ));
    }
    Ok(format!("io.xconn.peer.{name}"))
}

/// An embedded router and its trusted application session. Session methods, such as
/// `register` and `publish`, act on the embedded router.
///
/// Share a peer between tasks with `Arc<Peer>`. `Peer` is not `Clone`, so `peer.clone()` returns
/// only the application session, which does not keep the peer open.
pub struct Peer {
    router: Router,
    session: Session,
    shutdown: watch::Sender<bool>,
}

impl Peer {
    pub async fn new(realm: &str, config: RealmConfig) -> Result<Self, Error> {
        if !config.roles.contains_key("trusted") && config.authorizer.is_none() {
            return Err(Error::new(
                "the peer application session requires the trusted role or a custom authorizer",
            ));
        }
        let router = Router::new();
        router.add_realm(realm, config)?;
        let session = router
            .connect_internal(realm, "peer", "trusted", Box::new(Codec::Cbor))
            .await?;
        Ok(Self {
            router,
            session,
            shutdown: watch::channel(false).0,
        })
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    /// Advertise this peer under a name in the signaling realm.
    pub async fn expose(&self, signaling: &Session, name: &str) -> Result<Endpoint, Error> {
        self.expose_with_config(signaling, name, Config::default()).await
    }

    pub async fn expose_with_config(&self, signaling: &Session, name: &str, config: Config) -> Result<Endpoint, Error> {
        if *self.shutdown.borrow() {
            return Err(Error::new("peer is closed"));
        }
        let start = Endpoint::start(
            signaling.clone(),
            self.router.clone(),
            self.session.details().realm(),
            name,
            config,
            Some(&self.shutdown),
        );
        tokio::select! {
            biased;
            _ = self.session.wait_disconnect() => Err(Error::new("peer session disconnected")),
            result = start => {
                // Shutdown can win while the last registration is being installed.
                if *self.shutdown.borrow() {
                    return Err(Error::new("peer is closed"));
                }
                result
            },
        }
    }

    /// Stop all advertisements and disconnect sessions on the embedded router.
    pub async fn close(&self) {
        self.shutdown.send_replace(true);
        self.router.close();
        self.shutdown.closed().await;
    }

    /// Same as `close`. Leaving only the application session would keep advertising a peer
    /// without its procedures.
    pub async fn leave(&self) {
        self.close().await;
    }
}

impl std::ops::Deref for Peer {
    type Target = Session;

    fn deref(&self) -> &Session {
        &self.session
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
        self.router.close();
    }
}

/// Direct connections using the client's own serializer and WAMP credentials.
pub trait PeerClient: Sized {
    fn connect_peer(self, signaling: &Session, name: &str) -> impl Future<Output = Result<Session, Error>> + Send;
    fn connect_peer_with_config(
        self,
        signaling: &Session,
        name: &str,
        config: Config,
    ) -> impl Future<Output = Result<Session, Error>> + Send;
}

impl PeerClient for Client {
    async fn connect_peer(self, signaling: &Session, name: &str) -> Result<Session, Error> {
        self.connect_peer_with_config(signaling, name, Config::default()).await
    }

    async fn connect_peer_with_config(self, signaling: &Session, name: &str, config: Config) -> Result<Session, Error> {
        let (serializer, auth) = self.into_peer_settings()?;
        let direct = tokio::time::timeout(
            config.retry.connect_timeout,
            dial(signaling, name, &config, serializer, auth),
        )
        .await
        .map_err(|_| Error::new("peer connection timed out"))??;
        Ok(direct.into_session())
    }
}

#[derive(Clone)]
pub struct Config {
    pub ice_servers: Vec<RTCIceServer>,
    pub retry: RetryPolicy,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            ice_servers: vec![RTCIceServer {
                urls: vec!["stun:stun.l.google.com:19302".into()],
                ..Default::default()
            }],
            retry: RetryPolicy::default(),
        }
    }
}

impl Config {
    /// Look up the ICE servers in the background. Call it before connecting to the hub, so a slow
    /// DNS answer does not hold up the first direct connection.
    pub fn look_up_servers(&self) {
        crate::runtime::look_up_early(&self.ice_servers);
    }

    fn signaling(&self, prefix: &str, provider: bool) -> SignalingConfig {
        let mut config = SignalingConfig {
            offer_procedure: format!("{prefix}.offer"),
            remote_candidates_topic: format!("{prefix}.answerer_candidates"),
            local_candidates_topic: format!("{prefix}.offerer_candidates"),
            ice_servers: self.ice_servers.clone(),
        };
        if provider {
            std::mem::swap(&mut config.remote_candidates_topic, &mut config.local_candidates_topic);
        }
        config
    }

    fn timeouts(&self) -> Timeouts {
        Timeouts {
            connect: self.retry.connect_timeout,
            ..Default::default()
        }
    }
}

/// Discover a named peer in the signaling realm and authenticate a separate session.
/// The caller bounds the complete attempt, including discovery.
pub async fn dial(
    hub: &Session,
    name: &str,
    config: &Config,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
) -> Result<WebRTCSession, Error> {
    Dialer::new(hub.clone(), name, config.clone())?
        .dial(serializer, auth)
        .await
}

/// Reuse one dialer across retries. After a failure, it checks discovery before setting up ICE
/// again, so an absent, forbidden or own endpoint only costs a call.
pub struct Dialer {
    hub: Session,
    prefix: String,
    config: Config,
    failed: AtomicBool,
}

impl Dialer {
    pub fn new(hub: Session, name: &str, config: Config) -> Result<Self, Error> {
        Ok(Self {
            hub,
            prefix: namespace(name)?,
            config,
            failed: AtomicBool::new(false),
        })
    }

    pub async fn dial(
        &self,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn ClientAuthenticator + Send + Sync>,
    ) -> Result<WebRTCSession, Error> {
        if self.failed.load(Ordering::Relaxed) {
            crate::wamp::resolve_peer(&self.hub, &self.prefix).await?;
        }
        let result = connect_to(
            &self.hub,
            self.config.signaling(&self.prefix, false),
            Destination::Peer(&self.prefix),
            serializer,
            auth,
            self.config.timeouts(),
        )
        .await;
        self.failed.store(result.is_err(), Ordering::Relaxed);
        result
    }
}

pub(crate) fn peer_realm(hub: &Session, args: &[Value]) -> Result<String, Error> {
    if args.get(1).and_then(Value::integer) == Some(hub.details().id()) {
        return Err(Error::new("realm endpoint belongs to this session"));
    }
    if args.first() != Some(&Value::Str("webrtc".into())) {
        return Err(Error::new("realm does not advertise a supported direct transport"));
    }
    match args.get(2) {
        Some(Value::Str(realm)) => Ok(realm.clone()),
        _ => Err(Error::new("missing peer realm")),
    }
}

/// Construct a managed caller. Factories supply fresh authentication/serialization
/// state for each retry; discovery and all networking remain in Rust.
pub fn connect_managed<S, A>(
    hub: Session,
    name: &str,
    config: Config,
    serializer: S,
    authenticator: A,
) -> Result<ManagedConnection<WebRTCSession>, Error>
where
    S: Fn() -> Result<Box<dyn Serializer>, Error> + Send + Sync + 'static,
    A: Fn() -> Result<Box<dyn ClientAuthenticator + Send + Sync>, Error> + Send + Sync + 'static,
{
    let policy = config.retry;
    let dialer = Arc::new(Dialer::new(hub.clone(), name, config)?);
    let serializer = Arc::new(serializer);
    let authenticator = Arc::new(authenticator);
    let connector: Connector<WebRTCSession> = Arc::new(move || {
        let (dialer, serializer, authenticator) = (dialer.clone(), serializer.clone(), authenticator.clone());
        Box::pin(async move { dialer.dial(serializer()?, authenticator()?).await })
    });
    ManagedConnection::start(hub, connector, policy)
}

/// Owns the standard capability registration and WebRTC provider. Application
/// procedures, bridges, credentials and realm permissions remain application policy.
#[must_use = "dropping the endpoint withdraws the peer"]
pub struct Endpoint {
    stop: watch::Sender<bool>,
    done: watch::Receiver<bool>,
    standalone: bool,
}

impl Endpoint {
    /// Adapter for bindings that own a standalone router and its connections.
    pub async fn for_router(signaling: Session, name: &str, router: Router, config: Config) -> Result<Self, Error> {
        let realm = signaling.details().realm();
        Self::start(signaling, router, realm, name, config, None).await
    }

    async fn start(
        signaling: Session,
        router: Router,
        realm: String,
        name: &str,
        config: Config,
        shutdown: Option<&watch::Sender<bool>>,
    ) -> Result<Self, Error> {
        let prefix = namespace(name)?;
        let capability = vec![
            Value::Str("webrtc".into()),
            Value::Int(signaling.details().id()),
            Value::Str(realm),
        ];
        let provider = Provider::start_advertising(
            signaling.clone(),
            router,
            config.signaling(&prefix, true),
            config.timeouts(),
            Some(capability.clone()),
        )
        .await?;
        let registered = signaling
            .register(&format!("{prefix}.resolve"), move |_| {
                let capability = capability.clone();
                async move { RpcResult::args(capability) }
            })
            .send()
            .await?;
        if let Some(error) = registered.error {
            provider.close().await;
            return Err(Error::application(error));
        }
        let registration = registered.registration_id;
        let (stop, mut stopping) = watch::channel(false);
        let (finished, done) = watch::channel(false);
        // Only running endpoint workers participate in the shutdown barrier.
        // The caller may stop polling the setup future at any await point.
        let shutdown = shutdown.map(watch::Sender::subscribe);
        let standalone = shutdown.is_none();
        // The worker owns cleanup even if the caller cancels close().
        tokio::spawn(async move {
            let mut shutdown = shutdown.unwrap_or_else(|| stopping.clone());
            loop {
                let raw = tokio::select! {
                    _ = shutdown.wait_for(|v| *v) => break,
                    _ = stopping.changed() => break,
                    _ = signaling.wait_disconnect() => break,
                    raw = provider.accept_raw() => raw,
                };
                let Some(raw) = raw else { break };
                let _ = raw.channel.close().await;
            }

            let unregister = provider.withdraw();
            let cleanup = async {
                let requests = async {
                    let _ = tokio::join!(unregister, signaling.unregister(registration));
                };
                let _ = tokio::time::timeout(std::time::Duration::from_secs(2), requests).await;
                finished.send_replace(true);
            };
            // A stalled hub must not prevent local connection teardown.
            let drain = async {
                loop {
                    let raw = tokio::select! {
                        _ = shutdown.wait_for(|v| *v) => break,
                        _ = provider.wait_idle() => break,
                        raw = provider.accept_raw() => raw,
                    };
                    let Some(raw) = raw else { break };
                    let _ = raw.channel.close().await;
                }
                provider.close_connections().await;
            };
            tokio::join!(cleanup, drain);
        });
        Ok(Self { stop, done, standalone })
    }

    /// Withdraw the name. Sessions accepted by a Peer live until disconnected.
    pub async fn close(&self) {
        self.stop.send_replace(true);
        if self.standalone {
            // Withdrawal can precede shutdown when signaling is lost.
            self.stop.closed().await;
        } else {
            self.closed().await;
        }
    }

    /// Wait for withdrawal, including loss of the signaling session.
    pub async fn closed(&self) {
        let mut done = self.done.clone();
        let _ = done.wait_for(|done| *done).await;
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}
