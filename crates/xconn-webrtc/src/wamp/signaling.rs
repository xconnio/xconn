//! WAMP signaling registrations, ICE delivery and connection setup.
use super::{
    Codec, Connection, ConnectionGuard, DataChannel, Error, RawChannel, Router, Session, Timeouts, WebRTCSession,
    serve_connection_configured,
};
use std::sync::Arc;
use xconn::{Serializer, wampproto::authenticators::authenticator::ClientAuthenticator};

struct TaskGuard(Option<tokio::task::JoinHandle<()>>);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

struct SubscriptionGuard {
    signaling: Session,
    id: Option<i64>,
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        let signaling = self.signaling.clone();
        let Some(id) = self.id else {
            return;
        };

        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = signaling.unsubscribe(id).await;
            });
        }
    }
}

// Runs for the life of the connection: an ICE restart gathers a new generation of candidates.
async fn publish_candidates(connection: Connection, signaling: Session, topic: String, id: String) {
    while let Some(candidate) = connection.next_candidate().await {
        if publish_candidate(&signaling, &topic, &id, candidate).await.is_err() {
            break;
        }
    }
}

async fn publish_candidate(
    signaling: &Session,
    topic: &str,
    id: &str,
    candidate: IceCandidate,
) -> std::result::Result<(), Error> {
    let Ok(json) = serde_json::to_string(&candidate) else {
        return Ok(());
    };
    signaling.publish(topic).arg(id).arg(json).send().await?;
    Ok(())
}

/// ICE restarts are offered here, next to the offer procedure they belong to.
fn restart_procedure(offer_procedure: &str) -> String {
    format!("{offer_procedure}.restart")
}

/// How long ICE stays disconnected before the offerer restarts it, and between attempts.
const RESTART_DELAY: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone)]
pub struct SignalingConfig {
    pub offer_procedure: String,
    pub remote_candidates_topic: String,
    pub local_candidates_topic: String,
    pub ice_servers: Vec<crate::webrtc::peer_connection::RTCIceServer>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct OfferResponse {
    #[serde(rename = "requestID")]
    pub request_id: String,
    pub answer: crate::Description,
    /// Authorizes ICE restarts of this connection. Absent from providers that cannot restart.
    #[serde(rename = "restartToken", default, skip_serializing_if = "Option::is_none")]
    pub restart_token: Option<String>,
}

#[derive(Clone)]
struct Answered {
    connection: Connection,
    restart_token: String,
}

// Remove the candidate route on cancellation, including while building the answer.
struct CandidateRoute {
    id: String,
    connections: Arc<std::sync::Mutex<std::collections::HashMap<String, Answered>>>,
    ended: Arc<tokio::sync::watch::Sender<()>>,
}

impl Drop for CandidateRoute {
    fn drop(&mut self) {
        self.connections.lock().unwrap().remove(&self.id);
        self.ended.send_replace(());
    }
}

/// Owns provider registrations, peer connections and their worker tasks.
pub struct Provider {
    raw: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<RawChannel>>,
    signaling: Session,
    withdrawn: tokio::sync::watch::Sender<bool>,
    registration: i64,
    restart_registration: Option<i64>,
    subscription: i64,
    connections: Arc<std::sync::Mutex<std::collections::HashMap<String, Answered>>>,
    ended: Arc<tokio::sync::watch::Sender<()>>,
    tasks: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    closed: tokio::sync::watch::Sender<bool>,
    ice_servers: Arc<std::sync::RwLock<Vec<crate::webrtc::peer_connection::RTCIceServer>>>,
}

impl Provider {
    pub async fn start(
        signaling: Session,
        router: Router,
        config: SignalingConfig,
    ) -> std::result::Result<Self, Error> {
        Self::start_with_timeouts(signaling, router, config, Timeouts::default()).await
    }

    pub async fn start_with_timeouts(
        signaling: Session,
        router: Router,
        config: SignalingConfig,
        timeouts: Timeouts,
    ) -> std::result::Result<Self, Error> {
        Self::start_advertising(signaling, router, config, timeouts, None).await
    }

    pub(crate) async fn start_advertising(
        signaling: Session,
        router: Router,
        config: SignalingConfig,
        timeouts: Timeouts,
        capability: Option<Vec<xconn::Value>>,
    ) -> Result<Self, Error> {
        let timeouts = timeouts.validate()?;
        let connections = Arc::new(std::sync::Mutex::new(
            std::collections::HashMap::<String, Answered>::new(),
        ));
        let candidates = connections.clone();
        let sub = signaling
            .subscribe(&config.remote_candidates_topic, move |event| {
                let connections = candidates.clone();
                async move {
                    if let [xconn::Value::Str(id), xconn::Value::Str(json), ..] = event.args.as_slice() {
                        let connection = connections.lock().unwrap().get(id).map(|peer| peer.connection.clone());

                        if let (Some(connection), Ok(candidate)) = (connection, serde_json::from_str(json)) {
                            let _ = connection.add_candidate(candidate).await;
                        }
                    }
                }
            })
            .send()
            .await?;
        if let Some(error) = sub.error {
            return Err(Error::new(error.uri));
        }

        let mut subscription = SubscriptionGuard {
            signaling: signaling.clone(),
            id: Some(sub.subscription_id),
        };
        let (raw_tx, raw) = tokio::sync::mpsc::channel(64);
        let withdrawn = tokio::sync::watch::channel(false).0;
        let offers = withdrawn.clone();
        let stored = connections.clone();
        let ended = Arc::new(tokio::sync::watch::channel(()).0);
        let ending = ended.clone();
        let tasks = Arc::new(std::sync::Mutex::new(Vec::new()));
        let workers = tasks.clone();
        let publisher = signaling.clone();
        let settings = config.clone();
        let ice_servers = Arc::new(std::sync::RwLock::new(config.ice_servers.clone()));
        let servers = ice_servers.clone();
        let restart_available = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let advertise_restart = restart_available.clone();
        let registration = signaling
            .register_context(
                config.offer_procedure.clone(),
                std::collections::HashMap::new(),
                move |context| {
                    let offers = offers.clone();
                    let discovery = context.invocation.args.get(1).and_then(|_| capability.clone());
                    let advertise_restart = advertise_restart.load(std::sync::atomic::Ordering::Acquire);
                    let connections = stored.clone();
                    let raw = raw_tx.clone();
                    let router = router.clone();
                    let config = settings.clone();
                    let publisher = publisher.clone();
                    let workers = workers.clone();
                    let ending = ending.clone();
                    let ice_servers = servers.read().unwrap().clone();
                    async move {
                        let offer = match context.invocation.args.first() {
                            Some(xconn::Value::Str(json)) => serde_json::from_str::<crate::Description>(json),
                            _ => return xconn::Result::error("wamp.error.invalid_argument"),
                        };
                        let Ok(offer) = offer else {
                            return xconn::Result::error("wamp.error.invalid_argument");
                        };
                        let mut stopped = offers.subscribe();
                        if *stopped.borrow() {
                            return xconn::Result::error("wamp.error.no_such_procedure");
                        }
                        // Reject a self-dial before allocating a peer or starting ICE.
                        if let Some(info) = &discovery
                            && info.get(1) == context.invocation.args.get(1)
                        {
                            return xconn::Result::args(
                                std::iter::once(xconn::Value::Null).chain(info.clone()).collect(),
                            );
                        }
                        let initial_codec = match context.invocation.kwargs.get("wamp_protocol") {
                            Some(xconn::Value::Str(protocol)) => Codec::from_subprotocol(protocol),
                            _ => None,
                        };
                        let operation = async {
                            let connection = Connection::new(ice_servers)
                                .await
                                .map_err(|e| Error::new(e.to_string()))?;
                            let mut cleanup = ConnectionGuard(Some(connection.clone()));
                            let request_id = uuid::Uuid::new_v4().to_string();
                            let restart_token = uuid::Uuid::new_v4().to_string();
                            connections.lock().unwrap().insert(
                                request_id.clone(),
                                Answered {
                                    connection: connection.clone(),
                                    restart_token: restart_token.clone(),
                                },
                            );
                            let route = CandidateRoute {
                                id: request_id.clone(),
                                connections,
                                ended: ending,
                            };
                            // Old callers receive only the final answer. New callers can trickle
                            // as soon as this route exists, even before set_remote finishes.
                            let announce = async {
                                if context.receive_progress() {
                                    context
                                        .send_progress(vec![request_id.clone().into()], Default::default())
                                        .await?;
                                }
                                Ok::<_, Error>(())
                            };
                            let answer = async {
                                tokio::time::timeout(timeouts.connect, connection.answer_trickle(offer))
                                    .await
                                    .map_err(|_| Error::new("WebRTC answer timeout"))?
                                    .map_err(|error| Error::new(error.to_string()))
                            };
                            let (mut answer, ()) = tokio::try_join!(answer, announce)?;
                            connection.bundle_candidates(&mut answer).await;
                            tracing::debug!(candidates = answer.candidates.len(), "WebRTC answer ready");
                            // Serialize the commit with withdrawal. No await while holding the guard.
                            let withdrawn = offers.borrow();
                            if *withdrawn {
                                return Err(Error::new("provider withdrawn"));
                            }
                            let serving = connection.clone();
                            workers.lock().unwrap().push(tokio::spawn(async move {
                                let _route = route;
                                let _cleanup = ConnectionGuard(Some(serving.clone()));

                                if serving.wait_connected(timeouts.connect).await.is_ok() {
                                    let _ = serve_connection_configured(
                                        router,
                                        serving,
                                        Some(raw),
                                        timeouts,
                                        initial_codec,
                                    )
                                    .await;
                                }
                            }));
                            let trickle = connection.clone();
                            let id = request_id.clone();
                            workers.lock().unwrap().retain(|task| !task.is_finished());
                            workers.lock().unwrap().push(tokio::spawn(publish_candidates(
                                trickle,
                                publisher,
                                config.local_candidates_topic,
                                id,
                            )));
                            cleanup.0 = None;
                            serde_json::to_string(&OfferResponse {
                                request_id,
                                answer,
                                restart_token: advertise_restart.then_some(restart_token),
                            })
                            .map_err(|e| Error::new(e.to_string()))
                        };

                        let result = tokio::select! {
                            biased;
                            _ = stopped.changed() => return xconn::Result::error("wamp.error.no_such_procedure"),
                            result = operation => result,
                        };
                        match result {
                            Ok(response) => {
                                let mut args = vec![xconn::Value::Str(response)];
                                if let Some(info) = discovery {
                                    args.extend(info);
                                }
                                match initial_codec {
                                    Some(codec) => xconn::Result::new(
                                        args,
                                        std::collections::HashMap::from([(
                                            "wamp_protocol".into(),
                                            codec.subprotocol().into(),
                                        )]),
                                    ),
                                    None => xconn::Result::args(args),
                                }
                            }
                            Err(_) => xconn::Result::error("wamp.error.runtime_error"),
                        }
                    }
                },
            )
            .await?;
        if let Some(error) = registration.error {
            return Err(Error::new(error.uri));
        }
        // Own the offer registration before the next await so cancelled setup
        // withdraws it and closes any connections it has already accepted.
        subscription.id = None;
        let mut provider = Self {
            raw: tokio::sync::Mutex::new(raw),
            signaling,
            withdrawn,
            registration: registration.registration_id,
            restart_registration: None,
            subscription: sub.subscription_id,
            connections,
            ended,
            tasks,
            closed: tokio::sync::watch::channel(false).0,
            ice_servers,
        };
        provider.restart_registration =
            Self::register_restart(&provider.signaling, &config, provider.connections.clone(), timeouts).await;
        restart_available.store(
            provider.restart_registration.is_some(),
            std::sync::atomic::Ordering::Release,
        );
        Ok(provider)
    }

    /// Answer ICE restarts from offerers whose network changed. Optional: without it (an older
    /// router or a realm that does not permit the URI) connections still work, but a network
    /// change ends them as before.
    async fn register_restart(
        signaling: &Session,
        config: &SignalingConfig,
        connections: Arc<std::sync::Mutex<std::collections::HashMap<String, Answered>>>,
        timeouts: Timeouts,
    ) -> Option<i64> {
        let registration = signaling
            .register_context(
                restart_procedure(&config.offer_procedure),
                std::collections::HashMap::new(),
                move |context| {
                    let connections = connections.clone();
                    async move {
                        let [
                            xconn::Value::Str(id),
                            xconn::Value::Str(token),
                            xconn::Value::Str(offer),
                        ] = context.invocation.args.as_slice()
                        else {
                            return xconn::Result::error("wamp.error.invalid_argument");
                        };
                        let peer = connections.lock().unwrap().get(id).cloned();
                        let Some(peer) = peer.filter(|peer| &peer.restart_token == token) else {
                            return xconn::Result::error("wamp.error.not_authorized");
                        };
                        let Ok(offer) = serde_json::from_str::<crate::Description>(offer) else {
                            return xconn::Result::error("wamp.error.invalid_argument");
                        };
                        let answer =
                            tokio::time::timeout(timeouts.handshake, peer.connection.answer_trickle(offer)).await;
                        match answer.map(|answer| answer.map(|answer| serde_json::to_string(&answer))) {
                            Ok(Ok(Ok(answer))) => xconn::Result::arg(answer),
                            _ => xconn::Result::error("wamp.error.runtime_error"),
                        }
                    }
                },
            )
            .await
            .ok()?;
        if registration.error.is_some() {
            return None;
        }
        Some(registration.registration_id)
    }

    /// Configure ICE servers for future connections without disturbing existing peers.
    pub fn update_ice_servers(&self, servers: Vec<crate::webrtc::peer_connection::RTCIceServer>) {
        *self.ice_servers.write().unwrap() = servers;
    }

    /// Waits until no peer connection is left.
    pub async fn wait_idle(&self) {
        // Each pending offer holds a receiver until it commits or is cancelled.
        self.withdrawn.closed().await;
        let mut ended = self.ended.subscribe();
        let _ = ended.wait_for(|_| self.connections.lock().unwrap().is_empty()).await;
    }

    pub async fn accept_raw(&self) -> Option<RawChannel> {
        let mut closed = self.closed.subscribe();
        let mut incoming = tokio::select! {
            biased;
            _ = closed.wait_for(|value| *value) => None,
            channel = async { self.raw.lock().await.recv().await } => channel,
        }?;
        incoming.connection_id = self
            .connections
            .lock()
            .unwrap()
            .iter()
            .find(|(_, peer)| Arc::ptr_eq(&peer.connection.peer, &incoming.connection.peer))
            .map(|(id, _)| id.clone())
            .unwrap_or_default();
        Some(incoming)
    }

    /// Accept an explicit or legacy raw channel, preserving every packet.
    pub async fn accept_channel(&self) -> Option<Arc<DataChannel>> {
        Some(self.accept_raw().await?.into_channel().await)
    }

    // Close admission before callers start draining connections, even when the
    // signaling cleanup future runs concurrently or times out.
    pub(crate) fn withdraw(&self) -> impl Future<Output = ()> + '_ {
        let already_withdrawn = self.withdrawn.send_replace(true);
        async move {
            if already_withdrawn {
                return;
            }
            let restart = async {
                if let Some(id) = self.restart_registration {
                    let _ = self.signaling.unregister(id).await;
                }
            };
            let _ = tokio::join!(
                self.signaling.unregister(self.registration),
                restart,
                self.signaling.unsubscribe(self.subscription),
            );
        }
    }

    pub async fn close(&self) {
        self.closed.send_replace(true);
        let cleanup = self.withdraw();
        tokio::join!(cleanup, self.close_connections());
    }

    pub(crate) async fn close_connections(&self) {
        self.withdrawn.closed().await;
        let peers: Vec<_> = self
            .connections
            .lock()
            .unwrap()
            .drain()
            .map(|(_, peer)| peer.connection)
            .collect();
        for peer in peers {
            let _ = peer.close().await;
        }

        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.closed.send_replace(true);
        let withdrawn = self.withdrawn.send_replace(true);

        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }

        let peers: Vec<_> = self
            .connections
            .lock()
            .unwrap()
            .drain()
            .map(|(_, peer)| peer.connection)
            .collect();
        let signaling = self.signaling.clone();

        let registration = self.registration;
        let restart_registration = self.restart_registration;
        let subscription = self.subscription;

        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if !withdrawn {
                    let _ = signaling.unregister(registration).await;
                    if let Some(registration) = restart_registration {
                        let _ = signaling.unregister(registration).await;
                    }
                    let _ = signaling.unsubscribe(subscription).await;
                }

                for peer in peers {
                    let _ = peer.close().await;
                }
            });
        }
    }
}

/// Connect using the existing Go-compatible WAMP offer/answer and candidate topics.
pub async fn connect(
    signaling: &Session,
    config: SignalingConfig,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
) -> std::result::Result<WebRTCSession, Error> {
    connect_with_timeouts(signaling, config, realm, serializer, auth, Timeouts::default()).await
}

pub async fn connect_with_timeouts(
    signaling: &Session,
    config: SignalingConfig,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
    timeouts: Timeouts,
) -> std::result::Result<WebRTCSession, Error> {
    connect_to(signaling, config, Destination::Realm(realm), serializer, auth, timeouts).await
}

#[derive(Clone, Copy)]
pub(crate) enum Destination<'a> {
    Realm(&'a str),
    #[cfg(feature = "services")]
    Peer(&'a str),
}

#[cfg(feature = "services")]
pub(crate) async fn resolve_peer(hub: &Session, prefix: &str) -> Result<String, Error> {
    let capability = hub.call(&format!("{prefix}.resolve")).send().await?;
    if let Some(error) = capability.error {
        return Err(Error::application(error));
    }
    crate::peer::peer_realm(hub, &capability.args.unwrap_or_default())
}

pub(crate) async fn connect_to(
    signaling: &Session,
    config: SignalingConfig,
    destination: Destination<'_>,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
    timeouts: Timeouts,
) -> Result<WebRTCSession, Error> {
    let timeouts = timeouts.validate()?;
    tokio::time::timeout(
        timeouts.connect,
        connect_inner(signaling, config, destination, serializer, auth, timeouts),
    )
    .await
    .map_err(|_| Error::new("WebRTC connect timeout"))?
}

type IceCandidate = crate::webrtc::peer_connection::RTCIceCandidateInit;

enum RemoteCandidate {
    Candidate(String, IceCandidate),
    Activate(String, tokio::sync::oneshot::Sender<std::result::Result<(), Error>>),
}

// Both buffered and live candidates pass through this one ordered consumer.
// The activation acknowledgement includes draining the pre-answer backlog.
async fn apply_remote_candidates<F, Fut>(
    mut receiver: tokio::sync::mpsc::Receiver<RemoteCandidate>,
    mut apply: F,
) -> std::result::Result<(), Error>
where
    F: FnMut(IceCandidate) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<(), Error>>,
{
    let mut active: Option<String> = None;
    let mut pending = Vec::new();
    while let Some(command) = receiver.recv().await {
        match command {
            RemoteCandidate::Candidate(id, candidate) => {
                if let Some(expected) = &active {
                    if expected == &id {
                        apply(candidate).await?;
                    }
                } else if pending.len() < 256 {
                    pending.push((id, candidate));
                } else {
                    return Err(Error::new("too many pending signaling candidates"));
                }
            }
            RemoteCandidate::Activate(id, ready) => {
                let result = async {
                    if active.is_some() {
                        return Err(Error::new("signaling candidates already activated"));
                    }
                    active = Some(id.clone());
                    for (request, candidate) in pending.drain(..) {
                        if request == id {
                            apply(candidate).await?;
                        }
                    }
                    Ok(())
                }
                .await;
                let failed = result.is_err();
                let _ = ready.send(result);
                if failed {
                    return Err(Error::new("failed to activate signaling candidates"));
                }
            }
        }
    }
    Ok(())
}

// Publishes local candidates and, when ICE stays disconnected (typically after a network
// change), restarts it so both peers gather on the interfaces they have now.
async fn offerer_signaling(
    connection: Connection,
    signaling: Session,
    config: SignalingConfig,
    id: String,
    restart_token: Option<String>,
    timeouts: Timeouts,
) {
    // A slow first connection is not a network change: restart only a path that worked.
    let mut established = false;
    let mut recovering = false;
    loop {
        let delay = if recovering { timeouts.connect } else { RESTART_DELAY };
        tokio::select! {
            candidate = connection.next_candidate() => {
                let Some(candidate) = candidate else {
                    return;
                };
                if publish_candidate(&signaling, &config.local_candidates_topic, &id, candidate).await.is_err() {
                    return;
                }
            }
            result = connection.wait_connected(std::time::Duration::MAX), if !established || recovering => {
                if result.is_err() {
                    return;
                }
                established = true;
                recovering = false;
            }
            _ = connection.stalled(delay), if established && restart_token.is_some() && signaling.connected() => {
                let token = restart_token.clone().unwrap_or_default();
                recovering = restart_ice(&connection, &signaling, &config, &id, &token, timeouts.handshake).await.is_ok();
            }
        }
    }
}

// Local candidates of the new generation stay queued until the answer is applied,
// so the provider never receives them before the offer they belong to.
async fn restart_ice(
    connection: &Connection,
    signaling: &Session,
    config: &SignalingConfig,
    id: &str,
    token: &str,
    timeout: std::time::Duration,
) -> std::result::Result<(), Error> {
    let procedure = restart_procedure(&config.offer_procedure);
    let offer = match connection.restart_offer().await {
        Ok(offer) => offer,
        // The peer can no longer negotiate (its driver stopped): end it rather than retry forever.
        Err(error) => {
            let _ = connection.close().await;
            return Err(Error::new(error.to_string()));
        }
    };
    let exchange = async {
        let json = serde_json::to_string(&offer).map_err(|e| Error::new(e.to_string()))?;
        let response = signaling.call(&procedure).arg(id).arg(token).arg(json).send().await?;
        if let Some(error) = response.error {
            return Err(Error::application(error));
        }
        let Some(xconn::Value::Str(json)) = response.args.unwrap_or_default().into_iter().next() else {
            return Err(Error::new("invalid ICE restart response"));
        };
        serde_json::from_str(&json).map_err(|e| Error::new(e.to_string()))
    };
    // Never cancel between installing the local offer and the remote answer.
    let result = match tokio::time::timeout(timeout, exchange).await {
        Ok(Ok(answer)) => connection
            .set_remote(answer)
            .await
            .map_err(|e| Error::new(e.to_string())),
        Ok(Err(error)) => Err(error),
        Err(_) => Err(Error::new("ICE restart timed out")),
    };
    if result.is_err() {
        connection.abort_restart().await;
    }
    result
}

// A provider can send its request ID as progress, or only return the final answer.
async fn exchange_offer(
    signaling: &Session,
    config: &SignalingConfig,
    connection: &Connection,
    mut offer: crate::Description,
    destination: Destination<'_>,
    codec: Codec,
) -> Result<(OfferResponse, String, bool), Error> {
    connection.bundle_candidates(&mut offer).await;
    tracing::debug!(candidates = offer.candidates.len(), "WebRTC sending offer");
    let json = serde_json::to_string(&offer).map_err(|e| Error::new(e.to_string()))?;
    let request = signaling
        .call(&config.offer_procedure)
        .arg(json)
        .kwarg("wamp_protocol", codec.subprotocol());
    let call = match destination {
        Destination::Realm(_) => request,
        #[cfg(feature = "services")]
        Destination::Peer(_) => request.arg(signaling.details().id()),
    }
    .stream()
    .await?;
    let mut early_id: Option<String> = None;
    let response = loop {
        let response = if let Some(id) = &early_id {
            tokio::select! {
                biased;
                result = call.receive() => result?,
                candidate = connection.next_candidate() => {
                    let candidate = candidate.ok_or_else(|| Error::new("connection closed"))?;
                    publish_candidate(signaling, &config.local_candidates_topic, id, candidate).await?;
                    continue;
                }
            }
        } else {
            call.receive().await?
        }
        .ok_or_else(|| Error::new("missing offer response"))?;
        if !response.is_progress() {
            break response;
        }
        match response.args.as_deref() {
            Some([xconn::Value::Str(id)]) if !id.is_empty() && early_id.is_none() => early_id = Some(id.clone()),
            _ => return Err(Error::new("invalid early signaling request ID")),
        }
    };
    let negotiated = match response.kwargs.as_ref().and_then(|kwargs| kwargs.get("wamp_protocol")) {
        None => false,
        Some(xconn::Value::Str(protocol)) if protocol == codec.subprotocol() => true,
        _ => return Err(Error::new("server selected different serializer")),
    };
    tracing::debug!(negotiated, "WebRTC answer received");
    let args = response.args.unwrap_or_default();
    let realm = match destination {
        Destination::Realm(realm) => realm.to_owned(),
        #[cfg(feature = "services")]
        Destination::Peer(prefix) => match args.as_slice() {
            [_] => resolve_peer(signaling, prefix).await?,
            [_, capability @ ..] => crate::peer::peer_realm(signaling, capability)?,
            [] => return Err(Error::new("missing offer response")),
        },
    };
    let Some(xconn::Value::Str(json)) = args.first() else {
        return Err(Error::new("invalid offer response"));
    };
    let response: OfferResponse = serde_json::from_str(json).map_err(|e| Error::new(e.to_string()))?;

    if early_id.is_some_and(|id| id != response.request_id) {
        return Err(Error::new("signaling request ID changed"));
    }
    if response.request_id.is_empty() {
        return Err(Error::new("empty signaling request ID"));
    }
    Ok((response, realm, negotiated))
}

async fn connect_inner(
    signaling: &Session,
    config: SignalingConfig,
    destination: Destination<'_>,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
    timeouts: Timeouts,
) -> std::result::Result<WebRTCSession, Error> {
    tracing::debug!("WebRTC negotiation started");
    let prepare = async {
        let connection = Connection::new(config.ice_servers.clone())
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        let cleanup = ConnectionGuard(Some(connection.clone()));
        let local = connection
            .open_channel("data")
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        let offer = connection
            .offer_trickle()
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        tracing::debug!("WebRTC offer ready");
        Ok::<_, Error>((connection, cleanup, local, offer))
    };
    let (candidates, incoming_candidates) = tokio::sync::mpsc::channel(256);
    let queued_candidates = candidates.clone();
    let overflow = Arc::new(tokio::sync::Notify::new());
    let failed = overflow.clone();
    let (sent, submitted) = tokio::sync::oneshot::channel();
    let subscribe = async {
        let sub = signaling
            .subscribe(&config.remote_candidates_topic, move |event| {
                let candidates = queued_candidates.clone();
                let failed = failed.clone();

                async move {
                    if let [xconn::Value::Str(id), xconn::Value::Str(json), ..] = event.args.as_slice() {
                        let Ok(candidate) =
                            serde_json::from_str::<crate::webrtc::peer_connection::RTCIceCandidateInit>(json)
                        else {
                            return;
                        };
                        if candidates
                            .try_send(RemoteCandidate::Candidate(id.clone(), candidate))
                            .is_err()
                        {
                            failed.notify_one();
                        }
                    }
                }
            })
            .send_notifying(sent)
            .await?;
        if let Some(error) = sub.error {
            return Err(Error::new(error.uri));
        }
        tracing::debug!("WebRTC candidate subscription ready");
        Ok(SubscriptionGuard {
            signaling: signaling.clone(),
            id: Some(sub.subscription_id),
        })
    };
    // Keep SUBSCRIBE ahead of CALL on the same session without waiting a hub RTT.
    // Keep the guard alive until both operations succeed, or cancel on the first error.
    let negotiate = async {
        let (connection, cleanup, local, offer) = prepare.await?;
        submitted
            .await
            .map_err(|_| Error::new("candidate subscription was not sent"))?;
        let answer = exchange_offer(signaling, &config, &connection, offer, destination, serializer.codec()).await;
        #[cfg(feature = "services")]
        if let (Destination::Peer(prefix), Err(error)) = (destination, &answer)
            && error
                .application
                .as_ref()
                .is_some_and(|app| app.uri == "wamp.error.no_such_procedure")
        {
            // An endpoint may provide discovery but no offer handler. Preserve its error payload.
            resolve_peer(signaling, prefix).await?;
        }
        let (response, realm, negotiated) = answer?;
        Ok::<_, Error>((connection, cleanup, local, response, realm, negotiated))
    };
    let (subscription, (connection, mut cleanup, local, response, realm, negotiated)) =
        tokio::try_join!(subscribe, negotiate)?;
    let candidate_connection = connection.clone();
    let candidate_task = TaskGuard(Some(tokio::spawn(async move {
        let sink = candidate_connection.clone();
        let apply = apply_remote_candidates(incoming_candidates, move |candidate| {
            let sink = sink.clone();
            async move {
                sink.add_candidate(candidate)
                    .await
                    .map_err(|error| Error::new(error.to_string()))
            }
        });
        let result = tokio::select! {
            _ = overflow.notified() => Err(Error::new("too many signaling candidates")),
            result = apply => result,
        };
        if result.is_err() {
            let _ = candidate_connection.close().await;
        }
    })));

    let mut publisher_task = TaskGuard(None);
    let operation = async {
        connection
            .set_remote(response.answer)
            .await
            .map_err(|e| Error::new(e.to_string()))?;
        let (ready, activated) = tokio::sync::oneshot::channel();
        candidates
            .send(RemoteCandidate::Activate(response.request_id.clone(), ready))
            .await
            .map_err(|_| Error::new("signaling candidate worker closed"))?;
        activated
            .await
            .map_err(|_| Error::new("signaling candidate activation stopped"))??;

        publisher_task.0 = Some(tokio::spawn(offerer_signaling(
            connection.clone(),
            signaling.clone(),
            config,
            response.request_id,
            response.restart_token,
            timeouts,
        )));
        WebRTCSession::join_initial(
            connection.clone(),
            local,
            &realm,
            serializer,
            auth,
            timeouts,
            negotiated,
        )
        .await
    };
    let result = operation.await;

    if result.is_ok() {
        cleanup.0 = None;
        let connection = connection.clone();
        // Retain signaling until the connection closes, including late candidates.
        tokio::spawn(async move {
            connection.closed().await;
            drop(publisher_task);
            drop(candidate_task);
            drop(subscription);
        });
    }

    result
}

#[cfg(test)]
mod candidate_order_tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::{Mutex, Notify, mpsc, oneshot};

    fn candidate(name: &str) -> IceCandidate {
        IceCandidate {
            candidate: name.into(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn live_candidates_and_completion_cannot_overtake_the_answer_backlog() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (sender, receiver) = mpsc::channel(256);
            let observed = Arc::new(Mutex::new(Vec::new()));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let (sink, started, proceed) = (observed.clone(), entered.clone(), release.clone());
            let worker = tokio::spawn(apply_remote_candidates(receiver, move |candidate| {
                let (sink, started, proceed) = (sink.clone(), started.clone(), proceed.clone());
                async move {
                    if candidate.candidate == "first" {
                        started.notify_one();
                        proceed.notified().await;
                    }
                    sink.lock().await.push(candidate.candidate);
                    Ok(())
                }
            }));
            for (id, name) in [("other", "irrelevant"), ("request", "first"), ("request", "second")] {
                assert!(
                    sender
                        .send(RemoteCandidate::Candidate(id.into(), candidate(name)))
                        .await
                        .is_ok()
                );
            }
            let (ready, activated) = oneshot::channel();
            assert!(
                sender
                    .send(RemoteCandidate::Activate("request".into(), ready))
                    .await
                    .is_ok()
            );
            entered.notified().await;
            assert!(
                sender
                    .send(RemoteCandidate::Candidate("request".into(), candidate("third")))
                    .await
                    .is_ok()
            );
            assert!(
                sender
                    .send(RemoteCandidate::Candidate("request".into(), candidate("")))
                    .await
                    .is_ok()
            );
            assert!(observed.lock().await.is_empty());
            release.notify_one();
            activated.await.unwrap().unwrap();
            drop(sender);
            worker.await.unwrap().unwrap();
            assert_eq!(*observed.lock().await, ["first", "second", "third", ""]);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn activation_errors_reach_the_waiter() {
        let (sender, receiver) = mpsc::channel(2);
        let worker = tokio::spawn(apply_remote_candidates(receiver, |_| async {
            Err(Error::new("bad candidate"))
        }));
        assert!(
            sender
                .send(RemoteCandidate::Candidate("request".into(), candidate("bad")))
                .await
                .is_ok()
        );
        let (ready, activated) = oneshot::channel();
        assert!(
            sender
                .send(RemoteCandidate::Activate("request".into(), ready))
                .await
                .is_ok()
        );
        assert_eq!(activated.await.unwrap().unwrap_err().message, "bad candidate");
        assert!(worker.await.unwrap().is_err());
    }
}

#[cfg(test)]
mod restart_tests {
    use super::*;
    use std::time::Duration;
    use xconn::{
        Codec, Result as RpcResult, Value, router::RealmConfig,
        wampproto::authenticators::anonymous::AnonymousAuthenticator,
    };

    fn auth() -> Box<dyn ClientAuthenticator + Send + Sync> {
        Box::new(AnonymousAuthenticator::default())
    }

    fn config(remote: &str, local: &str) -> SignalingConfig {
        SignalingConfig {
            offer_procedure: "offer".into(),
            remote_candidates_topic: remote.into(),
            local_candidates_topic: local.into(),
            ice_servers: vec![],
        }
    }

    async fn remote_ufrag(connection: &Connection) -> String {
        let description = connection.peer.current_remote_description().await.unwrap();
        description
            .sdp
            .lines()
            .find_map(|line| line.strip_prefix("a=ice-ufrag:"))
            .unwrap()
            .to_owned()
    }

    #[tokio::test]
    async fn a_stalled_connection_restarts_ice_through_the_provider() {
        tokio::time::timeout(Duration::from_secs(30), async {
            let signaling = Router::new();
            signaling.add_realm("signal", RealmConfig::default()).unwrap();
            let router = Router::new();
            router.add_realm("realm", RealmConfig::default()).unwrap();
            let provider_session = signaling
                .connect("signal", Box::new(Codec::Json), auth())
                .await
                .unwrap();
            let client_session = signaling
                .connect("signal", Box::new(Codec::Json), auth())
                .await
                .unwrap();
            let provider = Provider::start(provider_session, router.clone(), config("to-provider", "to-client"))
                .await
                .unwrap();
            assert!(provider.restart_registration.is_some());
            let backend = router.connect("realm", Box::new(Codec::Json), auth()).await.unwrap();
            backend
                .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                .send()
                .await
                .unwrap();
            let client = connect(
                &client_session,
                config("to-client", "to-provider"),
                "realm",
                Box::new(Codec::Json),
                auth(),
            )
            .await
            .unwrap();
            let before = remote_ufrag(&client.connection).await;

            // The signaling path stalls. Keep the current session usable and
            // allow the next recovery attempt to issue a fresh offer.
            provider
                .signaling
                .register("stalled.restart", |_| std::future::pending())
                .send()
                .await
                .unwrap();
            let mut stalled = config("to-client", "to-provider");
            stalled.offer_procedure = "stalled".into();
            let error = restart_ice(
                &client.connection,
                &client_session,
                &stalled,
                "id",
                "token",
                Duration::from_millis(100),
            )
            .await
            .unwrap_err();
            assert_eq!(error.to_string(), "ICE restart timed out");
            assert!(client.connection.peer.pending_local_description().await.is_none());
            assert_eq!(
                client.call("echo").arg(6).send().await.unwrap().args.unwrap(),
                vec![Value::Int(6)]
            );

            client.connection.simulate_disconnect();
            while remote_ufrag(&client.connection).await == before {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            assert_eq!(
                client.call("echo").arg(7).send().await.unwrap().args.unwrap(),
                vec![Value::Int(7)]
            );
            // A missing restart procedure must not leave a pending local offer.
            provider.withdraw().await;
            let result = restart_ice(
                &client.connection,
                &client_session,
                &config("to-client", "to-provider"),
                "gone",
                "gone",
                Duration::from_secs(2),
            )
            .await;
            assert!(result.is_err());
            assert!(client.connection.peer.pending_local_description().await.is_none());
            client.close().await.unwrap();
            client.connection.close().await.unwrap();
            provider.close().await;
        })
        .await
        .unwrap();
    }

    #[cfg(feature = "services")]
    #[tokio::test]
    async fn named_offer_discovers_the_realm_without_a_resolve_call() {
        let hub = Router::new();
        hub.add_realm("hub", RealmConfig::default()).unwrap();
        let endpoint = hub.connect("hub", Box::new(Codec::Json), auth()).await.unwrap();
        let caller = hub.connect("hub", Box::new(Codec::Json), auth()).await.unwrap();
        let router = Router::new();
        router.add_realm("target", RealmConfig::default()).unwrap();
        let info = vec!["webrtc".into(), Value::Int(endpoint.details().id()), "target".into()];
        // Deliberately register no discovery procedure.
        let provider = Provider::start_advertising(
            endpoint,
            router,
            config("to-provider", "to-client"),
            Timeouts::default(),
            Some(info),
        )
        .await
        .unwrap();
        let session = connect_to(
            &caller,
            config("to-client", "to-provider"),
            Destination::Peer("missing"),
            Box::new(Codec::Cbor),
            auth(),
            Timeouts::default(),
        )
        .await
        .unwrap();
        assert_eq!(session.details().realm(), "target");
        let extra = session
            .open_session("target", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        extra.close().await.unwrap();
        session.close().await.unwrap();
        provider.close().await;
    }

    #[tokio::test]
    async fn progressive_offer_announces_the_candidate_route_before_the_answer() {
        let signaling = Router::new();
        signaling.add_realm("signal", RealmConfig::default()).unwrap();
        let endpoint = signaling
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let caller = signaling
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let provider = Provider::start(endpoint, Router::new(), config("to-provider", "to-client"))
            .await
            .unwrap();
        let offerer = Connection::new(vec![]).await.unwrap();
        let _channel = offerer.open_channel("data").await.unwrap();
        let offer = serde_json::to_string(&offerer.offer_trickle().await.unwrap()).unwrap();
        let call = caller
            .call("offer")
            .arg(offer)
            .kwarg("wamp_protocol", "wamp.2.json")
            .stream()
            .await
            .unwrap();
        let progress = call.receive().await.unwrap().unwrap();
        assert!(progress.is_progress());
        let Some([Value::Str(id)]) = progress.args.as_deref() else {
            panic!("expected the candidate route");
        };
        assert!(provider.connections.lock().unwrap().contains_key(id));
        let result = call.receive().await.unwrap().unwrap();
        assert!(!result.is_progress());
        assert_eq!(
            result.kwargs.unwrap()["wamp_protocol"],
            Value::Str("wamp.2.json".into())
        );
        let Some([Value::Str(json)]) = result.args.as_deref() else {
            panic!("expected the final answer");
        };
        assert_eq!(serde_json::from_str::<OfferResponse>(json).unwrap().request_id, *id);
        offerer.close().await.unwrap();
        provider.close().await;
    }

    #[tokio::test]
    async fn restarts_need_the_token_from_the_offer_response() {
        let signaling = Router::new();
        signaling.add_realm("signal", RealmConfig::default()).unwrap();
        let provider_session = signaling
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let caller = signaling
            .connect("signal", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let provider = Provider::start(provider_session, Router::new(), config("to-provider", "to-client"))
            .await
            .unwrap();
        let offerer = Connection::new(vec![]).await.unwrap();
        let _channel = offerer.open_channel("data").await.unwrap();
        let offer = serde_json::to_string(&offerer.offer_trickle().await.unwrap()).unwrap();
        let response = caller.call("offer").arg(offer.clone()).send().await.unwrap();
        let Some(Value::Str(json)) = response.args.unwrap().into_iter().next() else {
            panic!("missing offer response");
        };
        let response: OfferResponse = serde_json::from_str(&json).unwrap();
        assert!(response.restart_token.is_some());

        let forged = caller
            .call("offer.restart")
            .arg(response.request_id)
            .arg("guessed")
            .arg(offer.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(forged.error.unwrap().uri, "wamp.error.not_authorized");
        // Even if signaling cleanup is stalled, new offers cannot create workers.
        let cleanup = provider.withdraw();
        let refused = caller.call("offer").arg(offer).send().await.unwrap();
        assert_eq!(refused.error.unwrap().uri, "wamp.error.no_such_procedure");
        cleanup.await;
        offerer.close().await.unwrap();
        provider.close().await;
    }
}
