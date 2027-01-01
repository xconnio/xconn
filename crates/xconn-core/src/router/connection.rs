//! Accept peers and run network and in-process sessions until they detach.
use super::dispatch::dispatch_message;
use super::handshake::{FULL_REALM, UNKNOWN_REALM, protocol_violation, reject};
use super::*;
use crate::{joiner::join, peer::MemoryPeer, session::Session};
use std::time::Instant;

/// Maximum messages processed before yielding. Buffered reads can otherwise monopolize a worker.
const READ_TURN: u32 = 32;

const RATE_LIMIT_EXCEEDED: &str = "xconn.close.rate_limit_exceeded";

struct Attachment {
    attachment: Arc<()>,
    realm: Arc<RwLock<Realm>>,
    id: i64,
    peer: Arc<dyn TransportPeer>,
}

impl Attachment {
    fn detach(&self) {
        let mut realm = self.realm.write().unwrap();

        if realm
            .clients
            .get(&self.id)
            .is_some_and(|client| Arc::ptr_eq(&client.attachment, &self.attachment))
        {
            realm.detach(self.id);
        }
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        self.detach();
        let peer = self.peer.clone();

        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = peer.close().await;
            });
        }
    }
}

struct AbortTask(tokio::task::JoinHandle<Result<(), Error>>);

impl Drop for AbortTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Router {
    pub async fn accept(&self, peer: Box<dyn TransportPeer>, serializer: Box<dyn Serializer>) -> Result<(), Error> {
        self.accept_with_permit(peer, serializer, None).await
    }

    /// Release the listener's permit when authentication finishes or the handshake fails.
    pub async fn accept_with_permit(
        &self,
        peer: Box<dyn TransportPeer>,
        serializer: Box<dyn Serializer>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(), Error> {
        self.accept_from(peer, serializer, None, permit).await
    }

    /// Accept a peer that connected from `client`, so the authentication rate limit applies to it.
    pub async fn accept_from(
        &self,
        peer: Box<dyn TransportPeer>,
        serializer: Box<dyn Serializer>,
        client: Option<std::net::IpAddr>,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(), Error> {
        let transport = SessionTransport {
            client,
            ..Default::default()
        };
        self.accept_transport(peer, serializer, transport, permit).await
    }

    pub async fn accept_notified(
        &self,
        peer: Box<dyn TransportPeer>,
        serializer: Box<dyn Serializer>,
        authenticated: tokio::sync::watch::Sender<Option<SessionDetails>>,
    ) -> Result<(), Error> {
        self.accept_transport(
            peer,
            serializer,
            SessionTransport {
                client: None,
                authenticated: Some(authenticated),
                #[cfg(feature = "rpc-streams")]
                streams: None,
            },
            None,
        )
        .await
    }

    pub(crate) async fn accept_transport(
        &self,
        peer: Box<dyn TransportPeer>,
        serializer: Box<dyn Serializer>,
        transport: SessionTransport,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(), Error> {
        if let Some(gate) = &self.admission
            && !*gate.borrow()
        {
            let mut gate = gate.clone();
            if gate.wait_for(|active| *active).await.is_err() {
                let _ = peer.close().await;
                return Err(Error::new("listener activation cancelled"));
            }
        }
        let peer: Arc<dyn TransportPeer> = peer.into();
        // Release the handshake future before parking the long-lived connection task.
        let handshake = Box::pin(self.handshake(peer.as_ref(), serializer.as_ref(), transport.client)).await;
        drop(permit);
        let result = match handshake {
            Ok((realm, details, welcome)) => {
                self.run_established(realm, peer.clone(), serializer, details, transport, Some(welcome))
                    .await
            }
            Err(error) => Err(error),
        };
        let _ = peer.close().await;
        result
    }

    async fn run_established(
        &self,
        realm: Arc<RwLock<Realm>>,
        peer: Arc<dyn TransportPeer>,
        serializer: Box<dyn Serializer>,
        details: Arc<SessionDetails>,
        transport: SessionTransport,
        welcome: Option<Vec<u8>>,
    ) -> Result<(), Error> {
        let id = details.id;
        tracing::debug!(
            "Session {id} joined realm {} (authid {}, role {})",
            details.realm,
            details.authid,
            details.auth_role
        );
        let session = details.clone();
        let attachment = Arc::new(());
        let limits = self.slow_consumer_limits;
        let network_peer = welcome.is_some();
        let in_process = peer.in_process();
        let (outgoing, incoming) = Queue::new(limits.max_queued_bytes, !in_process);
        let queue_state = outgoing.state.clone();
        if let Some(welcome) = welcome {
            // Queue WELCOME first. It will only be sent if the session attaches.
            outgoing.push(Outgoing::Frame(welcome), true)?;
        }
        let refusal = 'attach: {
            // A realm may have been removed while this peer was authenticating.
            let realms = self.realms.lock().unwrap();
            if realms
                .get(&details.realm)
                .is_some_and(|current| Arc::ptr_eq(current, &realm))
            {
                let mut realm = realm.write().unwrap();
                if network_peer
                    && self.authentication_override.is_none()
                    && realm.async_authenticator.is_some()
                    && !realm.config.roles.contains_key(&details.auth_role)
                {
                    return Err(Error::new("authentication role no longer exists"));
                }
                if !in_process
                    && self
                        .max_sessions_per_realm
                        .is_some_and(|limit| realm.network_sessions >= limit)
                {
                    if rate_limit::due(&mut realm.warned_full, Instant::now()) {
                        tracing::warn!(realm = %details.realm, "refused a session: the realm has too many sessions");
                    }
                    break 'attach Some(FULL_REALM);
                }
                realm.broker.add_shared_session(details.clone())?;

                if let Err(err) = realm.dealer.add_shared_session(details.clone()) {
                    let _ = realm.broker.remove_session(id);
                    return Err(err.into());
                }

                #[cfg(feature = "cluster")]
                if let Some(cluster) = &realm.cluster
                    && let Err(error) = cluster.join(&details)
                {
                    let _ = realm.dealer.remove_session(id);
                    let _ = realm.broker.remove_session(id);
                    return Err(error);
                }
                #[cfg(feature = "rpc-streams")]
                if let Some(streams) = transport.streams.or_else(|| peer.streams()) {
                    realm.rpc_streams.bind(id, streams);
                }
                let count = realm.codecs.entry(serializer.codec()).or_default();
                *count += 1;
                if *count == 1 {
                    realm.changed();
                }
                if !in_process {
                    realm.network_sessions += 1;
                }
                realm.clients.insert(
                    id,
                    Client {
                        attachment: attachment.clone(),
                        details,
                        codec: serializer.codec(),
                        queue: outgoing.state.clone(),
                        in_process,
                        outgoing: Arc::new(Mutex::new(outgoing)),
                        timeouts: Mutex::default(),
                    },
                );

                if realm.config.meta_api {
                    realm.meta_event(id, true);
                }
                None
            } else {
                Some(UNKNOWN_REALM)
            }
        };
        if let Some(refusal) = refusal {
            if network_peer {
                return Box::pin(reject(peer.as_ref(), serializer.as_ref(), refusal)).await;
            }
            return Err(Error::new(refusal.1));
        }

        let attachment_guard = Attachment {
            attachment,
            realm: realm.clone(),
            id,
            peer: peer.clone(),
        };

        if let Some(accounting) = self.accounting.as_ref().filter(|_| !in_process) {
            let mut traffic = accounting.join(&session);
            traffic.quota = self.quotas.as_ref().and_then(|quotas| quotas.join(&session, &realm));
            let _ = queue_state.traffic.set(Arc::new(traffic));
        }

        if let Some(authenticated) = transport.authenticated {
            authenticated.send_if_modified(|current| {
                if current.is_none() {
                    *current = Some((*session).clone());
                    true
                } else {
                    false
                }
            });
        }

        // An in-process peer cannot answer pings, and cannot vanish without closing.
        let _keepalive = self
            .keepalive
            .filter(|_| !in_process && peer.can_ping())
            .map(|(interval, timeout)| {
                let peer = peer.clone();
                let queue_state = queue_state.clone();
                let session = session.clone();
                AbortTask(tokio::spawn(async move {
                    let mut reads = queue_state.reads.load(Ordering::Relaxed);
                    loop {
                        tokio::time::sleep(interval).await;
                        // A client that sent anything since the last check is alive.
                        let latest = queue_state.reads.load(Ordering::Relaxed);
                        if latest != reads {
                            reads = latest;
                            continue;
                        }
                        // A ping proves nothing if it overlaps a pause, when its PONG is not read,
                        // or waits behind messages being written, when the write deadline decides
                        // whether the client is alive.
                        let pauses = queue_state.pauses.load(Ordering::Relaxed);
                        let batches = queue_state.batches.load(Ordering::Relaxed);
                        let busy = || queue_state.messages.load(Ordering::Relaxed) > 0;
                        if queue_state.paused() || busy() {
                            continue;
                        }
                        if let Err(error) = peer.ping(Some(timeout)).await {
                            if queue_state.pauses.load(Ordering::Relaxed) != pauses
                                || queue_state.batches.load(Ordering::Relaxed) != batches
                                || busy()
                            {
                                continue;
                            }
                            tracing::info!(
                                session = id,
                                realm = %session.realm,
                                authid = %session.authid,
                                authrole = %session.auth_role,
                                "closed a connection that stopped answering pings: {error}"
                            );
                            let _ = peer.close().await;
                            return Err(error);
                        }
                    }
                }))
            });

        // An in-process peer is part of the application and may block without a deadline.
        let write_deadline = (!in_process).then_some(limits.write_deadline);
        let mut writer = AbortTask(tokio::spawn(queue::write(
            incoming,
            peer.clone(),
            serializer.clone(),
            queue_state.clone(),
            write_deadline,
        )));
        let (version, mut snapshot) = {
            let realm = realm.read().unwrap();
            (realm.version.clone(), realm.snapshot(serializer.codec()))
        };
        // Tells the client why its session ends, after the replies already queued for it.
        let violation = |err: Error| {
            let realm = realm.read().unwrap();
            if realm.check_attachment(id, &attachment_guard.attachment).is_ok() {
                let _ = realm.deliver_own(id, Arc::new(protocol_violation(&err)));
            }
            err
        };
        let mut bucket = self
            .message_rate_limit
            .filter(|_| !in_process)
            .map(|limit| TokenBucket::new(limit, Instant::now()));
        let mut handled: u32 = 0;
        let result = loop {
            // A client whose replies are piling up is not read from until they drain.
            let paused = queue_state.paused();
            if paused {
                queue_state.pauses.fetch_add(1, Ordering::Relaxed);
            }
            let data = tokio::select! {
                data = peer.read(), if !paused => data,
                _ = queue_state.drained.notified(), if paused => continue,
                _ = &mut writer.0 => {
                    break Err(Error::new("writer stopped"));
                }
                _ = queue_state.closed.notified() => {
                    break Err(Error::new("session closed by the router"));
                }
            };
            queue_state.reads.fetch_add(1, Ordering::Relaxed);
            let data = match data {
                Ok(data) => data,
                Err(err) => break Err(err),
            };
            if let Some(bucket) = &mut bucket
                && !bucket.take(Instant::now())
            {
                queue_state.received(None, data.len());
                tracing::warn!(
                    session = id,
                    realm = %session.realm,
                    authid = %session.authid,
                    authrole = %session.auth_role,
                    "disconnected a client that exceeded the message rate limit"
                );
                let goodbye = Goodbye {
                    details: HashMap::from([("message".into(), Value::Str("too many messages were sent".into()))]),
                    reason: RATE_LIMIT_EXCEEDED.into(),
                };
                let mut realm = realm.write().unwrap();
                if realm.check_attachment(id, &attachment_guard.attachment).is_ok() {
                    realm.close_client(id, Arc::new(goodbye));
                }
                break Err(Error::new("message rate limit exceeded"));
            }
            let (msg, exceeded) = match queue_state.decode(serializer.as_ref(), data) {
                Ok(decoded) => decoded,
                Err(err) => break Err(violation(err.into())),
            };
            if version.load(Ordering::Acquire) != snapshot.version {
                snapshot = realm.read().unwrap().snapshot(serializer.codec());
            }
            let code = match msg.message_type() {
                Value::Int(code) => code,
                _ => 0,
            };
            let payload_codec = snapshot.payload_codec;
            // Check a received payload before anything routes it, and outside the realm lock, so a
            // malformed one disconnects its sender. The result is kept for delivery.
            if let Some(Err(err)) = msg.payload().map(|payload| payload.prepare(payload_codec)) {
                break Err(violation(err.into()));
            }
            if let Some(exceeded) = exceeded {
                match quota::refuse(&realm, id, &attachment_guard.attachment, msg.as_ref(), exceeded) {
                    Ok(()) => continue,
                    Err(err) => break Err(err),
                }
            }
            let dynamic_authorized = snapshot.authorizer.as_ref().is_some_and(|authorize| {
                AuthorizationRequest::from_message(msg.as_ref()).is_some_and(|(request, _)| {
                    request.guard_pattern().is_none()
                        && !request.allowed_by(&snapshot.roles, &session.auth_role)
                        && authorize(&session, &request)
                })
            });
            #[cfg(feature = "cluster")]
            if code == 64 && self.cluster.is_some() {
                match cluster_rpc::register(&realm, id, &attachment_guard.attachment, msg, dynamic_authorized).await {
                    Ok(()) => continue,
                    Err(err) => break Err(violation(err)),
                }
            }
            let result = dispatch_message(&realm, id, &attachment_guard.attachment, code, msg, dynamic_authorized);
            match result {
                Ok(true) => {}
                Ok(false) => break Ok(()),
                Err(err) => break Err(violation(err)),
            }

            handled += 1;
            if handled == READ_TURN {
                handled = 0;
                tokio::task::yield_now().await;
            }
        };
        attachment_guard.detach();
        if let Some(reason) = queue_state.slow_reason() {
            let count = self.slow_consumers.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::warn!(
                session = id,
                realm = %session.realm,
                authid = %session.authid,
                authrole = %session.auth_role,
                count,
                "disconnected a slow consumer: {reason}"
            );
        }
        // Drain queued messages (notably GOODBYE) without waiting forever for blocked peers.
        if !writer.0.is_finished()
            && tokio::time::timeout(Duration::from_secs(1), &mut writer.0)
                .await
                .is_err()
        {
            writer.0.abort();
        }

        result
    }

    pub async fn connect(
        &self,
        realm: &str,
        serializer: Box<dyn Serializer>,
        auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    ) -> Result<Session, Error> {
        let (client, server) = MemoryPeer::routed_pair(256);
        let router = self.clone();
        let accepting = serializer.clone();
        let (ready, mut waiting) = tokio::sync::watch::channel(None);
        tokio::spawn(async move {
            let _ = router.accept_notified(server, accepting, ready).await;
        });
        let (peer, details) =
            tokio::time::timeout(Duration::from_secs(10), join(client, realm, serializer.clone(), auth))
                .await
                .map_err(|_| Error::new("handshake timeout"))??;
        waiting
            .wait_for(|value| value.is_some())
            .await
            .map_err(|_| Error::new("internal attachment failed"))?;
        Ok(Session::new(details, peer, serializer))
    }

    /// Trusted in-process attachment. This bypasses network authentication;
    /// the embedding application explicitly supplies the local identity/role.
    pub async fn connect_internal(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        serializer: Box<dyn Serializer>,
    ) -> Result<Session, Error> {
        let (peer, details) = self
            .connect_internal_peer(realm_name, authid, role, serializer.clone(), 256)
            .await?;
        Ok(Session::new(details, peer, serializer.clone()))
    }

    /// Open a trusted local peer without starting the client's receive loop.
    pub async fn connect_internal_peer(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        serializer: Box<dyn Serializer>,
        capacity: usize,
    ) -> Result<(Box<dyn TransportPeer>, crate::SessionDetails), Error> {
        self.connect_peer_as(realm_name, authid, role, "internal", serializer, capacity)
            .await
    }

    /// Open an internal session that the session meta API cannot see.
    pub async fn connect_own(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        serializer: Box<dyn Serializer>,
    ) -> Result<Session, Error> {
        let (peer, details) = self
            .connect_peer_as(realm_name, authid, role, ROUTER_AUTH_METHOD, serializer.clone(), 256)
            .await?;
        Ok(Session::new(details, peer, serializer.clone()))
    }

    async fn connect_peer_as(
        &self,
        realm_name: &str,
        authid: &str,
        role: &str,
        auth_method: &str,
        serializer: Box<dyn Serializer>,
        capacity: usize,
    ) -> Result<(Box<dyn TransportPeer>, crate::SessionDetails), Error> {
        let details = SessionDetails::new(
            wampproto::idgen::generate_session_id()?,
            realm_name.into(),
            authid.into(),
            role.into(),
            false,
        )
        .with_authentication(
            auth_method.into(),
            HashMap::new(),
            HashMap::new(),
            wampproto::authenticators::wampcra::utcnow(),
        );
        self.connect_internal_peer_with_details(details, serializer, capacity)
            .await
    }

    /// Attach an already authenticated transport while preserving its session identity.
    pub async fn connect_internal_peer_with_details(
        &self,
        details: SessionDetails,
        serializer: Box<dyn Serializer>,
        capacity: usize,
    ) -> Result<(Box<dyn TransportPeer>, crate::SessionDetails), Error> {
        if !(wampproto::idgen::ID_MIN..=wampproto::idgen::ID_MAX).contains(&details.id) {
            return Err(Error::new("invalid session ID"));
        }

        let realm = self.realm(&details.realm)?;
        let (client, server) = MemoryPeer::routed_pair(capacity);
        let router = self.clone();
        let (ready, mut waiting) = tokio::sync::watch::channel(None);
        tokio::spawn(async move {
            let peer: Arc<dyn TransportPeer> = Arc::from(server);
            let _ = router
                .run_established(
                    realm,
                    peer,
                    serializer,
                    Arc::new(details),
                    SessionTransport {
                        client: None,
                        authenticated: Some(ready),
                        #[cfg(feature = "rpc-streams")]
                        streams: None,
                    },
                    None,
                )
                .await;
        });
        let authenticated = waiting
            .wait_for(|value| value.is_some())
            .await
            .map_err(|_| Error::new("internal attachment failed"))?;
        let details = crate::SessionDetails::from_protocol(authenticated.as_ref().unwrap());
        Ok((client, details))
    }
}
