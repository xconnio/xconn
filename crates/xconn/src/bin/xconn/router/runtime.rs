//! Native lifecycle shared by file startup and managed routers. Transport binding stays
//! with the CLI because it owns TLS, shared ports and platform-specific listener options.
use super::{
    config::{self, Config, Result, Transport},
    desired::{Desired, Snapshot},
    iam, listener, logging, quota_store,
};
use xconn::{Router, cluster::Cluster, management::Management, router::ROUTER_AUTH_METHOD};

struct Bound {
    transport: Transport,
    webtransport: Option<Transport>,
    listener: listener::Listener,
}

pub(super) struct Runtime {
    router: Router,
    saves_quotas: bool,
    pub(super) snapshot: Snapshot,
    cluster: Option<Cluster>,
    listeners: Vec<Bound>,
    management: Option<Management>,
    _iam: Option<iam::IamRouter>,
}

impl Runtime {
    pub(super) async fn start(desired: &mut Desired) -> Result<(Self, Option<String>)> {
        let config = &mut desired.config;
        let (router, cluster) = if let Some(settings) = config.cluster.take() {
            let (router, cluster) = xconn::Router::clustered(settings).await?;
            tracing::info!(target: logging::LIFECYCLE, "Cluster listening on {}", cluster.local_addr);
            (router, Some(cluster))
        } else {
            (xconn::Router::new(), None)
        };
        let (mut router, management_config) = config.router(router)?;
        let store = quota_store::open(config.quota_store()).await?;
        let saves_quotas = store.is_some();
        if let Some(store) = store {
            router = router.with_quota_store(store).await?;
        }
        let management = match management_config {
            Some(config) => {
                Some(Management::start_with_provisioning(router.clone(), Some(config), config::provision_realm).await?)
            }
            None => None,
        };
        let _iam = match config.iam.take() {
            Some(iam) => {
                let local = config.credentials(&iam.realm);
                Some(iam::IamRouter::start(router.clone(), iam, local).await?)
            }
            None => None,
        };

        let mut runtime = Self {
            snapshot: desired.snapshot.clone(),
            router,
            saves_quotas,
            cluster,
            listeners: Vec::new(),
            management,
            _iam,
        };
        match runtime.listen(config).await {
            Ok(connect) => Ok((runtime, connect)),
            Err(err) => {
                runtime.shutdown().await;
                Err(err)
            }
        }
    }

    async fn bind(&self, transport: &Transport, webtransport: Option<&Transport>) -> Result<listener::Listener> {
        if self.listeners.iter().any(|bound| {
            bound.transport == *transport
                && bound.webtransport.as_ref() == webtransport
                && !transport.address.ends_with(":0")
        }) {
            return Err("listener already running".into());
        }
        listener::Listener::bind(self.router.clone(), transport, webtransport).await
    }

    async fn listen(&mut self, config: &Config) -> Result<Option<String>> {
        let mut connect = None;
        let mut suggests_xconn = false;
        let shared = config.shared_udp_ports();
        for (index, transport) in config.transports.iter().enumerate() {
            // WebTransport sharing a port is bound with its QUIC listener.
            if shared.values().any(|&webtransport| webtransport == index) {
                continue;
            }
            let webtransport = shared.get(&index).map(|&webtransport| &config.transports[webtransport]);
            let kind = &transport.kind;
            let address = &transport.address;

            match self.bind(transport, webtransport).await {
                Ok(listener) => {
                    let endpoint = announce(transport, webtransport, &listener);
                    if let Some(realm) = config.anonymous_realm() {
                        // A wildcard address is where the router listens, not one a client can reach.
                        let url =
                            endpoint
                                .replacen("://0.0.0.0:", "://127.0.0.1:", 1)
                                .replacen("://[::]:", "://[::1]:", 1);
                        // Clients trust any certificate on a loopback address, so xconn:// needs no flags.
                        let local_quic = url
                            .strip_prefix("quic://")
                            .and_then(|address| address.parse::<std::net::SocketAddr>().ok())
                            .filter(|address| address.ip().is_loopback());
                        if let Some(address) = local_quic.filter(|_| !suggests_xconn) {
                            connect = Some(format!("--url xconn://{address} --realm {realm}"));
                            suggests_xconn = true;
                        } else if connect.is_none() {
                            // These schemes trust any certificate on a loopback address. A generated
                            // WebTransport certificate is renewed daily, so its hash would go stale.
                            let trusted = ["quic://", "https://", "yamuxs://"]
                                .iter()
                                .any(|scheme| url.starts_with(scheme))
                                && url::Url::parse(&url)
                                    .ok()
                                    .and_then(|url| url.host_str().map(str::to_owned))
                                    .is_some_and(|host| {
                                        host == "localhost"
                                            || host
                                                .trim_matches(['[', ']'])
                                                .parse::<std::net::IpAddr>()
                                                .is_ok_and(|ip| ip.is_loopback())
                                    });
                            let trust = match (&transport.tls, listener.certificate_hash()) {
                                _ if trusted => String::new(),
                                (Some(tls), _) => format!(" --ca-cert {}", tls.cert.display()),
                                (None, Some(hash)) => format!(" --cert-hash {hash}"),
                                (None, None) => String::new(),
                            };
                            connect = Some(format!("--url {url}{trust} --realm {realm}"));
                        }
                    }
                    self.listeners.push(Bound {
                        transport: transport.clone(),
                        webtransport: webtransport.cloned(),
                        listener,
                    });
                }
                Err(error) => {
                    let kind = match webtransport {
                        Some(_) => "quic and webtransport",
                        None => kind,
                    };
                    return Err(format!("Could not bind the {kind} listener at {address}: {error}").into());
                }
            }
        }

        Ok(connect)
    }
    pub(super) fn management_session(&self) -> Option<xconn::Session> {
        self.management.as_ref().map(|m| m.session.clone())
    }

    pub(super) fn connected_peers(&self) -> Vec<xconn::Value> {
        self.cluster
            .as_ref()
            .map(|cluster| {
                cluster
                    .connected_peers()
                    .into_iter()
                    .map(|node| xconn::Value::UInt(node.into()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(super) fn status(&self) -> xconn::Value {
        use xconn::Value;
        let mut realms = self.router.realm_names();
        realms.sort();
        let listeners = self
            .listeners
            .iter()
            .map(|b| Value::Str(b.listener.endpoints(&b.transport).0))
            .collect();
        Value::Dict(std::collections::HashMap::from([
            ("revision".into(), Value::UInt(self.snapshot.revision)),
            (
                "realms".into(),
                Value::List(realms.into_iter().map(Value::Str).collect()),
            ),
            ("listeners".into(), Value::List(listeners)),
            ("slow_consumers".into(), Value::UInt(self.router.slow_consumer_count())),
        ]))
    }

    pub(super) async fn apply(&mut self, mut desired: Desired) -> Result<()> {
        let change = self.snapshot.diff(&desired.snapshot)?;
        if self.snapshot.revision == desired.snapshot.revision {
            return Ok(());
        }
        let config = &mut desired.config;
        let (mut add, _) = config.realm_configs()?;
        add.retain(|name, _| change.install.contains(name));
        let peers = if let Some(settings) = config.cluster.take() {
            let peers = settings.peers.clone();
            settings.validate()?;
            Some(peers)
        } else {
            None
        };

        // All new listeners must bind before any current realm or listener changes.
        let (staging, activate) = self.router.staged();
        let mut staged = Vec::new();
        let mut keep = vec![false; self.listeners.len()];
        let shared = config.shared_udp_ports();
        for (index, transport) in config.transports.iter().enumerate() {
            if shared.values().any(|&i| i == index) {
                continue;
            }
            let webtransport = shared.get(&index).map(|&i| &config.transports[i]);
            if let Some((i, _)) = self
                .listeners
                .iter()
                .enumerate()
                .find(|(i, b)| !keep[*i] && b.transport == *transport && b.webtransport.as_ref() == webtransport)
            {
                keep[i] = true;
            } else {
                let listener = listener::Listener::bind(staging.clone(), transport, webtransport).await?;
                staged.push(Bound {
                    transport: transport.clone(),
                    webtransport: webtransport.cloned(),
                    listener,
                });
            }
        }
        self.router.configure_realms(&change.remove, add)?;
        if let (Some(cluster), Some(peers)) = (&self.cluster, peers) {
            cluster.update_peers(peers)?;
        }
        let mut retired = Vec::new();
        for (i, retain) in keep.into_iter().enumerate().rev() {
            if !retain {
                let old = self.listeners.remove(i);
                old.listener.stop();
                let (endpoint, _) = old.listener.endpoints(&old.transport);
                tracing::info!(target: logging::LIFECYCLE, endpoint = %endpoint, "Stopped listening on {endpoint}");
                retired.push(old.listener);
            }
        }
        for bound in &staged {
            announce(&bound.transport, bound.webtransport.as_ref(), &bound.listener);
        }
        self.listeners.extend(staged);
        self.snapshot = desired.snapshot;
        activate.open();
        for listener in retired {
            listener.finish(false).await;
        }
        Ok(())
    }

    pub(super) async fn shutdown(self) {
        let Self {
            router,
            saves_quotas,
            cluster,
            listeners,
            ..
        } = self;
        for Bound { listener, .. } in &listeners {
            listener.stop();
        }

        let has_connected_clients = router.realm_names().iter().any(|realm| {
            router.sessions(realm).is_ok_and(|sessions| {
                sessions
                    .iter()
                    .any(|session| !matches!(session.auth_method.as_str(), "internal" | ROUTER_AUTH_METHOD))
            })
        });
        router.close();
        if let Some(cluster) = cluster {
            cluster.shutdown().await;
        }

        futures_util::future::join_all(
            listeners
                .into_iter()
                .map(|bound| bound.listener.finish(has_connected_clients)),
        )
        .await;
        if saves_quotas && let Err(error) = router.save_quotas().await {
            tracing::error!(target: logging::LIFECYCLE, "Could not save transfer quotas: {error}");
        }
    }
}

/// Logs where a newly bound listener accepts connections and returns its main endpoint.
fn announce(transport: &Transport, webtransport: Option<&Transport>, listener: &listener::Listener) -> String {
    let kind = &transport.kind;
    let (endpoint, rawsocket_endpoint) = listener.endpoints(transport);
    let transport_name = match kind.as_str() {
        "websocket" => "WebSocket",
        "rawsocket" => "RawSocket",
        "quic" => "QUIC",
        "webtransport" => "WebTransport",
        "yamux" => "Yamux",
        _ => "Universal",
    };
    let cert_hash = listener
        .certificate_hash()
        .map(|hash| format!(", --cert-hash {hash}"))
        .unwrap_or_default();
    let message = match &rawsocket_endpoint {
        Some(_) => format!("Listening on {endpoint} (WebSocket)"),
        None if kind == "webtransport" => format!("Listening on {endpoint} (WebTransport{cert_hash})"),
        None if transport.listener == "unix" && transport.tls.is_some() => {
            format!("Listening on {endpoint} ({transport_name} over TLS)")
        }
        None => format!("Listening on {endpoint} ({transport_name})"),
    };
    tracing::info!(
        target: logging::LIFECYCLE,
        transport = %kind,
        endpoint = %endpoint,
        "{message}"
    );
    if let Some(rawsocket) = &rawsocket_endpoint {
        tracing::info!(
            target: logging::LIFECYCLE,
            transport = %kind,
            endpoint = %rawsocket,
            "Listening on {rawsocket} (RawSocket)"
        );
    }
    if let Some(webtransport) = webtransport {
        let endpoint = listener.webtransport_endpoint(webtransport);
        tracing::info!(
            target: logging::LIFECYCLE,
            transport = "webtransport",
            endpoint = %endpoint,
            "Listening on {endpoint} (WebTransport{cert_hash})"
        );
    }
    if transport.yamux {
        let endpoint = listener.yamux_endpoint(transport);
        tracing::info!(
            target: logging::LIFECYCLE,
            transport = "yamux",
            endpoint = %endpoint,
            "Listening on {endpoint} (Yamux)"
        );
    }
    if let Some(address) = listener.cert_hash_address() {
        let endpoint = format_args!("http://{address}/wt-cert-hash");
        tracing::info!(
            target: logging::LIFECYCLE,
            endpoint = %endpoint,
            "Serving WebTransport certificate fingerprint at {endpoint}"
        );
    }
    endpoint
}
