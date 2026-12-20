mod attempts;
mod cert_hash;
mod config;
mod iam;
mod init;
mod listener;
mod logging;

use clap::Subcommand;
use config::{Config, Result};
use std::path::{Path, PathBuf};
use xconn::management::Management;
use xconn::router::ROUTER_AUTH_METHOD;

#[derive(clap::Args)]
pub struct ConfigArgs {
    /// Path to the router configuration file.
    #[arg(short, long)]
    config: Option<PathBuf>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Create a starter config, cryptosign keys, and TLS files.
    Init(ConfigArgs),
    /// Validate the configuration without opening listeners.
    Validate(ConfigArgs),
    /// Run the router in the foreground.
    Serve {
        #[command(flatten)]
        args: ConfigArgs,
        /// Override the configured log level for this run.
        #[arg(long, value_name = "LEVEL", value_parser = config::LOG_LEVELS)]
        log_level: Option<String>,
    },
}

#[tokio::main]
pub async fn run(command: Command) -> Result<()> {
    let initializing = matches!(command, Command::Init(_));
    let args = match &command {
        Command::Init(args) | Command::Validate(args) | Command::Serve { args, .. } => args,
    };
    let file = match &args.config {
        Some(path) => path.as_path(),
        None => default_config(initializing)?,
    };

    if initializing {
        return init::run(file);
    }

    let mut config = Config::load(file)?;
    // Check includes TLS parsing and key/certificate matching, without binding.
    for transport in &config.transports {
        if let Some(tls) = &transport.tls {
            listener::tls_config(tls)?;
        }
    }

    let Command::Serve { log_level, .. } = &command else {
        if let Some(cluster) = config.cluster.take() {
            cluster.validate()?;
        }
        println!("Configuration valid");
        return Ok(());
    };
    let level = log_level
        .as_deref()
        .map(str::parse)
        .transpose()?
        .unwrap_or_else(|| config.log_level());
    logging::init(level)?;

    let config_path = std::path::absolute(file)?;
    let (router, cluster) = if let Some(settings) = config.cluster.take() {
        let (router, cluster) = xconn::Router::clustered(settings).await?;
        tracing::info!(target: logging::LIFECYCLE, "Cluster listening on {}", cluster.local_addr);
        (router, Some(cluster))
    } else {
        (xconn::Router::new(), None)
    };
    let (router, management_config) = config.router(router)?;
    let _management = match management_config {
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
    let mut listeners = Vec::new();

    let mut connect = None;
    let shared = config.shared_udp_ports();
    for (index, transport) in config.transports.iter().enumerate() {
        // WebTransport sharing a port is bound with its QUIC listener.
        if shared.values().any(|&webtransport| webtransport == index) {
            continue;
        }
        let webtransport = shared.get(&index).map(|&webtransport| &config.transports[webtransport]);
        let kind = &transport.kind;
        let address = &transport.address;

        match listener::Listener::bind(router.clone(), transport, webtransport).await {
            Ok(listener) => {
                let (endpoint, rawsocket_endpoint) = listener.endpoints(transport);
                let transport_name = match kind.as_str() {
                    "websocket" => "WebSocket",
                    "rawsocket" => "RawSocket",
                    "quic" => "QUIC",
                    "webtransport" => "WebTransport",
                    "yamux" => "Yamux",
                    _ => "Universal",
                };
                let message = match &rawsocket_endpoint {
                    Some(_) => format!("Listening on {endpoint} (WebSocket)"),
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
                        "Listening on {endpoint} (WebTransport)"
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
                if connect.is_none()
                    && let Some(realm) = config.anonymous_realm()
                {
                    let trust = match (&transport.tls, listener.certificate_hash()) {
                        (Some(tls), _) => format!(" --ca-cert {}", tls.cert.display()),
                        (None, Some(hash)) => format!(" --cert-hash {hash}"),
                        (None, None) => String::new(),
                    };
                    // A wildcard address is where the router listens, not one a client can reach.
                    let url = endpoint
                        .replacen("://0.0.0.0:", "://127.0.0.1:", 1)
                        .replacen("://[::]:", "://[::1]:", 1);
                    connect = Some(format!("--url {url}{trust} --realm {realm}"));
                }
                if let Some(address) = listener.cert_hash_address() {
                    let endpoint = format_args!("http://{address}/wt-cert-hash");
                    tracing::info!(
                        target: logging::LIFECYCLE,
                        endpoint = %endpoint,
                        "Serving WebTransport certificate fingerprint at {endpoint}"
                    );
                }
                listeners.push(listener);
            }
            Err(error) => {
                router.close();
                if let Some(cluster) = cluster {
                    cluster.shutdown().await;
                }
                let kind = match webtransport {
                    Some(_) => "quic and webtransport",
                    None => kind,
                };
                return Err(format!("Could not bind the {kind} listener at {address}: {error}").into());
            }
        }
    }

    let shutdown = shutdown_signal()?;
    config.log_realms();
    let path = config_path.display();
    tracing::info!(target: logging::LIFECYCLE, config = %path, "Router ready (config {path})");
    if let Some(connect) = &connect {
        tracing::info!(target: logging::LIFECYCLE, "Try it: xconn register example.echo {connect}");
        tracing::info!(target: logging::LIFECYCLE, "   then: xconn call example.echo hello {connect}");
    }
    let result = shutdown.await;

    for listener in &listeners {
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
            .map(|listener| listener.finish(has_connected_clients)),
    )
    .await;

    tracing::info!(target: logging::LIFECYCLE, "Router stopped");
    result
}

fn default_config(initializing: bool) -> Result<&'static Path> {
    let nested = Path::new("xconn/xconn.yaml");
    let local = Path::new("xconn.yaml");

    let nested_exists = match nested.try_exists() {
        Err(error) if error.kind() == std::io::ErrorKind::NotADirectory => false,
        result => result?,
    };
    match (nested_exists, local.try_exists()?) {
        (true, true) => Err("Both xconn/xconn.yaml and xconn.yaml exist. Use --config to choose one.".into()),
        (true, false) => Ok(nested),
        (false, true) => Ok(local),
        (false, false) if initializing => Ok(nested),
        (false, false) => {
            Err("No configuration found at xconn/xconn.yaml or xconn.yaml. Run xconn init or pass --config.".into())
        }
    }
}

fn shutdown_signal() -> Result<impl std::future::Future<Output = Result<()>>> {
    #[cfg(unix)]
    {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            };
            Ok(())
        })
    }

    #[cfg(not(unix))]
    {
        Ok(async {
            tokio::signal::ctrl_c().await?;
            Ok(())
        })
    }
}
