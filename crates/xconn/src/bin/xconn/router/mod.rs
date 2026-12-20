mod agent;
mod attempts;
mod cert_hash;
mod cluster;
mod config;
mod controller;
mod desired;
mod iam;
mod init;
mod listener;
mod logging;
mod runtime;
mod store;

use clap::Subcommand;
use config::Result;
use desired::Desired;
use runtime::Runtime;
use std::path::{Path, PathBuf};

#[derive(clap::Args)]
pub struct ConfigArgs {
    /// Path to the configuration file.
    #[arg(short, long)]
    config: Option<PathBuf>,
}

#[derive(Subcommand)]
pub enum Command {
    /// Create a starter configuration. Defaults to a standalone router.
    Init {
        #[command(flatten)]
        args: ConfigArgs,
        /// Create a local controller, enrollment token and cluster configuration.
        #[arg(long, conflicts_with = "agent")]
        controller: bool,
        /// Create an agent bootstrap referencing the controller token and CA.
        #[arg(long)]
        agent: bool,
    },
    /// Validate the configuration without opening listeners.
    Validate(ConfigArgs),
    /// Run a router, controller or agent in the foreground.
    Serve {
        #[command(flatten)]
        args: ConfigArgs,
        /// Override the configured log level for this run.
        #[arg(long, value_name = "LEVEL", value_parser = config::LOG_LEVELS)]
        log_level: Option<String>,
    },
}

// Old agents use controller.url and old controllers have a top-level realm.
// The selected parser checks all fields and rejects mixed configurations.
#[derive(serde::Deserialize)]
struct Header {
    realm: Option<serde::de::IgnoredAny>,
    controller: Option<std::collections::HashMap<String, serde::de::IgnoredAny>>,
    agent: Option<serde::de::IgnoredAny>,
}

#[tokio::main]
pub async fn run(command: Command) -> Result<()> {
    let initializing = matches!(command, Command::Init { .. });
    let args = match &command {
        Command::Init { args, .. } | Command::Validate(args) | Command::Serve { args, .. } => args,
    };
    let file = match &args.config {
        Some(path) => path.as_path(),
        None => default_config(initializing)?,
    };

    if let Command::Init { controller, agent, .. } = command {
        return init::run(file, controller, agent);
    }

    let text = std::fs::read_to_string(file)?;
    let base = file.parent().unwrap_or(Path::new("."));
    let header: Header = config::yaml(&text)?;
    let legacy = header.realm.is_some();
    let is_controller = legacy
        || header
            .controller
            .as_ref()
            .is_some_and(|fields| !fields.contains_key("url"));
    if is_controller || header.agent.is_some() || header.controller.is_some() {
        let serving = matches!(command, Command::Serve { .. });
        if let Command::Serve { log_level, .. } = &command {
            logging::init(log_level.as_deref().unwrap_or("info").parse()?)?;
        }
        if is_controller {
            return controller::run(&text, base, legacy, serving).await;
        }
        let agent = agent::Agent::parse(&text, base)?;
        if serving {
            return agent.run(base, shutdown_signal()?).await;
        }
        println!("Configuration valid");
        return Ok(());
    }
    let mut desired = Desired::parse(&text, base, 1)?;
    let config = &mut desired.config;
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
    let (runtime, connect) = Runtime::start(&mut desired).await?;
    let session = runtime.management_session();
    let control = agent::control(Some(runtime));
    if desired.config.runtime_config
        && let Some(session) = session
    {
        agent::register(&session, "io.xconn.mgmt", &control, base, false).await?;
    }
    let shutdown = shutdown_signal()?;
    desired.config.log_realms();
    let path = config_path.display();
    tracing::info!(target: logging::LIFECYCLE, config = %path, "Router ready (config {path})");
    if let Some(connect) = &connect {
        tracing::info!(target: logging::LIFECYCLE, "Try it: xconn register example.echo {connect}");
        tracing::info!(target: logging::LIFECYCLE, "   then: xconn call example.echo hello {connect}");
    }
    drop(desired);
    let result = serve(&control, &config_path, shutdown).await;

    agent::stop(control).await;

    tracing::info!(target: logging::LIFECYCLE, "Router stopped");
    result
}

async fn serve(control: &agent::Control, path: &Path, shutdown: impl Future<Output = Result<()>>) -> Result<()> {
    #[cfg(unix)]
    {
        let mut reload = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                result = &mut shutdown => return result,
                _ = reload.recv() => {}
            }
            let mut guard = control.lock().await;
            let runtime = guard.as_mut().unwrap();
            let next = runtime.snapshot.revision + 1;
            let result = async { runtime.apply(Desired::load(path, next)?).await }.await;
            match result {
                Ok(()) => tracing::info!(target: logging::LIFECYCLE, "Applied router revision {next}"),
                Err(err) => tracing::warn!(target: logging::LIFECYCLE, "Router reload rejected: {err}"),
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (control, path);
        shutdown.await
    }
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
