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
mod quota_store;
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
    /// Create a starter router, controller or agent.
    #[command(help_template = init::HELP, disable_help_subcommand = true, subcommand_value_name = "MODE")]
    Init {
        #[command(subcommand)]
        mode: init::Mode,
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

// The selected parser checks all fields and rejects mixed configurations.
#[derive(serde::Deserialize)]
struct Header {
    controller: Option<serde::de::IgnoredAny>,
    agent: Option<serde::de::IgnoredAny>,
}

#[tokio::main]
pub async fn run(command: Command) -> Result<()> {
    let command = match command {
        Command::Init { mode } => return init::run(mode),
        command => command,
    };
    let (Command::Validate(args) | Command::Serve { args, .. }) = &command else {
        unreachable!("init returned above");
    };
    let file = match &args.config {
        Some(path) => path.as_path(),
        None => default_config()?,
    };

    let text = std::fs::read_to_string(file)?;
    let base = file.parent().unwrap_or(Path::new("."));
    let header: Header = config::yaml(&text)?;
    let is_controller = header.controller.is_some();
    if is_controller || header.agent.is_some() {
        let serving = matches!(command, Command::Serve { .. });
        if let Command::Serve { log_level, .. } = &command {
            logging::init(log_level.as_deref().unwrap_or("info").parse()?)?;
        }
        if is_controller {
            return controller::run(&text, base, serving).await;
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
    // Resolve paths on reload as at startup, or listeners with files would look changed.
    let result = serve(&control, file, shutdown).await;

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

fn default_config() -> Result<&'static Path> {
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
        (false, false) => Err(
            "No configuration found at xconn/xconn.yaml or xconn.yaml. Run xconn init router or pass --config.".into(),
        ),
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
