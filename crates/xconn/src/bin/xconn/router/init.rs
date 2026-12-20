//! Starter configurations for a router, a controller and its agents.
use std::{
    fmt::Write as _,
    io::{self, Write},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
};
use xconn::wampproto::authenticators::cryptosign::{generate_cryptosign_challenge, generate_cryptosign_keypair};

use super::{agent::valid_id, config::Result, listener::generate_tls_identity};
use crate::keygen::write_file;

pub const HELP: &str = "{about}

{usage-heading} {usage}

Modes:
  router      A standalone router
  controller  A controller that provisions agents
  agent       A router that takes its settings from a controller

Examples:
  xconn init router
  xconn init controller --host controller.example.com
  xconn init agent --from controller

Options:
{options}";

#[derive(clap::Subcommand)]
pub enum Mode {
    /// A standalone router with a TLS identity and a cryptosign key pair.
    Router {
        #[command(flatten)]
        output: Output,
        /// Address of the starter listeners. Yamux uses the next port.
        #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// Name of the starter realm.
        #[arg(long, value_name = "NAME", default_value = "realm1")]
        realm: String,
    },
    /// A controller with a TLS identity, an enrollment token and a cluster document.
    Controller {
        #[command(flatten)]
        output: Output,
        /// Address agents connect to.
        #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:8443")]
        listen: SocketAddr,
        /// Host name or IP address agents use to reach the controller. Repeat for more names.
        #[arg(long, value_name = "NAME")]
        host: Vec<String>,
        /// Name of the cluster agents enroll in.
        #[arg(long, value_name = "NAME", default_value = "workers")]
        cluster: String,
    },
    /// An agent bootstrap that enrolls in a controller's cluster.
    Agent {
        #[command(flatten)]
        output: Output,
        /// Controller directory to copy the enrollment token, cluster secret and certificate
        /// from, and to read the URL, realm and cluster name from.
        #[arg(long, value_name = "DIR")]
        from: Option<PathBuf>,
        /// Controller URL [default: from --from, or wss://127.0.0.1:8443]
        #[arg(long, value_name = "URL")]
        url: Option<String>,
        /// Name of the cluster to enroll in [default: from --from, or workers]
        #[arg(long, value_name = "NAME")]
        cluster: Option<String>,
        /// Address other routers reach this one on for cluster links. With a loopback
        /// controller URL, a free local port is picked.
        #[arg(long, value_name = "ADDR")]
        cluster_address: Option<SocketAddr>,
    },
}

#[derive(clap::Args)]
pub struct Output {
    /// Directory for the configuration and its files [default: the mode name, or xconn for a router]
    #[arg(short, long, value_name = "DIR")]
    dir: Option<PathBuf>,
    /// Replace existing files.
    #[arg(long)]
    force: bool,
}

/// A file to create, with its contents and Unix permissions.
struct File {
    name: String,
    contents: Vec<u8>,
    mode: u32,
}

impl File {
    fn private(name: impl Into<String>, contents: impl Into<Vec<u8>>) -> Self {
        Self {
            name: name.into(),
            contents: contents.into(),
            mode: 0o600,
        }
    }

    fn public(name: impl Into<String>, contents: impl Into<Vec<u8>>) -> Self {
        Self {
            mode: 0o644,
            ..Self::private(name, contents)
        }
    }
}

/// The files of a starter and the commands to run next. `CONFIG` stands for its configuration path.
type Starter = (Vec<File>, Vec<String>);

pub(super) fn run(mode: Mode) -> Result<()> {
    let (output, default_dir, (files, next)) = match mode {
        Mode::Router { output, listen, realm } => (output, "xconn", router(listen, &realm)?),
        Mode::Controller {
            output,
            listen,
            host,
            cluster,
        } => (output, "controller", controller(listen, host, &cluster)?),
        Mode::Agent {
            output,
            from,
            url,
            cluster,
            cluster_address,
        } => (output, "agent", agent(from, url, cluster, cluster_address)?),
    };
    let dir = output.dir.unwrap_or_else(|| default_dir.into());
    let paths = write(&dir, &files, output.force)?;

    let config = dir.join("xconn.yaml").display().to_string();
    let mut summary = String::from("Created\n");
    for path in &paths {
        writeln!(summary, "  {}", path.display())?;
    }
    summary.push_str("Next\n");
    for line in next {
        writeln!(summary, "  {}", line.replace("CONFIG", &config))?;
    }
    io::stdout().lock().write_all(summary.as_bytes())?;
    Ok(())
}

/// Write every file or none of them, and return their paths.
fn write(dir: &Path, files: &[File], force: bool) -> Result<Vec<PathBuf>> {
    let paths: Vec<_> = files.iter().map(|file| dir.join(&file.name)).collect();
    if !force && let Some(path) = paths.iter().find(|path| path.exists()) {
        return Err(format!("{} already exists. Pass --force to replace it.", path.display()).into());
    }
    std::fs::create_dir_all(dir)?;
    for (index, (path, file)) in paths.iter().zip(files).enumerate() {
        let result = match std::fs::remove_file(path) {
            Err(error) if force && error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => write_file(path, &file.contents, file.mode),
        };
        if let Err(error) = result {
            for created in &paths[..index] {
                let _ = std::fs::remove_file(created);
            }
            return Err(format!("Could not create {}: {error}", path.display()).into());
        }
    }
    Ok(paths)
}

/// Certificate names: local names, the address when it is specific, and any extra host names.
fn tls_names(addr: SocketAddr, hosts: Vec<String>) -> Vec<String> {
    let mut names: Vec<String> = vec!["localhost".into(), "127.0.0.1".into(), "::1".into()];
    let ip = (!addr.ip().is_unspecified()).then(|| addr.ip().to_string());
    for host in ip.into_iter().chain(hosts) {
        if !names.contains(&host) {
            names.push(host);
        }
    }
    names
}

fn tls_files(names: Vec<String>) -> Result<[File; 2]> {
    let (cert, key) = generate_tls_identity(names, time::Duration::days(365))?;
    Ok([
        File::private("tls-key.pem", key.serialize_pem()),
        File::public("tls-cert.pem", cert.pem()),
    ])
}

fn router(listen: SocketAddr, realm: &str) -> Result<Starter> {
    if realm.is_empty() {
        return Err("the realm name must not be empty".into());
    }
    let mut yamux = listen;
    yamux.set_port(
        listen
            .port()
            .checked_add(1)
            .ok_or("the listen port must be below 65535")?,
    );
    let (port, next) = (listen.port().to_string(), yamux.port().to_string());
    let config = include_str!("config.yaml")
        .replace("127.0.0.1:8080", &yaml_address(listen))
        .replace("127.0.0.1:8081", &yaml_address(yamux))
        .replace("TCP 8080", &format!("TCP {port}"))
        .replace("UDP 8080", &format!("UDP {port}"))
        .replace("TCP 8081", &format!("TCP {next}"))
        .replace("UDP 8081", &format!("UDP {next}"))
        .replace("  realm1:\n", &format!("  {realm}:\n"));
    let (public_key, private_key) = generate_cryptosign_keypair()?;
    let mut files = vec![File::private("xconn.yaml", config)];
    files.extend(tls_files(tls_names(listen, Vec::new()))?);
    files.push(File::private("router.key", format!("{private_key}\n")));
    files.push(File::public("router.pub", format!("{public_key}\n")));
    Ok((files, vec!["xconn serve -c CONFIG".into()]))
}

fn check_cluster(name: &str) -> Result<()> {
    if !valid_id(name) {
        return Err("use up to 64 ASCII letters, digits or underscores for the cluster name".into());
    }
    Ok(())
}

fn controller(listen: SocketAddr, hosts: Vec<String>, cluster: &str) -> Result<Starter> {
    check_cluster(cluster)?;
    let config = format!(
        "version: '1'
controller:
  listen: {}
  realm: infrastructure
  tls:
    cert: tls-cert.pem
    key: tls-key.pem
  clusters:
    {cluster}:
      enrollment_token_file: {cluster}.token
      desired: {cluster}.yaml
",
        yaml_address(listen)
    );
    let mut files = vec![File::private("xconn.yaml", config)];
    files.extend(tls_files(tls_names(listen, hosts))?);
    files.push(File::private(
        format!("{cluster}.token"),
        format!("{}\n", generate_cryptosign_challenge()?),
    ));
    files.push(File::private(format!("{cluster}.yaml"), include_str!("workers.yaml")));
    // Agents read the cluster secret as raw bytes: 64 random hex digits hold 256 bits.
    files.push(File::private("cluster.key", generate_cryptosign_challenge()?));
    Ok((files, vec!["xconn serve -c CONFIG".into()]))
}

/// What an agent takes from its controller's directory.
struct Source {
    url: String,
    realm: String,
    cluster: String,
    files: Vec<File>,
}

/// Read a controller configuration in `dir` and the files its agents need.
fn source(dir: &Path, cluster: Option<String>) -> Result<Source> {
    let path = dir.join("xconn.yaml");
    let text = std::fs::read_to_string(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let root: serde_json::Value = super::config::yaml(&text)?;
    let controller = &root["controller"];
    let not_controller = || format!("{} is not a controller configuration", path.display());
    let listen: SocketAddr = controller["listen"].as_str().ok_or_else(not_controller)?.parse()?;
    let realm = controller["realm"].as_str().ok_or_else(not_controller)?.to_owned();
    let cert = controller["tls"]["cert"].as_str().ok_or_else(not_controller)?;
    let clusters = controller["clusters"].as_object().filter(|map| !map.is_empty());
    let clusters = clusters.ok_or_else(|| format!("{} has no clusters to enroll in", path.display()))?;
    let cluster = match cluster {
        Some(name) => name,
        None if clusters.len() == 1 => clusters.keys().next().unwrap().clone(),
        None => return Err("the controller has several clusters. Choose one with --cluster.".into()),
    };
    let token = clusters
        .get(&cluster)
        .ok_or_else(|| format!("the controller has no cluster {cluster}"))?["enrollment_token_file"]
        .as_str()
        .ok_or_else(|| format!("cluster {cluster} has no enrollment token"))?;
    let read = |name: &str| {
        let path = dir.join(name);
        std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))
    };
    let mut files = vec![
        File::private(format!("{cluster}.token"), read(token)?),
        File::public("controller-ca.pem", read(cert)?),
    ];
    if dir.join("cluster.key").exists() {
        files.push(File::private("cluster.key", read("cluster.key")?));
    }
    let mut host = listen;
    if host.ip().is_unspecified() {
        host.set_ip(if host.is_ipv6() {
            IpAddr::from(std::net::Ipv6Addr::LOCALHOST)
        } else {
            IpAddr::from([127, 0, 0, 1])
        });
    }
    Ok(Source {
        url: format!("wss://{host}"),
        realm,
        cluster,
        files,
    })
}

fn agent(
    from: Option<PathBuf>,
    url: Option<String>,
    cluster: Option<String>,
    cluster_address: Option<SocketAddr>,
) -> Result<Starter> {
    let source = match from {
        Some(dir) => source(&dir, cluster)?,
        None => Source {
            url: "wss://127.0.0.1:8443".into(),
            realm: "infrastructure".into(),
            cluster: cluster.unwrap_or_else(|| "workers".into()),
            files: Vec::new(),
        },
    };
    let Source {
        realm, cluster, files, ..
    } = &source;
    let url = url.as_deref().unwrap_or(&source.url);
    check_cluster(cluster)?;
    let parsed = url::Url::parse(url)?;
    if parsed.scheme() != "wss" {
        return Err("the controller URL must use wss".into());
    }
    let loopback = match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(name)) => name == "localhost",
        None => false,
    };
    let cluster_address = match cluster_address {
        Some(addr) => Some(addr),
        None if loopback => Some(free_local_address()?),
        None => None,
    };
    let mut config = format!(
        "version: '1'
agent:
  url: {url}
  realm: {realm}
  cluster: {cluster}
  enrollment_token_file: {cluster}.token
  ca_cert: controller-ca.pem
"
    );
    if let Some(addr) = cluster_address {
        writeln!(config, "  cluster_address: {}", yaml_address(addr))?;
    }
    let mut next = Vec::new();
    if files.is_empty() {
        next.push(format!(
            "Copy {cluster}.token and cluster.key from the controller, and its tls-cert.pem as controller-ca.pem"
        ));
    }
    next.push("xconn serve -c CONFIG".into());
    let mut all = vec![File::private("xconn.yaml", config)];
    all.extend(source.files);
    Ok((all, next))
}

/// An address as a YAML scalar: IPv6 addresses start with `[`, so they are quoted.
fn yaml_address(addr: SocketAddr) -> String {
    if addr.is_ipv6() {
        format!("'{addr}'")
    } else {
        addr.to_string()
    }
}

/// A loopback address with a port that was free when the agent was created.
fn free_local_address() -> Result<SocketAddr> {
    Ok(std::net::TcpListener::bind((IpAddr::from([127, 0, 0, 1]), 0))?.local_addr()?)
}
