//! Administrator client for the controller cluster procedures.
use crate::client::transport::Trust;
use clap::{Args, Subcommand};
use std::{fs, path::PathBuf};
use xconn::Value;
use xconn::{Codec, wampproto::authenticators::cryptosign::CryptoSignAuthenticator};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Connection options can follow the command and can come from the environment.
#[derive(Args)]
pub struct Options {
    /// Controller WSS endpoint.
    #[arg(long, global = true, env = "XCONN_CONTROLLER_URL")]
    url: Option<String>,
    #[arg(
        long,
        global = true,
        env = "XCONN_CONTROLLER_REALM",
        default_value = "infrastructure"
    )]
    realm: String,
    /// Administrator identity in the controller bootstrap.
    #[arg(long, global = true, env = "XCONN_CONTROLLER_AUTHID")]
    authid: Option<String>,
    #[arg(long, global = true, env = "XCONN_CONTROLLER_PRIVATE_KEY_FILE")]
    private_key_file: Option<PathBuf>,
    #[arg(long, global = true, env = "XCONN_CONTROLLER_CA_CERT")]
    ca_cert: Option<PathBuf>,
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// List configured cluster names.
    List,
    /// Create a cluster from an enrollment token file and a router document.
    Create {
        name: String,
        #[arg(long)]
        token_file: PathBuf,
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Show the desired revision and router document.
    Get { name: String },
    /// Compare desired and applied revisions across live members.
    Status { name: String },
    /// Append a configuration if the expected revision is still current.
    Apply {
        name: String,
        #[arg(long)]
        expected: u64,
        #[arg(short, long)]
        config: PathBuf,
    },
    /// List revisions, authors and rollback sources.
    History { name: String },
    /// Copy an earlier document into a new revision.
    Rollback {
        name: String,
        #[arg(long)]
        expected: u64,
        #[arg(long)]
        revision: u64,
    },
}

impl Action {
    fn request(self) -> Result<(&'static str, Vec<Value>)> {
        use Value::{Str, UInt};
        Ok(match self {
            Self::List => ("list", vec![]),
            Self::Create {
                name,
                token_file,
                config,
            } => (
                "create",
                vec![
                    Str(name),
                    Str(fs::read_to_string(token_file)?.trim().to_owned()),
                    Str(fs::read_to_string(config)?),
                ],
            ),
            Self::Get { name } => ("get", vec![Str(name)]),
            Self::Status { name } => ("status", vec![Str(name)]),
            Self::Apply { name, expected, config } => (
                "apply",
                vec![Str(name), UInt(expected), Str(fs::read_to_string(config)?)],
            ),
            Self::History { name } => ("history", vec![Str(name)]),
            Self::Rollback {
                name,
                expected,
                revision,
            } => ("rollback", vec![Str(name), UInt(expected), UInt(revision)]),
        })
    }
}

#[tokio::main]
pub async fn run(options: Options) -> Result<()> {
    let (operation, args) = options.action.request()?;
    let address = options.url.ok_or("missing --url or XCONN_CONTROLLER_URL")?;
    let authid = options.authid.ok_or("missing --authid or XCONN_CONTROLLER_AUTHID")?;
    let key_file = options
        .private_key_file
        .ok_or("missing --private-key-file or XCONN_CONTROLLER_PRIVATE_KEY_FILE")?;
    let url = url::Url::parse(&address)?;
    if url.scheme() != "wss" || !url.username().is_empty() || url.password().is_some() {
        return Err("cluster commands require a wss URL without credentials".into());
    }
    let key = fs::read_to_string(key_file)?;
    let auth = CryptoSignAuthenticator::try_new(&authid, key.trim(), Default::default())?;
    let session = Trust::controller(options.ca_cert)?
        .connect(&address, &options.realm, Box::new(Codec::MsgPack), Box::new(auth))
        .await?;
    let response = session
        .call(&format!("io.xconn.controller.cluster.{operation}"))
        .args(args)
        .option("timeout", 15000)
        .send()
        .await?;
    let _ = session.close().await;
    if let Some(error) = response.error {
        return Err(match error.args.as_deref() {
            Some([Value::Str(reason), ..]) => format!("cluster {operation} failed ({}): {reason}", error.uri),
            _ => format!("cluster {operation} failed ({})", error.uri),
        }
        .into());
    }
    let Some([value]) = response.args.as_deref() else {
        return Err("missing controller result".into());
    };
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}
