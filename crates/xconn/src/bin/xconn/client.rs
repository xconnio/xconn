mod certificate_check;
pub(crate) mod transport;

use clap::Args;
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    future::ready,
    io::{self, IsTerminal, Write},
    ops::Range,
    sync::Arc,
    time::Instant,
};
use tokio::{
    signal,
    sync::{mpsc, watch},
};
use xconn::wampproto::authenticators::{
    anonymous::AnonymousAuthenticator, authenticator::ClientAuthenticator, cryptosign::CryptoSignAuthenticator,
    ticket::TicketAuthenticator, wampcra::WAMPCRAAuthenticator,
};
use xconn::{Codec, Serializer, Value};
use xconn::{Result as RpcResult, session::Session};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Args)]
pub struct Connection {
    /// Print connection details to standard error. Repeat for debug output from all libraries.
    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,
    /// Router URL.
    #[arg(long, default_value = "xconn://localhost:8080")]
    url: String,
    #[command(flatten)]
    trust: transport::Trust,
    /// Realm to join.
    #[arg(long, default_value = "realm1")]
    realm: String,
    /// Authentication ID.
    #[arg(long)]
    authid: Option<String>,
    /// Secret for challenge-response authentication.
    #[arg(long, group = "credentials")]
    secret: Option<String>,
    /// Hex-encoded Ed25519 private key for cryptosign authentication.
    #[arg(long, group = "credentials")]
    private_key: Option<String>,
    /// Read a hex-encoded Ed25519 private key from a file.
    #[arg(long, value_name = "PATH", group = "credentials")]
    private_key_file: Option<std::path::PathBuf>,
    /// Authentication ticket.
    #[arg(long, group = "credentials")]
    ticket: Option<String>,
    /// Message serializer (json, msgpack, or cbor).
    #[arg(long, default_value = "msgpack")]
    serializer: String,
}

impl Connection {
    async fn connect(&self) -> Result<Session> {
        let serializer: Box<dyn Serializer> = match Codec::from_name(&self.serializer.to_ascii_lowercase()) {
            Some(codec) => Box::new(codec),
            None => {
                return Err(format!("Unknown serializer '{}'. Use json, msgpack, or cbor.", self.serializer).into());
            }
        };
        let authid = self.authid.as_deref().unwrap_or("");
        let extra = HashMap::new();
        let key_from_file = self
            .private_key_file
            .as_ref()
            .map(std::fs::read_to_string)
            .transpose()?;
        let private_key = self
            .private_key
            .as_deref()
            .or_else(|| key_from_file.as_deref().map(str::trim));

        let authenticator: Box<dyn ClientAuthenticator> = if let Some(key) = private_key {
            Box::new(CryptoSignAuthenticator::try_new(authid, key, extra)?)
        } else if let Some(secret) = &self.secret {
            Box::new(WAMPCRAAuthenticator::new(authid, secret, extra))
        } else if let Some(ticket) = &self.ticket {
            Box::new(TicketAuthenticator::new(authid, ticket, extra))
        } else {
            Box::new(AnonymousAuthenticator::new(authid, extra))
        };

        tracing::debug!("Serializer: {}", self.serializer.to_ascii_lowercase());
        self.trust
            .connect(&self.url, &self.realm, serializer, authenticator)
            .await
    }
}

#[derive(Args)]
pub struct Sessions {
    /// Total number of sessions to open.
    #[arg(long, alias = "parallel", default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    sessions: u32,
    /// Maximum number of active sessions.
    #[arg(long, alias = "concurrency", default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    max_concurrent_sessions: u32,
}

#[derive(Args)]
pub struct Arguments {
    /// Positional arguments. Numbers and booleans are inferred. Use --payload for exact types.
    args: Vec<String>,
    /// Keyword argument. Repeat this flag to supply multiple arguments.
    #[arg(short = 'k', long = "kwarg", value_name = "KEY=VALUE", value_parser = parse_pair)]
    kwargs: Vec<(String, Value)>,
    /// Protocol request option. Repeat this flag to supply multiple options.
    #[arg(short = 'o', long = "option", value_name = "KEY=VALUE", value_parser = parse_pair)]
    options: Vec<(String, Value)>,
    /// JSON object with an optional "args" array and an optional "kwargs" object.
    #[arg(long, value_name = "JSON", conflicts_with_all = ["args", "kwargs"], value_parser = parse_payload)]
    payload: Option<Payload>,
}

impl Sessions {
    /// `count` sessions, all active at once.
    pub fn all_at_once(count: u32) -> Self {
        Self {
            sessions: count,
            max_concurrent_sessions: count,
        }
    }
}

impl Arguments {
    pub(super) fn has_option(&self, name: &str) -> bool {
        self.options.iter().any(|(key, _)| key == name)
    }

    fn payloads(&self, repeat: u32) -> impl Iterator<Item = (Payload, HashMap<String, Value>)> {
        let payload = self.payload.clone().unwrap_or_else(|| Payload {
            args: self.args.iter().map(|arg| parse_value(arg)).collect(),
            kwargs: self.kwargs.iter().cloned().collect(),
        });
        let options = self.options.iter().cloned().collect();
        std::iter::repeat_n((payload, options), repeat as usize)
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    #[serde(default)]
    args: Vec<Value>,
    #[serde(default)]
    kwargs: HashMap<String, Value>,
}

fn parse_payload(input: &str) -> std::result::Result<Payload, String> {
    if !input.trim_start().starts_with('{') {
        return Err("Expected a JSON object with optional args and kwargs fields.".to_owned());
    }
    serde_json::from_str(input).map_err(|error| error.to_string())
}

pub enum Operation {
    Call {
        procedure: String,
        args: Arguments,
        repeat: u32,
        in_flight: u32,
        quiet: bool,
        time: bool,
    },
    Register(String, bool),
    Publish {
        topic: String,
        args: Arguments,
        repeat: u32,
        in_flight: u32,
        time: bool,
        no_ack: bool,
    },
    Subscribe(String, bool),
}

struct Timing {
    connect: Range<Instant>,
    work: Range<Instant>,
    disconnect: Range<Instant>,
}

impl Timing {
    fn merge(&mut self, other: Self) {
        // Sessions can finish in any order. Count overlapping time only once.
        for (span, next) in [
            (&mut self.connect, other.connect),
            (&mut self.work, other.work),
            (&mut self.disconnect, other.disconnect),
        ] {
            span.start = span.start.min(next.start);
            span.end = span.end.max(next.end);
        }
    }

    fn report(&self, sessions: u32, operation: &Operation) {
        let (repeat, count_label, time_label, rate_label) = match *operation {
            Operation::Call { repeat, .. } => (repeat, "Calls:", "Call time:", "RPC/s:"),
            Operation::Publish { repeat, .. } => (repeat, "Publications:", "Publish time:", "Publications/s:"),
            _ => return,
        };
        let total = u64::from(sessions) * u64::from(repeat);
        let seconds = |span: &Range<Instant>| (span.end - span.start).as_secs_f64();
        let work = seconds(&self.work);
        let _ = writeln!(
            io::stderr().lock(),
            "Sessions:        {sessions}\n\
             {count_label:<17}{total}\n\
             Connect time:    {:.6} s\n\
             {time_label:<17}{work:.6} s\n\
             Disconnect time: {:.6} s\n\
             Total time:      {:.6} s\n\
             {rate_label:<17}{:.0}",
            seconds(&self.connect),
            seconds(&self.disconnect),
            (self.disconnect.end - self.connect.start).as_secs_f64(),
            total as f64 / work
        );
    }
}

#[test]
fn timing_spans_overlapping_sessions_in_completion_order() {
    let start = Instant::now();
    let at = |seconds| start + std::time::Duration::from_secs(seconds);
    let mut timing = Timing {
        connect: at(1)..at(3),
        work: at(3)..at(5),
        disconnect: at(5)..at(7),
    };
    timing.merge(Timing {
        connect: at(0)..at(2),
        work: at(2)..at(6),
        disconnect: at(6)..at(8),
    });
    assert_eq!(timing.connect, at(0)..at(3));
    assert_eq!(timing.work, at(2)..at(6));
    assert_eq!(timing.disconnect, at(5)..at(8));
}

pub fn run(
    connection: Connection,
    operation: Operation,
    sessions: Option<Sessions>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let sessions = sessions.unwrap_or(Sessions {
        sessions: 1,
        max_concurrent_sessions: 1,
    });
    if connection.verbose > 0 {
        init_logging(connection.verbose)?;
    }
    // Keep the WebSocket reader and caller on the same thread to avoid cross-worker wakeups.
    let mut runtime = if sessions.sessions == 1
        && matches!(operation, Operation::Call { in_flight, quiet: true, .. } if in_flight > 1)
        && url::Url::parse(&connection.url).is_ok_and(|url| url.scheme() == "ws")
    {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    runtime
        .enable_all()
        .build()?
        .block_on(run_sessions(connection, operation, sessions))
}

/// `-v` shows the CLI's connection details and the connect steps of xconn-core.
/// `-vv` shows debug output from every library, and `-vvv` trace output.
fn init_logging(verbose: u8) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use tracing_subscriber::{
        filter::{LevelFilter, Targets},
        fmt::time::Uptime,
        layer::SubscriberExt,
        util::SubscriberInitExt,
    };
    let filter = match verbose {
        1 => Targets::new()
            .with_target("xconn", LevelFilter::DEBUG)
            .with_target("xconn_core", LevelFilter::DEBUG),
        2 => Targets::new().with_default(LevelFilter::DEBUG),
        _ => Targets::new().with_default(LevelFilter::TRACE),
    };
    let output = tracing_subscriber::fmt::layer()
        .with_timer(Uptime::default())
        .with_level(verbose > 1)
        .with_target(verbose > 1)
        .with_ansi(io::stderr().is_terminal())
        .with_writer(io::stderr);
    tracing_subscriber::registry().with(filter).with(output).try_init()?;
    Ok(())
}

async fn run_sessions(
    connection: Connection,
    operation: Operation,
    sessions: Sessions,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let listening = matches!(operation, Operation::Register(..) | Operation::Subscribe(..));
    let (shutdown, stop) = watch::channel(false);
    let (connection, operation) = (Arc::new(connection), Arc::new(operation));
    // Separate tasks let concurrent sessions run on different workers.
    let mut tasks = stream::iter(0..sessions.sessions)
        .take_while(|_| ready(!*stop.borrow()))
        .map(|_| {
            let (connection, operation, stop) = (connection.clone(), operation.clone(), stop.clone());
            tokio::spawn(async move { run_session(&connection, &operation, stop).await })
        })
        .buffer_unordered(sessions.max_concurrent_sessions as usize)
        .map(|joined| joined.unwrap_or_else(|error| Err(error.into())));
    let interrupt = signal::ctrl_c();
    tokio::pin!(interrupt);

    let mut timing: Option<Timing> = None;
    let mut result = Ok(());
    let mut stopping = false;
    loop {
        tokio::select! {
            signal = &mut interrupt, if listening && !stopping => {
                result = signal.map_err(Into::into);
                stopping = true;
                shutdown.send_replace(true);
            }
            completed = tasks.next() => {
                let Some(completed) = completed else { break };
                if let Ok(Some(next)) = completed {
                    match &mut timing {
                        Some(current) => current.merge(next),
                        None => timing = Some(next),
                    }
                } else if let Err(error) = completed {
                    if result.is_ok() {
                        result = Err(error);
                    }
                    if listening {
                        stopping = true;
                        shutdown.send_replace(true);
                    }
                }
            }
        }
    }
    if result.is_ok()
        && let Some(timing) = timing
    {
        timing.report(sessions.sessions, &operation);
    }
    result.map_err(|error| error as Box<dyn std::error::Error>)
}

async fn run_session(
    connection: &Connection,
    operation: &Operation,
    mut stop: watch::Receiver<bool>,
) -> Result<Option<Timing>> {
    if *stop.borrow() {
        return Ok(None);
    }
    let (output_error, mut output_errors) = mpsc::channel(1);
    let timed = matches!(
        operation,
        Operation::Call { time: true, .. } | Operation::Publish { time: true, .. }
    );
    let started = Instant::now();
    let start = timed.then_some(started);
    let session = tokio::select! {
        result = connection.connect() => result?,
        _ = stop.changed() => return Ok(None),
    };
    let connected = timed.then(Instant::now);
    if connection.verbose > 0 {
        let details = session.details();
        tracing::debug!(
            "Joined realm {} over {} in {:.1?} as session {} (authid {:?}, authrole {:?}, authmethod {:?})",
            details.realm(),
            session.transport().unwrap_or("an unknown transport"),
            started.elapsed(),
            details.id(),
            details.authid(),
            details.auth_role(),
            details.auth_method(),
        );
    }
    let result = tokio::select! {
        Some(error) = output_errors.recv() => Err(error.into()),
        result = execute(&session, operation, &output_error) => result,
        _ = stop.changed() => Ok(()),
    };
    let finished = timed.then(Instant::now);
    let leave = session.leave().await;
    result?;
    leave?;
    Ok(match (start, connected, finished) {
        (Some(start), Some(connected), Some(finished)) => Some(Timing {
            connect: start..connected,
            work: connected..finished,
            disconnect: finished..Instant::now(),
        }),
        _ => None,
    })
}

async fn execute(session: &Session, operation: &Operation, output_error: &mpsc::Sender<io::Error>) -> Result<()> {
    match *operation {
        Operation::Call {
            ref procedure,
            ref args,
            repeat,
            in_flight,
            quiet,
            ..
        } => {
            let mut calls = stream::iter(args.payloads(repeat))
                .map(|(payload, options)| {
                    session
                        .call(procedure)
                        .args(payload.args)
                        .kwargs(payload.kwargs)
                        .options(options)
                        .send()
                })
                .buffer_unordered(in_flight as usize);
            while let Some(response) = calls.next().await {
                let response = response?;
                if let Some(error) = response.error {
                    return Err(error.uri.into());
                }
                if !quiet {
                    print_payload(&response.args.unwrap_or_default(), &response.kwargs.unwrap_or_default())?;
                }
            }
        }
        Operation::Publish {
            ref topic,
            ref args,
            repeat,
            in_flight,
            no_ack,
            ..
        } => {
            let publications = args.payloads(repeat).map(|(payload, options)| async move {
                let response = session
                    .publish(topic)
                    .args(payload.args)
                    .kwargs(payload.kwargs)
                    .options(options)
                    .option("acknowledge", !no_ack)
                    .send()
                    .await?;
                if let Some(response) = response
                    && let Some(error) = response.error
                {
                    return Err(error.uri.into());
                }
                Result::Ok(())
            });
            if in_flight == 1 {
                for publication in publications {
                    publication.await?;
                }
            } else {
                let mut pending = stream::iter(publications).buffer_unordered(in_flight as usize);
                while let Some(result) = pending.next().await {
                    result?;
                }
            }
        }
        Operation::Register(ref procedure, quiet) => {
            let output_error = output_error.clone();
            let request = session.register(procedure, move |invocation| {
                if !quiet && let Err(error) = print_payload(&invocation.args, &invocation.kwargs) {
                    let _ = output_error.try_send(error);
                }
                async move { RpcResult::new(invocation.args, invocation.kwargs) }
            });
            let response = request.option("invoke", "roundrobin").send().await?;
            if let Some(error) = response.error {
                return Err(error.uri.into());
            }
            writeln!(
                io::stderr().lock(),
                "Registered procedure '{procedure}'. Press Ctrl+C to exit."
            )?;
            session.wait_disconnect().await;
            return Err("Lost connection to the router.".into());
        }
        Operation::Subscribe(ref topic, quiet) => {
            let output_error = output_error.clone();
            let response = session
                .subscribe(topic, move |event| {
                    if !quiet && let Err(error) = print_payload(&event.args, &event.kwargs) {
                        let _ = output_error.try_send(error);
                    }
                    ready(())
                })
                .send()
                .await?;
            if let Some(error) = response.error {
                return Err(error.uri.into());
            }
            writeln!(
                io::stderr().lock(),
                "Subscribed to topic '{topic}'. Press Ctrl+C to exit."
            )?;
            session.wait_disconnect().await;
            return Err("Lost connection to the router.".into());
        }
    }
    Ok(())
}

fn parse_value(input: &str) -> Value {
    if input.len() >= 2
        && ((input.starts_with('\'') && input.ends_with('\'')) || (input.starts_with('"') && input.ends_with('"')))
    {
        return Value::Str(input[1..input.len() - 1].to_owned());
    }
    if let Ok(value) = input.parse::<i64>() {
        return Value::Int(value);
    }
    if let Ok(value) = input.parse::<f64>() {
        return Value::Float(value);
    }
    if let Ok(value) = input.parse::<bool>() {
        return Value::Bool(value);
    }
    Value::Str(input.to_owned())
}

fn parse_pair(input: &str) -> std::result::Result<(String, Value), &'static str> {
    match input.split_once('=') {
        Some((key, value)) if !key.is_empty() => Ok((key.to_owned(), parse_value(value))),
        _ => Err("Expected KEY=VALUE with a nonempty key."),
    }
}

fn print_payload(args: &[Value], kwargs: &HashMap<String, Value>) -> io::Result<()> {
    #[derive(Serialize)]
    struct Output<'a> {
        args: &'a [Value],
        kwargs: &'a HashMap<String, Value>,
    }

    let json = serde_json::to_string_pretty(&Output { args, kwargs })?;
    writeln!(io::stdout().lock(), "{json}")
}
