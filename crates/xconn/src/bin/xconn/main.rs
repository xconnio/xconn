mod client;
mod cluster;
mod doctor;
mod keygen;
mod router;

use clap::{Arg, CommandFactory, FromArgMatches, Parser, Subcommand, error::ErrorKind, value_parser};
use clap_complete::{Shell, generate};
use client::{Arguments, Connection, Operation, Sessions};
use std::io::{self, Write};

// Freeing messages on a different thread from the allocating thread is slow with glibc.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const HELP: &str = "{about}

{usage-heading} {usage}

Client:
  call       Call a procedure
  register   Register an echo procedure
  publish    Publish an event
  subscribe  Subscribe to a topic

Router:
  init       Create a starter configuration
  validate   Validate a configuration
  serve      Run a router, controller or agent
  cluster    Manage router clusters on a controller

Utilities:
  keygen     Generate a cryptosign key pair
  doctor     Check direct UDP connectivity
  help       Print help for a command

Options:
{options}";

#[derive(Parser)]
#[command(name = "xconn", version, about = "XConn command-line tools", help_template = HELP)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Manage database-backed clusters over authenticated WAMP.
    Cluster(cluster::Options),
    /// Call a procedure and print the result as JSON.
    Call {
        #[command(flatten)]
        connection: Connection,
        #[command(flatten)]
        sessions: Sessions,
        /// Procedure URI.
        procedure: String,
        #[command(flatten)]
        args: Arguments,
        /// Number of calls per session.
        #[arg(long, default_value_t = 1, value_parser = value_parser!(u32).range(1..))]
        repeat: u32,
        /// Calls each session keeps in progress. Results may then print out of order.
        #[arg(long, default_value_t = 1, value_parser = value_parser!(u32).range(1..))]
        in_flight: u32,
        /// Don't print results.
        #[arg(short, long)]
        quiet: bool,
        /// Report connection, call, disconnection and total times plus RPC/s on stderr.
        #[arg(long)]
        time: bool,
    },
    /// Register an echo procedure that returns the arguments it receives.
    ///
    /// Print invocation arguments as JSON and run until interrupted or disconnected.
    Register {
        #[command(flatten)]
        connection: Connection,
        /// Number of sessions to register from. Calls go to each registered session in turn,
        /// including those of other `register` commands.
        #[arg(long, alias = "parallel", default_value_t = 1, value_parser = value_parser!(u32).range(1..))]
        sessions: u32,
        /// Procedure URI.
        procedure: String,
        /// Don't print invocation arguments.
        #[arg(short, long)]
        quiet: bool,
    },
    /// Publish an event to a topic.
    ///
    /// Wait for the broker to acknowledge the publication unless --no-ack is set.
    Publish {
        #[command(flatten)]
        connection: Connection,
        #[command(flatten)]
        sessions: Sessions,
        /// Topic URI.
        topic: String,
        #[command(flatten)]
        args: Arguments,
        /// Number of publications per session.
        #[arg(long, default_value_t = 1, value_parser = value_parser!(u32).range(1..))]
        repeat: u32,
        /// Maximum number of publications awaiting acknowledgement per session.
        #[arg(long, default_value_t = 1, conflicts_with = "no_ack", value_parser = value_parser!(u32).range(1..))]
        in_flight: u32,
        /// Report phase times and publications per second on stderr.
        #[arg(long)]
        time: bool,
        /// Send the publication without waiting for the broker to acknowledge it.
        #[arg(long)]
        no_ack: bool,
    },
    /// Subscribe to a topic and print event arguments as JSON.
    ///
    /// A subscription occupies a session slot until it ends. Set --max-concurrent-sessions
    /// to the number of simultaneous subscriptions you want to run.
    Subscribe {
        #[command(flatten)]
        connection: Connection,
        #[command(flatten)]
        sessions: Sessions,
        /// Topic URI.
        topic: String,
        /// Don't print event arguments.
        #[arg(short, long)]
        quiet: bool,
    },
    /// Check whether this network allows direct UDP connections.
    ///
    /// Ask two STUN servers for this host's public address and NAT type.
    /// Exit with 1 when UDP is blocked or the NAT is symmetric, and 2 when the check can't run.
    Doctor {
        /// STUN server, given once or twice
        ///
        /// A host, host:port, IP address or stun: URL; the port defaults to 3478.
        /// The NAT type needs two servers unless the first has an alternate port.
        #[arg(long = "stun", value_name = "HOST", default_values = doctor::DEFAULT_SERVERS)]
        stun: Vec<String>,
        /// Print the result as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Generate an Ed25519 key pair for cryptosign authentication.
    ///
    /// Print both keys by default. Use --output-file to write the keys to separate files.
    Keygen {
        /// Write the keys to NAME and NAME.pub
        ///
        /// NAME gets the private key and NAME.pub the public key. Omit NAME to use "key".
        #[arg(short = 'O', long, value_name = "NAME", num_args = 0..=1, default_missing_value = "key")]
        output_file: Option<String>,
    },
    #[command(flatten)]
    Router(router::Command),
}

fn main() {
    // Clap's Bash generator includes hidden subcommands. Add this helper only to the parser.
    let matches = Args::command()
        .subcommand(
            clap::Command::new("completions")
                .about("Generate a shell completion script on standard output.")
                .hide(true)
                .arg(Arg::new("shell").required(true).value_parser(value_parser!(Shell))),
        )
        .get_matches();
    if let Some(completions) = matches.subcommand_matches("completions") {
        let shell = *completions.get_one::<Shell>("shell").expect("shell is required");
        generate(shell, &mut Args::command(), "xconn", &mut std::io::stdout());
        return;
    }

    let args = Args::from_arg_matches(&matches).unwrap_or_else(|error| error.exit());
    let result = match args.command {
        Command::Cluster(options) => cluster::run(options).map_err(|err| err as Box<dyn std::error::Error>),
        Command::Call {
            connection,
            sessions,
            procedure,
            args,
            repeat,
            in_flight,
            quiet,
            time,
        } => client::run(
            connection,
            Operation::Call {
                procedure,
                args,
                repeat,
                in_flight,
                quiet,
                time,
            },
            Some(sessions),
        ),
        Command::Register {
            connection,
            sessions,
            procedure,
            quiet,
        } => client::run(
            connection,
            Operation::Register(procedure, quiet),
            Some(Sessions::all_at_once(sessions)),
        ),
        Command::Publish {
            connection,
            sessions,
            topic,
            args,
            repeat,
            in_flight,
            time,
            no_ack,
        } => {
            if args.has_option("acknowledge") {
                Args::command()
                    .error(
                        ErrorKind::ValueValidation,
                        "Use --no-ack to skip broker acknowledgement. The acknowledge option is reserved.",
                    )
                    .exit();
            }
            client::run(
                connection,
                Operation::Publish {
                    topic,
                    args,
                    repeat,
                    in_flight,
                    time,
                    no_ack,
                },
                Some(sessions),
            )
        }
        Command::Subscribe {
            connection,
            sessions,
            topic,
            quiet,
        } => client::run(connection, Operation::Subscribe(topic, quiet), Some(sessions)),
        Command::Doctor { stun, json } => {
            match doctor::run(&stun, json) {
                Ok(true) => {}
                Ok(false) => std::process::exit(1),
                Err(error) => {
                    let _ = writeln!(io::stderr().lock(), "xconn doctor: {error}");
                    std::process::exit(2);
                }
            }
            return;
        }
        Command::Keygen { output_file } => keygen::run(output_file),
        Command::Router(command) => {
            if let Err(error) = router::run(command) {
                eprintln!("xconn {}: {error}", matches.subcommand_name().unwrap());
                std::process::exit(1);
            }
            return;
        }
    };
    if let Err(error) = result {
        let _ = writeln!(io::stderr().lock(), "xconn: {error}");
        std::process::exit(1);
    }
}

#[test]
fn grouped_help_lists_all_visible_commands() {
    let mut command = Args::command();
    let help = command.render_help().to_string();
    for subcommand in command.get_subcommands().filter(|cmd| !cmd.is_hide_set()) {
        let name = subcommand.get_name();
        assert!(
            help.lines().any(|line| line.split_whitespace().next() == Some(name)),
            "missing {name} in grouped help"
        );
    }
}
