# Run a router

Clients connect to a router, which passes calls and events between them. The `xconn`
command-line tool includes one.

## Install

On Linux, install the snap:

```sh
sudo snap install xconn
```

On other systems, build it with [Rust](https://rustup.rs/):

```sh
cargo install xconn --features cli
```

## Start

```sh
xconn init
xconn serve
```

`init` writes `xconn/xconn.yaml`, with keys and a local TLS certificate beside it.
With the snap, run these commands from a non-hidden directory inside your home directory.

The starter config listens on `ws://localhost:8080` and has one realm, `realm1`. A realm
is a separate namespace: clients only reach others in the same realm. Anyone who can
connect may use `realm1` without logging in, so [set up authentication](authentication/README.md)
before you listen on a public address.

## Try it

With the router running, register a procedure that echoes its arguments:

```sh
xconn register com.example.echo
```

Call it from another terminal:

```sh
xconn call com.example.echo hello
```

## Connection bursts

Each TCP listener requests a backlog of 4,096 connections. The operating system
may enforce a lower limit. By default, each listener pauses accepting connections
when 1,024 handshakes are in progress. New arrivals wait in the operating
system's queue. Once that queue fills, clients may time out or need to retry.

Set a positive `clients.max_pending_handshakes` in the router configuration
to change the limit for each TCP and Unix listener. Protocols sharing one
listener share its slots. For example, to restore the previous limit, use

```yaml
clients:
  max_pending_handshakes: 256
```

In Rust, use `Router::new().with_max_pending_handshakes(256)?` for TCP
listeners. A higher limit can help during connection bursts when handshakes
take longer. It also lets stalled clients hold more memory and file descriptors.

For RawSocket and WebSocket, a slot covers transport setup through WAMP
authentication and realm resolution. For Yamux it covers connection setup,
including TLS when enabled. Individual Yamux streams use their own handshake
path. The CLI applies the same handshake limit to Unix sockets.

Established connections do not consume handshake slots. The CLI imposes
no fixed limit on live connections, so size the process file descriptor limit
and available memory for the expected number of clients.

To measure a burst against the core RawSocket listener on Linux, allow enough
file descriptors for both ends of 2,000 connections and run:

```sh
ulimit -n 16384
cargo test --release --locked -p xconn-core --all-features --test runtime connection_storm -- --ignored --nocapture
```

After a warmup burst, the test times 2,000 concurrent JSON clients from startup
through receipt of WELCOME. Five local runs on Linux with four Tokio workers
and an Intel Core i9-14900K yielded median rates of 44,798 anonymous sessions/s
and 40,467 ticket sessions/s. All connections succeeded. These loopback rates
include client work and exclude TLS, network latency and external credential lookups.

## Next steps

To route calls and events across routers, configure [cluster links](cluster.md).

- [Try the examples](rpc.md)
- [Require clients to log in](authentication/README.md)

See the [command-line reference](https://github.com/xconnio/xconn/blob/main/crates/xconn/CLI.md)
for TLS, other transports, permissions and accounts. You can also embed a router in a
[Rust](https://github.com/xconnio/xconn/tree/main/crates/xconn#router) or
[Go](https://github.com/xconnio/xconn/tree/main/bindings/go#embedded-router) program.

## Runtime ownership

The CLI reads YAML, resolves file paths and builds native realm and listener
settings. Its runtime owns the router, cluster, local management and IAM
sessions, and bound listeners. A shared port has one listener even when
it serves multiple transports. Startup failures close resources already
started by this runtime.

Embedded applications can use `Router::configure_realms` to validate a
batch before changing the realm table. Add and remove the same name to
replace its configuration, including roles and authentication. Replacement
disconnects existing sessions in that realm. Other realms keep their sessions.
Use the existing role, session and authentication methods for individual
operations. Aliases and management-provisioned realms have their own lifecycle
and cannot be replaced through the batch API.

## Reload a running router

On Unix, edit the configuration file passed to `xconn serve` and send the
process `SIGHUP`. The router starts at revision 1. Each accepted reload
advances its in-memory revision. Restore an earlier configuration and send
the signal again to roll back the settings at a new revision.

A reload can add and remove listeners, change cluster dial targets, and add,
replace or remove standalone realms. A changed realm disconnects its clients
so they authenticate against the new rules. Unchanged realms keep their
sessions. Removing a TCP listener stops accepts. Existing sessions on that
listener can continue until they leave or their realm closes.

The router validates the configuration and binds new sockets before it
switches realms. Staged listeners wait to admit WAMP sessions. A failed bind
or rejected configuration leaves the previous revision active. Use a new
address when changing a listener that cannot bind alongside the old one.

Restart to change client limits, logging, management, IAM or its realm,
cluster identity, cluster listener, secret or queue limits. Replacing TLS
file contents at an unchanged path also requires a restart.
