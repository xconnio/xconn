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
xconn init router
xconn serve
```

`init router` writes `xconn/xconn.yaml`, with keys and a local TLS certificate beside it.
Run `xconn init` to see the other modes.
With the snap, run these commands from a non-hidden directory inside your home directory.

The starter config listens on `ws://localhost:8080` and has one realm, `realm1`. A realm
is a separate namespace: clients only reach others in the same realm. Anyone who can
connect may use `realm1` without logging in, so [set up authentication](authentication/README.md)
before you listen on a public address.

### Initialize a controller and an agent

For a local demo run these commands in one directory. Start the last command
in a second terminal while the controller is running.

```sh
xconn init controller
xconn init agent --from controller
xconn serve -c controller/xconn.yaml
xconn serve -c agent/xconn.yaml
```

`init controller` writes to `controller/`: a TLS identity, a random
`workers.token`, a random `cluster.key` and a versioned `workers.yaml` with
one demo listener and [cluster link](cluster.md) settings. `--listen ADDR`
sets the controller address, `--host NAME` adds a name or IP address to the
certificate for agents on other hosts, and `--cluster NAME` renames `workers`.

`init agent --from controller` writes a bootstrap to `agent/` and copies the
token, the cluster secret and the controller certificate as
`controller-ca.pem` beside it. It takes the URL, realm and cluster name from
the controller configuration; `--url` and `--cluster` override them. Without
`--from`, the bootstrap enrolls in `workers` at `wss://127.0.0.1:8443`, and
you copy those three files yourself. Keep the TLS private key on the controller.
With a loopback URL, the bootstrap gets a free local `cluster_address`; on
other hosts pass `--cluster-address` or set `XCONN_CLUSTER_ADDRESS`. Each
mode takes `-d DIR` and `--force`.

`serve` and `validate` select the mode from the top-level `controller` or
`agent` section, or run a standalone router.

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
listener can continue until they leave or their realm closes. The log
shows each listener a reload starts or stops, including the port chosen
for a `:0` address.

The router validates the configuration and binds new sockets before it
switches realms. Staged listeners wait to admit WAMP sessions. A failed bind
or rejected configuration leaves the previous revision active. Use a new
address when changing a listener that cannot bind alongside the old one.

Restart to change client limits, logging, management, IAM or its realm,
cluster identity, cluster listener, secret or queue limits. Replacing TLS
file contents at an unchanged path also requires a restart.

## Manage configuration over WAMP

Add `runtime_config: true` inside the existing `management` section to
register configuration procedures on `io.xconn.mgmt`. Keep the management
realm private. Anyone authorized to apply settings can create new listeners
and change authentication. An existing prefix permission on `io.xconn.mgmt.`
also covers these procedures. Grant exact procedure URIs to read-only roles.

| Procedure | Arguments | Result |
| --- | --- | --- |
| `io.xconn.mgmt.config.status` | None | Revision, realm names, primary listener URLs and slow consumer count |
| `io.xconn.mgmt.config.diff` | Revision, YAML string | Realm names to install and remove, listener and peer change flags |
| `io.xconn.mgmt.config.apply` | Revision, YAML string | Accepted revision |

Send a complete router document. File startup begins at revision 1. Use a
higher positive integer for each change. Repeating a revision with identical
settings is safe. Stale, conflicting or invalid submissions return
`io.xconn.error.config_rejected` with the reason as its only argument. Diff checks configuration without binding
ports. The same live-update restrictions as SIGHUP apply. A remote apply
does not rewrite local YAML. Use one source of desired state per deployment.

## Outbound router agent

A managed router starts with a separate bootstrap document. Generate its
private key with `xconn keygen -O router.key`. Register the corresponding
public key on the infrastructure router.

```yaml
version: '1'
agent:
  url: wss://control.example.com:8443/ws
  realm: infrastructure
  id: edge1
  key: router.key
  ca_cert: controller-ca.pem
```

Run `xconn validate -c agent.yaml`, then `xconn serve -c agent.yaml`.
The ID defaults to the hexadecimal public key. An explicit ID may contain
up to 64 ASCII letters, digits or underscores. TLS verifies the controller
hostname using system roots and the optional CA file. Cryptosign proves
the router's identity. Paths resolve relative to the bootstrap file.

The agent registers the three configuration procedures under
`io.xconn.router.edge1.config.` on its outbound session. Its infrastructure
role must only register within its own prefix. Enable caller disclosure
and reserve the `xconn.controller` role for trusted provisioning callers.
The agent rejects requests without that disclosed role.

At revision 0 the agent has no application listeners. The first apply starts
the application runtime. Controller disconnects leave that runtime and its
direct cluster links running. The agent reconnects with backoff and registers
again. Process restarts require fresh provisioning. A managed bootstrap
cannot also contain local application settings.

### Run the controller

Run `xconn serve -c controller.yaml` with a TLS certificate valid for
the host in the bootstrap URL. Put the public key corresponding to the
agent's private key in the inventory. Each agent needs a unique key.

```yaml
version: '1'
controller:
  listen: 0.0.0.0:8443
  realm: infrastructure
  tls:
    cert: controller-cert.pem
    key: controller-key.pem
  routers:
    edge1:
      public_key: '<64 hexadecimal digits from router.pub>'
      desired: edge1.yaml
```

The controller hosts an embedded WAMP realm over WSS with MessagePack.
Cryptosign agents can register only their own three procedures. Only the
local controller session can call them. Restart the controller to change
the inventory, TLS files or listener. Paths in this inventory resolve
relative to the controller file.

Provision a router by writing its desired file, even while it is offline.
For example, `edge1.yaml` can contain a loopback listener for testing.

```yaml
revision: 1
config:
  version: '1'
  listen:
    rawsocket: 127.0.0.1:8081
  realms:
    demo:
      anonymous_role: guest
      roles:
        guest:
          - uri: ''
            allow: [call, register]
```

`config` holds a complete standalone router document. Paths inside
it refer to files on the agent host. Install private keys and cluster
secrets there before provisioning. Protect desired files as credentials.
Anyone who can edit them has administrative access to those routers.

Use a single writer and persistent storage. Replace the whole file by
atomic rename and increase the revision on each change, including rollback.
The controller reads each file and checks the agent's revision once per
second after the previous attempt completes. It retries failed applications
and logs state changes. A missing file leaves a running router alone.
A rejected revision leaves the previous runtime active. Correct the file
with a higher revision. After a controller restart the service reads the
same files and resubmits each revision for idempotent verification.

In static mode the files hold all durable state. There is no replicated store
or persistent revision history. Keep backups and avoid reverting the files
when restarting both sides. Application sessions and direct cluster links keep
working while the controller is down. A newly started agent waits for the
controller before opening application listeners.

### Static clusters

A managed cluster shares one versioned desired file across routers. Keep the same
`revision` and `config` format as above. A pinned router selects exactly
one of `desired` or `cluster`. Put these entries under `controller`. Use the same listener ports on separate hosts.

```yaml
clusters:
  workers:
    desired: workers.yaml
routers:
  edge1: {public_key: '<edge1 public key>', cluster: workers}
  edge2: {public_key: '<edge2 public key>', cluster: workers}
```

Cluster names use the same characters and length limits as router IDs.

### Automatic cluster enrollment

Add `enrollment_token_file: workers.token` beside `desired` in the cluster.
The controller can omit `routers` entirely. Generate a different random
token for each cluster (for example, `openssl rand -hex 32`). Mount the token
read-only on the controller and its authorized replicas. Restart both sides
after rotation. Treat all members as trusted with the full cluster document.

Every replica can run `xconn serve -c agent.yaml` with the same bootstrap.

```yaml
version: '1'
agent:
  url: wss://controller:8443
  realm: infrastructure
  cluster: workers
  enrollment_token_file: workers.token
  ca_cert: controller-ca.pem
```

The process generates a fresh Cryptosign key pair and keeps it across
reconnects. The verified WSS connection protects the enrollment token.
The dealer binds the authenticated identity to the cluster and public key.
It may call `io.xconn.controller.cluster.assign` and `io.xconn.controller.cluster.release` for its own identity.
The agent requests its assignment every second, acknowledging the last
successful document by fingerprint. An unchanged response omits the document.
A disconnected agent continues serving its last successful assignment.

### Clustered replicas

For automatically enrolled agents, include this section inside the cluster
record's `config` block. Mount the same random 32-byte cluster secret on each
router in this cluster. Use a different secret for each cluster.

```yaml
cluster:
  secret_file: /run/secrets/cluster.key
```

Set `XCONN_CLUSTER_ADDRESS` to each instance's reachable IP and fixed TCP
port, for example `10.0.0.5:9000`. A bootstrap `agent.cluster_address`
overrides the environment. The same socket address is used to listen
and advertise. The controller supplies the cluster name, node ID and peers.
Each lower-numbered node dials every higher-numbered node. Both directions
use the same cluster link. This full mesh suits small clusters.

Membership changes can advance the runtime revision independently of
the operator's cluster revision. A running agent rejects older cluster documents
and edits to the same cluster revision. Changing cluster identity or enabling
clustering on a running standalone replica requires restarting the replica.

A successful assignment request renews a ten-second membership lease.
Replicas reporting an applied assignment enter peer lists. Expiry removes
a member from discovery. Each agent reports its live outbound cluster links so
a controller restart or delayed heartbeat leaves healthy links intact.

The controller stores node IDs, owner public keys and cluster addresses in
`state_dir` (default `controller-state` beside the controller file). Use one
controller and a persistent writable directory. Keep it across restarts.
Live membership is rebuilt from heartbeats. Restrict cluster network access
to trusted replicas.

After stopping its cluster links a router releases its ID on graceful shutdown.
A crash or shutdown without controller access leaves the ID reserved.
There are 1023 IDs per cluster. To reclaim a stranded ID, first verify the
owning process has stopped permanently. Stop the controller, remove only
the corresponding `<state_dir>/<cluster>/<node>.json` file, then restart it.
Deleting reservations for running processes can cause duplicate IDs.

See the [Kubernetes example](kubernetes/README.md) for a two-replica
deployment and a cross-pod RPC check.

### Database-managed clusters

To manage clusters over WAMP, start `xconn serve -c controller.yaml`
with a database and at least one administrator. Omit static `routers`
and `clusters`. Keep administrator keys separate from router keys.

```yaml
version: '1'
controller:
  listen: 0.0.0.0:8443
  realm: infrastructure
  tls: {cert: tls-cert.pem, key: tls-key.pem}
  database: controller.db
  administrators:
    ops: {public_key: '<64 hexadecimal digits from the administrator public key>'}
```

Keep the node reservations in `state_dir` alongside the database on persistent storage.
Use a single controller and a persistent, private directory. SQLite uses
WAL mode. Back up the database with a SQLite-aware tool. It stores the
enrollment token digest and the full text of each configuration, which may
contain credentials. The administrator inventory remains in the bootstrap.
Restart the controller to change it.

Authenticate as an administrator with Cryptosign over WSS using MessagePack.
The following operations use the prefix `io.xconn.controller.cluster.`.
Cluster agents can call only `assign` and `release`. Administrators have access to all clusters.

| Procedure | Positional arguments | Result |
| --- | --- | --- |
| `list` | None | Cluster names |
| `create` | name, random token, YAML text | Revision 1 |
| `get` | name | Current revision and YAML text |
| `apply` | name, expected revision, YAML text | New revision |
| `status` | name | Desired revision and live members with applied cluster revisions |
| `history` | name | Newest first, with author, Unix timestamp and rollback source |
| `rollback` | name, expected revision, revision to copy | New revision containing the source document |

Supply the inner router YAML document directly, without a revision wrapper.
The controller runs the router configuration checks before committing a
revision, including transport, realm and cluster settings. It does not open
paths from the document. The agent validates local assets and
binds listeners. A successful write confirms durable desired state. Check
`status` separately for convergence. Applied revision zero means that the
member has yet to acknowledge an assignment. Live membership is rebuilt
from heartbeats after a restart.

Use the current revision from `get` as the expected revision. The controller
rejects a stale write with `io.xconn.error.revision_conflict`: read the latest
state before retrying. It rejects duplicate names or tokens, unknown clusters
and malformed requests with `io.xconn.error.cluster_rejected`. Both errors
carry the reason as their only argument.
Rollback appends a revision and preserves all prior entries.

### Manage a cluster from the CLI

Run these commands against a database controller. The connection options
`--url`, `--realm`, `--authid`, `--private-key-file` and `--ca-cert` can
come anywhere after `cluster`, or from the matching `XCONN_CONTROLLER_URL`,
`XCONN_CONTROLLER_REALM`, `XCONN_CONTROLLER_AUTHID`,
`XCONN_CONTROLLER_PRIVATE_KEY_FILE` and `XCONN_CONTROLLER_CA_CERT`
variables. Replace the URL and key paths with your own. The realm defaults
to `infrastructure`.

```bash
export XCONN_CONTROLLER_URL=wss://controller:8443 XCONN_CONTROLLER_AUTHID=ops
export XCONN_CONTROLLER_PRIVATE_KEY_FILE=ops.key XCONN_CONTROLLER_CA_CERT=controller-ca.pem

xconn cluster create workers --token-file workers.token -c app.yaml
xconn cluster list
xconn cluster get workers
xconn cluster status workers
xconn cluster apply workers --expected 1 -c updated.yaml
xconn cluster history workers
xconn cluster rollback workers --expected 2 --from 1
xconn cluster status workers
```

Use a fresh random token file for each cluster. Mount that file on its
replicas. Both YAML files are ordinary application configurations, with
the controller generating topology for clustered deployments. The CLI reads the
token and administrator key from files. Commands return JSON. Protect
`get` output because it includes the full application configuration.

In this example the last status should eventually show desired revision 3
and `applied: 3` for each live member. Compare the member count with the
number of replicas you expect. A missing member may be offline.
