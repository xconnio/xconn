# Cluster links

Routers in a cluster share registrations and subscriptions. Clients can call a
procedure or receive events from another node in the same realm. Clustering
is off by default. Each router still authenticates and authorizes its own
clients. Use consistent realm names and permissions across the cluster.

## Start two routers

Generate a shared secret once and give both routers the same file. The file
contains raw bytes, including any trailing newline. Restrict access to the
router account.

```sh
umask 077
openssl rand -out cluster.key 32
```

Add this top-level section to the first router's YAML file. Paths are
relative to the configuration file. Use private addresses reachable by the
other nodes and a dedicated TCP port for cluster traffic.

```yaml
cluster:
  name: prod
  node: 1
  listen: 10.0.0.1:18090
  secret_file: cluster.key
  peers:
    - node: 2
      address: 10.0.0.2:18090
```

The second router accepts the connection from node 1.

```yaml
cluster:
  name: prod
  node: 2
  listen: 10.0.0.2:18090
  secret_file: cluster.key
```

Keep the existing `listen` and `realms` sections on each router. Run
`xconn validate --config xconn.yaml` to check the settings and read the
secret without opening sockets. Start each router with
`xconn serve --config xconn.yaml`. For larger clusters, list every higher
node ID and its address on each node. A peer's `node` is optional: without it
the node ID is learned from the handshake. The optional `max_frame` and
`max_queued_bytes` settings take byte counts.

A router managed by a controller uses a shorter `cluster` section: set only
`secret_file` and the optional limits. The controller fills in `name`, `node`,
`listen` and `peers`, and refuses a document that sets them. See
[clustered replicas](router.md#clustered-replicas).

## Rust configuration

Enable the `cluster` feature of `xconn` or `xconn-core`. The CLI enables it
automatically.

`ClusterConfig` holds:

- `node`: this router's node ID, from 1 to 1023, unique in the cluster.
- `name`: the cluster name. Nodes only link with nodes of the same name.
- `secret`: at least 32 random bytes, shared by all nodes.
- `listen`: the address for cluster links. It is separate from the client
  listeners.
- `peers`: addresses to dial, each with the node ID expected there when it is
  known.
- `max_frame`, `max_queued_bytes`, `ping_interval`, `dead_after`,
  `reconnect_min` and `reconnect_max`, with the defaults below.

```rust
use xconn::{Router, cluster::{ClusterConfig, ClusterPeer}};

let secret = std::fs::read("cluster.key")?;

let mut config = ClusterConfig::new(1, "prod", secret, "0.0.0.0:18090".parse()?);
config.peers = vec![ClusterPeer::with_node("10.0.0.2:18090", 2)];
let (router, cluster) = Router::clustered(config).await?;
router.add_realm("realm1", Default::default())?;
```

## Links

Each pair of nodes keeps one TCP link with `TCP_NODELAY` set. A node dials every
configured peer, and a node that dials in needs no address, so two nodes link
when at least one of them lists the other. A peer configured without a node ID
is dialed, and its ID is learned from the handshake.

Nodes do not discover each other: a node links only with the peers it lists and
the nodes that list it. For every node to reach every other node, each pair must
be listed on at least one side.

A node waits 1 second before dialing a peer whose node ID is known to be lower,
and does not dial if that peer linked first. When both nodes of a pair dial
anyway, both keep the link dialed by the lower node ID and close the other. A link from a newer incarnation of a node replaces the open
one, because the node restarted, and a link from an older incarnation is
refused. Each node picks its incarnation at start from the clock and random
bits.

## Authentication

Both sides prove that they know the cluster secret with HMAC-SHA256 over both
nonces, the cluster name and each side's node ID, incarnation, features and frame
limit. The secret never goes on the wire. Frames are limited to 512 bytes until
the peer is authenticated, and the handshake must finish within 5 seconds. A
dialer that expects a node ID refuses any other node.

The handshake does not encrypt the link. On networks that are not trusted, run
links inside a private network or a tunnel.

## Liveness

A link that has sent nothing for `ping_interval` (2 seconds) sends a ping, and
the peer answers with a pong. Any received bytes count, so a busy link sends no
pings. A link that has received nothing for `dead_after` (6 seconds) is closed.
A write that cannot finish within `dead_after` also closes the link.

## Writes and memory

Frames sent on a link are queued, and the writer sends everything queued since
its last write with one vectored write. Small frames are copied into one reused
buffer. Payloads of 256 bytes or more are sent from the buffer they arrived in,
without a copy, as long as that buffer is at most four times the payload's size;
smaller payloads are copied, so a queued payload cannot keep a much larger
buffer alive. Queued bytes include those being written. Once they reach
`max_queued_bytes` (16 MiB), new calls and events are refused one by one and
the link stays open, while frames that must arrive, such as replies and state
changes, are still queued. A link whose queue grows past four times the
limit is closed, because the peer has stopped reading. Frames are limited to `max_frame` (16 MiB).

Each link reads into one reused 64 KiB buffer and decodes frames in place. A
received call, result, error or event payload of at least a quarter of that
buffer stays a slice of it all the way to the local session; smaller payloads are
copied, so a slow session cannot keep many read buffers alive. A payload a client
sent is sent on from the buffer it arrived in. Payloads from a peer are not checked again:
the node that took them from a client already checked them.

Calls, replies and events do not wait on the router state lock. Each link keeps
its open calls under its own lock, and the route back for a call this node runs
is found in a sharded map, so calls on different links, and callees replying at
once, rarely wait for each other.

## Reconnecting

When a link to a configured peer closes, or a dial fails, the node dials again
after `reconnect_min` (100 ms). Each failure doubles the delay up to
`reconnect_max` (30 seconds); a link that closes within `dead_after` of opening
counts as a failure. Every delay is shortened by up to half at random so that
nodes do not dial again at the same moment.

## Shutdown

`Cluster::shutdown` sends the frames already queued on each link, then a
`Goodbye`, and closes the links. Links that do not close within 2 seconds are
closed at once. Dropping the `Cluster` closes the links without a goodbye.

## Router state

Use `Router::clustered(config).await?` to create a router and its cluster
handle. Add realms as usual and keep the handle alive. Each link starts with
a snapshot of local sessions, registrations and topic interests. Changes
follow in order. Aliases use the realm's original name. Session IDs must be
unique across the node. A shared registration has one entry per callee and
a topic interest lasts until its last subscriber leaves.

`router.peer_state(node)` copies a peer's state after its snapshot completes.
A disconnect removes the state immediately and reconnecting starts a fresh
snapshot. Only direct peers exchange state. Configure each pair of nodes.
Size the link queue so four times `max_queued_bytes` holds the initial snapshot. Session metadata includes
authentication extras, so use a trusted network or an encrypted tunnel.

## Remote procedures

A clustered router asks the live owner of a realm and procedure for a
registration ID. Each router computes the owner from its connected nodes.
Use a full mesh and the same realm names on all nodes. A claim that loses
its link or waits ten seconds fails with `wamp.error.unavailable`.

The caller's dealer selects a callee from local and remote registrations.
It tracks the call, timeout and cancellation. The callee's router assigns a
local invocation ID and forwards progress, results and errors. Disconnecting
a link fails outstanding calls and interrupts remote work. Calls are never
replayed on reconnect.

Registration changes propagate asynchronously. A caller can see
`wamp.error.no_such_procedure` until its router receives the registration.
Membership is based on live connections and provides no quorum guarantee.
After a partition, the lower registration ID wins conflicting registrations. The
losing registration's callees are removed from it without a notice, so they
do not know they need to register again.

A call that finds the link's queue at `max_queued_bytes` fails at once with
`wamp.error.unavailable`; the link and the calls already under way are not
affected. A reply that cannot be read fails its own call, and the link stays up. A
registration whose `Register` frame is larger than 64 KiB is refused with
`wamp.error.unavailable`, because peers would not accept it.

## Remote events

A publish sends one event to each peer with matching interest in the realm.
Exact, prefix and wildcard subscriptions can all match the same event.
Each receiving broker delivers to its own subscribers without forwarding
the event again. Publisher disclosure follows the originating realm and
the publisher's `disclose_me` option.

Session filters sent to a node keep the IDs of that node's sessions and IDs
no node knows yet, so a session whose join is still on its way is filtered
correctly. The receiving
broker applies those filters and the authid and authrole filters. An empty
eligible list selects nobody. The originating broker handles acknowledgements
and event history. Events published before an interest arrives or during a
disconnect are not replayed. A node does not get an event while its
link queue is at `max_queued_bytes` or when the event is larger than its frame
limit, and an event that cannot be read is dropped. None of these close the
link.

## Measure a cross-node call

From the repository root on Linux with `strace` installed, run

```sh
benchmarks/cluster-rpc.sh 20000
```

The release example runs two routers on one Tokio thread. An in-process
MessagePack caller sends one integer to an echo callee on the other router
over a loopback TCP link. After 100 warm-up calls it times one call at a
time, checks every reply and reports throughput and p50 and p99 round-trip
latency. One call carries two link messages. CPU time per message includes
both clients and routers.

The script estimates resident memory per idle link from the RSS increase
when a router connects to 32 listening peers. This includes both endpoints,
the dialing router and allocator overhead. It measures resident pages,
so reserved buffer capacity can be larger. A separate traced run counts
all process syscalls, subtracting a baseline run with the same warm-up.
Tracing does not affect the latency run.

For timing alone, run
`cargo run --release --locked -p xconn --features cluster --example cluster_rpc -- 20000`.

### Changing dial targets

`Cluster::update_peers` replaces the outbound dial targets while the cluster
listener stays open. The change takes effect asynchronously. Unchanged
dialers retain their links. Removing a target cancels the dialer and closes
any link it owns. The peer can still connect inbound with valid credentials.
