# Cluster replicas

A [controller](controller.md) can give several agents the same configuration.
List each agent by public key for a fixed set of routers, or use an enrollment
token when replicas come and go.

## Static clusters

Use the [controller example](controller.md#run-the-controller) to create a
shared file named `workers.yaml` with `revision` and `config` fields. Each
pinned router must specify either `desired` or `cluster`. Put the following
entries under `controller`. Run the routers on separate hosts so they can
use the same listener ports.

```yaml
clusters:
  workers:
    desired: workers.yaml
routers:
  edge1: {public_key: '<edge1 public key>', cluster: workers}
  edge2: {public_key: '<edge2 public key>', cluster: workers}
```

Cluster names use the same characters and length limits as router IDs.

## Automatic cluster enrollment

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

## Clustered replicas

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
