# Controllers and agents

A controller supplies configuration to routers running as agents. Each agent
connects to the controller and starts its own listeners. To route calls and
events between agents, also configure [cluster links](cluster.md).

```mermaid
flowchart TD
    C[Controller] -->|Configuration| A[Router A]
    C -->|Configuration| B[Router B]
    A <-->|Calls and events| B
```

## Try it locally

Use an empty directory and make sure ports 8080 and 8443 are free.
In **terminal 1**, create both directories and start the controller.

```sh
xconn init controller
xconn init agent --from controller
xconn validate -c controller/xconn.yaml
xconn validate -c agent/xconn.yaml
xconn serve -c controller/xconn.yaml
```

In **terminal 2**, start the agent from the same working directory.

```sh
xconn serve -c agent/xconn.yaml
```

The controller creates a TLS identity, `workers.yaml`, `workers.token`
and `cluster.key`. The agent copies the token, cluster key and controller
certificate into `agent/`. With a loopback controller URL, it picks a free
local port for cluster links.

Keep the TLS private key on the controller. Once the agent listens on
port 8080, [register and call the echo procedure](router.md#try-it) in
two more terminals. The demo uses [automatic enrollment](replicas.md#automatic-cluster-enrollment).

## Run agents on other hosts

- When initializing the controller, use `--listen` to bind a reachable address,
  `--host` to add a hostname or IP address to the certificate and `--cluster`
  to choose a cluster name.
- With `--from`, the agent reads the controller URL, realm and cluster name
  from the controller directory. Override the URL or cluster with `--url`
  or `--cluster`. Without `--from`, the defaults are `wss://127.0.0.1:8443`
  and `workers`. Copy the token, cluster key and certificate yourself,
  naming the certificate `controller-ca.pem`.
- Set a reachable address for each agent with `--cluster-address` or
  `XCONN_CLUSTER_ADDRESS`. See [clustered replicas](replicas.md#clustered-replicas).

Each initialization mode accepts `-d DIR` for the output directory and
`--force` to overwrite existing files.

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

The agent registers the [three configuration procedures](management.md#manage-configuration-over-wamp) under
`io.xconn.router.edge1.config.` on its outbound session. Its infrastructure
role must only register within its own prefix. Enable caller disclosure
and reserve the `xconn.controller` role for trusted provisioning callers.
The agent rejects requests without that disclosed role.

At revision 0 the agent has no application listeners. The first apply starts
the application runtime. Controller disconnects leave that runtime and its
direct cluster links running. The agent reconnects with backoff and registers
again. Process restarts require fresh provisioning. A managed bootstrap
cannot also contain local application settings.

## Run the controller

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

To share a configuration across routers, see [Cluster replicas](replicas.md).
To manage revisions from the CLI, see [Database-managed clusters](cluster-management.md).
