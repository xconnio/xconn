# Database-managed clusters

To manage [clusters](replicas.md) over WAMP, start `xconn serve -c controller.yaml`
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

## Manage a cluster from the CLI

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
