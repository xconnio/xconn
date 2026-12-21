# Reload and remote management

For a standalone router, reload a local file on Unix or submit a complete
configuration over WAMP. To manage routers that connect out to a controller,
see [Controllers and agents](controller.md).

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
