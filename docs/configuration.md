# Configure a router

Start with the [local router](router.md). Edit `xconn/xconn.yaml` from the
directory where you initialized it. See the [configuration reference](router-settings.md)
for supported fields, defaults and which changes require a restart.

## Listeners and realms

The `listen` section determines how clients connect. The starter configuration
shares TCP port 8080 between WebSocket and RawSocket. See the
[default ports](transports/README.md#router-ports) for all listeners.

The `realms` section determines which clients can communicate and what each
role can do. The following complete local configuration allows clients to
register and call procedures under `com.example.` in `realm1`.

```yaml title="local.yaml"
version: '1'
listen:
  websocket: 127.0.0.1:8080
realms:
  realm1:
    anonymous_role: guest
    roles:
      guest:
        - uri: com.example.
          allow: [call, register]
```

Save the file as `local.yaml`. Stop any router already using port 8080,
then validate and start the new one.

```sh
xconn validate -c local.yaml
xconn serve -c local.yaml
```

Repeat the [echo test](router.md#try-it). To restrict access to named users,
[choose an authentication method](authentication/README.md) and
[assign permissions](permissions.md). For changes to
a running router, see [Reload and remote management](management.md).

## Connection bursts

Each TCP listener requests a backlog of 4,096 connections. The operating system
may enforce a lower limit. By default, each listener pauses accepting connections
when 1,024 handshakes are in progress. New arrivals wait in the operating
system's queue. Once that queue fills, clients may time out or need to retry.

Set a positive `clients.max_pending_handshakes` in the router configuration
to change the limit for each TCP and Unix listener. Protocols sharing one
listener share its slots. For example, to limit each listener to 256 pending handshakes, use

```yaml
clients:
  max_pending_handshakes: 256
```

In Rust, use `Router::new().with_max_pending_handshakes(256)?` for TCP
listeners. A higher limit can help during connection bursts when handshakes
take longer. It also lets stalled clients hold more memory and file descriptors.
To limit how often one IP address can connect, set a
[connection rate](router-settings.md#connection-rate).

For RawSocket and WebSocket, a slot covers transport setup through WAMP
authentication and realm resolution. For Yamux it covers connection setup,
including TLS when enabled. Individual Yamux streams use their own handshake
path. The CLI applies the same handshake limit to Unix sockets.

Established connections do not consume handshake slots. To limit them as well,
set [`max_connections` or `max_connections_per_ip`](router-settings.md#open-connections).
Both are unlimited by default, so size the process file descriptor limit
and available memory for the expected number of clients.

For established clients, see [queue limits and timeouts](slow-consumers.md).
To see how many bytes each user and realm moves, [measure traffic](traffic.md).

## Embed a router

You can embed a router in a
[Rust](https://github.com/xconnio/xconn/tree/main/crates/xconn#router),
[Go](https://github.com/xconnio/xconn/tree/main/bindings/go#embedded-router),
[Python](https://github.com/xconnio/xconn/tree/main/bindings/python#embedded-router) or
[Dart](https://github.com/xconnio/xconn/tree/main/bindings/dart#embedded-router) program.

Embedded applications can use `Router::configure_realms` to validate a
batch before changing the realm table. Add and remove the same name to
replace its configuration, including roles and authentication. Replacement
disconnects existing sessions in that realm. Other realms keep their sessions.
Use the existing role, session and authentication methods for individual
operations. Aliases and management-provisioned realms have their own lifecycle
and cannot be replaced through the batch API.

See the [CLI reference](https://github.com/xconnio/xconn/blob/main/crates/xconn/CLI.md)
for command options and configuration examples.
