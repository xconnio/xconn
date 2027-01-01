# Troubleshoot a router

Start with the first step that fails. A client must reach a listener, join a
realm and have permission to perform the requested operation.

## Router fails to start

Run validation against the same file you pass to the server.

```sh
xconn validate -c xconn/xconn.yaml
```

- **No configuration found.** Check the working directory and the path after
  `-c`. For a new setup, [initialize the router](router.md#start).
- **Unknown field or invalid value.** Check the [configuration reference](router-settings.md).
  YAML indentation determines whether a setting applies to the router,
  a listener or a realm.
- **Certificate or key file missing.** Resolve relative paths from the
  directory containing the YAML file.
- **Address already in use.** Validation doesn't open sockets. Check for a
  running router before starting another one. If you change the listener
  port, update the client URL too.

For more detail, start the router in the foreground with debug logging.
Stop the existing instance first if it owns the same port.

```sh
xconn serve -c xconn/xconn.yaml --log-level debug
```

## Connection refused or timed out

Compare the client URL with the listener in the startup log. The CLI
defaults to `xconn://localhost:8080` and `realm1`. To check a local starter
router, repeat the [echo test](router.md#try-it) from the router host.

If that works locally but a remote client fails, check the bind address.
The starter router listens on loopback. A device or container connecting to
`localhost` reaches itself. Before exposing a listener, configure
[TLS](transports/websocket.md#use-tls) and [authentication](authentication/README.md).
Check that the network permits the [transport and port](transports/README.md#router-ports)
you chose. For timeouts during a surge, check [pending handshakes](configuration.md#connection-bursts).

An `xconn://` URL needs UDP for QUIC or WebTransport, and TCP for the fallback, at the same
address. When both fail, the error names each one. If only TCP connects, the client still
works, but UDP is blocked somewhere between the client and the router.

To see each step of the connection, add `-v` to the client command. It prints the URL,
how the certificate is trusted, each address tried and why it failed, and the transport and
session the client joined with. Add `-vv` for debug output from every library.

```sh
xconn call com.example.echo hello -v
```

## Certificate verification failed

Use `wss://` for WebSocket over TLS. Check that the hostname in the URL
appears in the certificate and that the certificate is still valid.
For a private certificate authority, pass its PEM file with `--ca-cert`
to the CLI client. After replacing a certificate at the same path, restart
the router so it reads the new file.

## Login or permission denied

| Error | What to check |
| --- | --- |
| `wamp.error.authentication_failed` | Check the realm, `authid`, authentication method and credential. For ticket login, compare the client's ticket with the configured user's ticket. |
| `wamp.error.not_authorized` | Check the user's role in that realm. Verify the operation and the URI match rule. Permission to subscribe does not grant permission to publish. |

Use the [permissions example](permissions.md) to reproduce an allowed operation
and a denied one. If only a subscription fails, also check whether a
[subscription guard](subscription-guards.md) must approve it.

## Procedure call fails

- **`wamp.error.no_such_procedure`** — Start the service and wait for
  registration to finish. Compare the procedure name and realm on both sides.
  A registration ends when its session disconnects.
- **`wamp.error.unavailable`** — Check whether every eligible service has a
  [full queue](slow-consumers.md#what-happens-when-the-queue-is-full).
- **`wamp.error.timeout`** — The call took longer than the timeout the caller
  set. The timeout is in milliseconds. To give the quickstart echo service
  five seconds to reply, run the following command with the service registered.

```sh
xconn call --option timeout=5000 com.example.echo hello
```

A [probe](probe.md) can help check registration, but a service can leave
between a successful probe and the next call.

**A call waits for a service that has stopped.** When a service on QUIC or WebTransport stops
without leaving, for example because it crashed or was killed, nothing tells the router. Its
registrations stay until the connection times out, after about 30 seconds. Over TCP, the
router notices at once. A service that leaves its session, as the CLI does on Ctrl+C, is gone
at once on any transport.

## Subscriber receives nothing

Wait for the subscription to succeed, then publish a fresh event. Check the
topic spelling and realm on both sides. Try separate sessions for the
publisher and subscriber, as in the [Pub/Sub example](pubsub.md).
A live subscription does not replay earlier events. To retrieve retained
readings, configure [event history](event-history.md) and grant `history`.

## Client disconnects unexpectedly

Check the router log for the session ID and disconnect reason.
If the router reports `xconn.close.slow_consumer`, check how quickly the
subscriber processes events. If it reports that a client exceeded the message
rate limit, the client sent messages faster than its
[message rate](router-settings.md#message-rate) allows. A blocked write or
missed keepalive reply can also close a connection. Compare the [client limits](router-settings.md#client-limits)
with the [router's behavior](slow-consumers.md) before raising a limit.

If new connections are refused while others keep working, look for a warning
that an address exceeded the [connection rate](router-settings.md#connection-rate),
or that it or the router has too many [open connections](router-settings.md#open-connections).
Clients behind one NAT or proxy share an allowance.

If joining fails with `io.xconn.error.realm_session_limit_exceeded`, the realm
has reached its [session limit](router-settings.md#sessions-per-realm).

If joining fails with `io.xconn.error.authentication_rate_limit_exceeded`, the
credentials were not checked. The address made too many attempts to join, so
wait or raise the [authentication rate](router-settings.md#authentication-rate).

If calls fail with `io.xconn.error.quota_exceeded`, the user or realm has used
up its [transfer quota](router-settings.md#transfer-quotas). The error says which
one, and when it starts over.

If they fail with `io.xconn.error.quota_unavailable`, the router cannot save the
[usage of its quotas](router-settings.md#keep-usage-across-restarts). Its log
says why. For a file, check the free disk space and its permissions. For
PostgreSQL, check that the database is reachable and that no other router uses
the schema.

If many clients disconnected together, check for a [reload](management.md).
Replacing a realm disconnects its sessions even if the listener stayed open.
