# XConn command-line tools

Use `xconn` to call or register procedures, publish or subscribe to events,
and run a router with TLS support. The [Rust library](../xconn) also exposes
the listeners and services used by the executable.

## Client commands

[Start a local router](#router-executable). Run each pair in separate terminals.

| Start first | Then run |
| --- | --- |
| `xconn register example.echo` | `xconn call example.echo 42 --kwarg ready=true` |
| `xconn subscribe example.events` | `xconn publish example.events hello` |

The client defaults to `xconn://localhost:8080`, realm `realm1`, and MessagePack.
Change these with `--url`, `--realm`, and `--serializer`. Run a command with
`--help` to see all its options.

For structured arguments, use `--payload` in place of positional arguments
and `--kwarg`.

```sh
xconn call example.echo --payload '{"args":["42"],"kwargs":{"ready":true}}'
```

For throughput tests, use `--quiet` to suppress payload output. Set `--sessions`
to control the number of sessions and `--in-flight` to control concurrent calls
per caller session. The router distributes calls among registered callees in
round-robin order. Set `--max-concurrent-sessions` as well as `--sessions`
to run caller sessions concurrently. Both default to one.

For a single `ws://` caller with `--quiet` and more than one call in flight,
the CLI runs sending and receiving on the same thread to reduce wakeups between
workers. In this case, `TOKIO_WORKER_THREADS` has no effect on the caller.

Use `xconn call --time` to report session and call counts, connect time, call time,
disconnect time, total time and aggregate RPC/s on stderr after a successful run.
RPC/s divides the total calls by the time from the first session starting its
calls to the last session finishing them. Printing results counts toward call time.

Each phase spans its earliest start to its latest finish, including gaps between
batches of sessions. Sessions begin calling as soon as they connect, so phases
can overlap. Total time runs from the first connection attempt through the last
disconnect.

The following commands run 1,600,000 calls with up to
1,024 in flight. Run them in separate terminals.

```sh
xconn register example.echo --sessions 8 --quiet

xconn call example.echo --time --sessions 64 --max-concurrent-sessions 64 --in-flight 16 --repeat 25000 --quiet
```

Use `xconn publish --time` for the same breakdown with publication counts,
publish time and publications per second. By default each session waits for
one broker acknowledgement at a time. Increase `--in-flight` to allow several
outstanding publications per session.

```sh
xconn publish example.events --repeat 100000 --in-flight 32 --time
xconn publish example.events --repeat 100000 --no-ack --time
```

With `--no-ack`, the rate measures submissions without waiting for broker
acknowledgements. This mode cannot be combined with `--in-flight`. Neither
mode measures delivery to subscribers.

`xconn keygen` prints a cryptosign key pair. Use `xconn keygen --output-file my-key`
to create `my-key` and `my-key.pub`. Configure the router with the public key,
then pass `--authid <ID> --private-key-file my-key` to a client command.

An `xconn://` URL tries QUIC first and falls back to Yamux on TCP at the same
address when QUIC hasn't connected within 300 ms. Without a port it uses 443.
TCP uses TLS, but a loopback host such as `localhost` may also use plaintext. A
`--url` without a scheme, such as `localhost:8080`, is an `xconn://` URL.

The client uses system certificate trust with `wss://`, `rss://`,
`yamuxs://`, `quic://`, `xconn://` and WebTransport (`https://`). With `xconn://`,
`quic://`, `https://` and `yamuxs://`, it trusts any certificate from a loopback host
unless you pass `--ca-cert`. Use `--ca-cert <PEM>`
to trust an additional certificate. For WebTransport, you can instead verify a
certificate using its base64-encoded SHA-256 fingerprint with `--cert-hash`.

Add `-v` to a client command to print connection details to stderr: the URL, how
the certificate is trusted, each address tried and why it failed, and the
transport, session ID, authid, authrole and authmethod it joined with. `-vv`
adds debug output from every library, and `-vvv` trace output.

### Scripting

`call`, `register`, and `subscribe` write JSON objects to stdout. Objects may
span multiple lines. Status messages and errors go to stderr.

| Exit code | Meaning |
| --- | --- |
| `0` | Success, help displayed, or a clean Ctrl+C shutdown of a listener |
| `1` | Command failed |
| `2` | Invalid command-line arguments |

`publish` waits for broker acknowledgement by default. With `--no-ack`, success
means the client sent the request. A failure can occur after a request succeeds
or after key files are written.

## Network check

`xconn doctor` asks STUN servers for this host's public address and reports
whether direct UDP connections can work. It uses Google's and Cloudflare's
servers unless given others with `--stun [stun:]<host>[:port]` (port 3478 by default),
once or twice:

```text
$ xconn doctor
STUN server     74.125.250.129:3478
UDP             ok (36 ms)
Local address   192.168.1.10:50000
Public address  198.51.100.7:40001
Second server   162.159.207.0:3478 (saw 198.51.100.7:40001)
NAT             endpoint-independent ("cone": the same public port for every destination)

Direct connections: likely. UDP hole punching should work.
```

The NAT type needs a second answer, from a second server or from the first
server's alternate port, which most public servers don't have. Exits 1 when UDP
is blocked or the NAT is symmetric, and 2 when the check can't run. `--json` for scripts.

## Router executable

From the repository root, run `cargo build --locked -p xconn --features cli` to build
`target/debug/xconn`.
To install the CLI on your PATH:

```sh
cargo install xconn --features cli

xconn init router
xconn validate
xconn serve
```

`xconn init` with no mode lists the modes: `router`, `controller` and
`agent`. `init router` creates `xconn/xconn.yaml`, the hex-encoded cryptosign keys
`router.key` and `router.pub`, and a local TLS certificate and key
(`tls-cert.pem` and `tls-key.pem`). The starter config serves WebSocket,
RawSocket and Yamux on TCP port 8080 in plaintext, and QUIC and WebTransport on
UDP port 8080, so `xconn://localhost:8080` reaches all of them. QUIC uses the
generated certificate. WebTransport makes a short-lived one that browsers
accept, renews it daily, and the WebSocket listener serves its fingerprint at
`/wt-cert-hash`. Uncomment the `tls:` block to serve every
listener over TLS.
The certificate is valid for one year and covers `localhost`, `127.0.0.1`,
`::1` and the `--listen` address. `--listen ADDR` moves the starter listeners, and `--realm NAME` renames `realm1`. `-d DIR`
writes the files to another directory. `init` refuses to overwrite existing
files unless you pass `--force`, and lists the files it created.

The configuration names each transport under `listen:` and each realm under
`realms:`:

```yaml
version: '1'
loglevel: info

tls:                          # optional: the certificate of every TCP and UDP listener
  cert: tls-cert.pem
  key: tls-key.pem

listen:
  websocket: 127.0.0.1:8080   # wss://, as tls: is set
  rawsocket: 127.0.0.1:8080   # rss://, sharing the WebSocket port
  yamux: /run/xconn.sock      # an address with a slash is a Unix socket, never TLS
  quic: 127.0.0.1:8082

realms:
  realm1:
    anonymous_role: guest     # the role of anonymous logins; leave out to refuse them

    roles:
      guest:
        - uri: com.example.public.
          allow: [call, subscribe]

      admin:
        - uri: com.example.
          allow: [call, register, publish, subscribe]

    users:
      - authid: alice
        role: admin
        authorized_keys: [<public key from xconn keygen>]

      - authid: bob
        role: admin
        ticket: replace-with-a-secret
```

- `listen:` takes `websocket`, `rawsocket`, `yamux`, `quic` and `webtransport`.
  A value is an address, a listener with options, or a list of those. WebSocket,
  RawSocket and yamux on the same address share one port, as long as they have
  the same TLS and serializers. QUIC and WebTransport on the same address also
  share one port, and each keeps its own certificate and serializers.
- With a top-level `tls:`, every TCP and UDP listener uses TLS, except a
  WebTransport listener with `cert_hash_address`, which generates its own
  certificate. Unix sockets never use TLS. A listener can have its own
  certificate with `cert` and `key`, both required, and a TCP listener can opt
  out with `tls: false`:

  ```yaml
  listen:
    websocket:
      address: 0.0.0.0:8443
      cert: fullchain.pem
      key: privkey.pem
    rawsocket:
      address: 127.0.0.1:8081
      tls: false
  ```

  Without a certificate, WebSocket, RawSocket and Yamux are plaintext and
  QUIC refuses to start.
- `serializers` defaults to JSON, CBOR and MessagePack; list them to narrow it.
- A permission's `match` is `prefix` by default, or `exact` or `wildcard`.
  With `wildcard`, each empty component matches exactly one nonempty component.
  For example, `com..status` matches `com.device.status`. All other text is literal.
  `allow` lists any of `call`, `register`, `publish`, `subscribe`, `history`,
  `probe` and `guard`. Grant `history` on a topic for `Session::history`. Grant
  `subscribe` separately for live events. Grant `probe` on a URI for
  `Session::probe`. See [probing](../../docs/probe.md).
  Granting `guard` on a topic lets the role decide who may subscribe, and makes
  that approval a requirement for every role in the realm. See
  [subscription guards](../../docs/subscription-guards.md).
- A user logs in with each credential it has: `ticket`, `secret` (WAMP-CRA,
  optionally with `derive_secret`, `salt`, `iterations` and `keylen`) or
  `authorized_keys` (CryptoSign). Every user needs at least one.
  An anonymous session that asks for the auth ID `anonymous`, or for the one
  set with `anonymous_authid`, gets it; any other gets a random auth ID.
- A realm may set `meta_api: true` and `disclose_caller: true`.
- A realm's `event_history.rules` lists topics whose recent events are kept
  for `io.xconn.history` and `wamp.subscription.get_events`. Each rule has `uri`, `match` (`exact` by
  default), `max_samples` kept for each matching topic (1 by default) and an
  optional `max_age_secs`. `event_history.max_bytes` bounds all kept events
  of the realm (16 MiB by default). See [event history](../../docs/event-history.md).

  ```yaml
  event_history:
    max_bytes: 16777216
    rules:
      - uri: device.temperature
      - uri: device.telemetry.
        match: prefix
        max_samples: 100
        max_age_secs: 3600
  ```

`serve` and `validate` look for `xconn/xconn.yaml` and `xconn.yaml` relative
to the current directory, so they also work from inside `xconn/`. If both
files exist, use `--config <path>` to choose one. Relative TLS paths are
resolved from the config file's directory.

`validate` checks the YAML and TLS files without opening listeners. `serve`
runs in the foreground and logs to stderr. At `info` level, the logs show
listener URLs, realms and roles, the config path, and shutdown. `debug`
adds each session that joins or leaves, and each registration and
subscription. `trace` adds output from every library.
Set `loglevel` in the YAML or override it with
`xconn serve --log-level debug`.

Clients that read too slowly, or stop answering pings, are handled as
described in [slow consumers](../../docs/slow-consumers.md), and each one
disconnected is logged. The limits default to:

```yaml
clients:
  max_queued_bytes: 16777216   # 16 MiB per client
  write_deadline_secs: 10
  ping_interval_secs: 30       # 0 turns pings off
  ping_timeout_secs: 10
```

QUIC carries WAMP and RPC streams over UDP. It needs an IP socket address
and a certificate, the top-level `tls:` or its own:

```yaml
listen:
  quic:
    address: 127.0.0.1:8082
    serializers: [cbor, msgpack]
    cert: tls-cert.pem
    key: tls-key.pem
```

For local
development, use the files from `xconn init` and pass
`--ca-cert xconn/tls-cert.pem` to the client. Omitting `serializers` allows JSON,
CBOR, and MessagePack on QUIC, WebTransport, and Yamux.

WebTransport also uses a UDP listener and negotiates a serializer per WAMP
stream. It accepts sessions on any CONNECT path unless `path` limits it to one.

```yaml
listen:
  webtransport:
    address: 127.0.0.1:8084
    serializers: [cbor]
    path: /xconn
    cert_hash_address: 127.0.0.1:8085
```

WebTransport uses the top-level `tls:` or its own `cert` and `key`. Without
either, or with `cert_hash_address`, it uses a short-lived self-signed
certificate generated on startup and renewed daily. A WebSocket listener at the
same address, and the optional `cert_hash_address`, serve `GET /wt-cert-hash`
over HTTP with a base64 SHA-256 fingerprint in the JSON `hash` field. Browser
clients fetch it for a loopback host and use it with `serverCertificateHashes`.
For another host, serve this endpoint through a trusted HTTPS reverse proxy. For a CA-issued
certificate, give it `cert` and `key` as in the QUIC example and omit
`cert_hash_address`.

WebTransport clients built on quic-go's webtransport-go (seen with v0.13)
cannot connect to the router: they require the QUIC RESET_STREAM_AT extension,
which the router's QUIC stack, quinn, does not support yet. Browsers and the
XConn bindings are not affected.

Yamux multiplexes sessions over TCP or a Unix socket: clients connect with
`yamux://`, `yamuxs://` when TLS is on, or `unix+yamux://` for a socket path.

```yaml
listen:
  yamux: [127.0.0.1:8083, /run/xconn.sock]
```

For Bash completion with a Cargo-installed CLI, add
`source <(xconn completions bash)` to your `~/.bashrc`.

### Procedure readiness

When a service may register its procedure after the caller connects, wait for a
callee and then send the call once:

```rust
session.probe(uri).callees().wait(timeout).await?;
let result = session.call(uri).await?;
```

Waiting needs [probe permission](../../docs/probe.md#permissions) on the procedure.
The timeout covers only the wait, not the call. The callee can disconnect before
the call arrives, so still handle errors from the call, including `result.error`.

### Accounts

An optional `iam` section runs the [`xconn-iam`](../xconn-iam) account service
on one realm. People sign up with an email, get codes by email, and sign in
with a password (`wampcra`, the email as auth ID) or a registered key
(`cryptosign`).

The example below uses SQLite. Omit `store` for in-memory accounts, which
are lost when the router stops.

```yaml
iam:
  realm: realm1
  role: user                     # role of every signed-in account
  password_role: password        # optional; password sign-ins only get a key
                                 # with an emailed code (account.login)
  service_role: backend          # optional; may grant keys and look up
                                 # accounts, keys and resources
  key_roles: [share]             # optional; roles backend may grant a key
  prefix: io.xconn.iam           # optional; the default
  store: {sqlite: iam.db}        # memory (default), {sqlite: path}, or
                                 # {postgres: {url: 'postgres://...', schema: iam}}

  sender: {procedure: com.example.email.send}   # or: log
```

The realm needs `disclose_caller: true` and the roles. Give `password_role`
only `io.xconn.iam.account.login` and `io.xconn.iam.account.login.verify`;
resource realms then accept keys only. Give its anonymous
role permission to call the sign-up procedures it should offer, such as
`io.xconn.iam.account.create` and `io.xconn.iam.account.verify`. Users in the
realm's `users:` sign in with their own credentials first.

The sender procedure receives `[to, code, purpose]`, where `purpose` is
`verify`, `login` or `password_reset`; the service that registers it delivers
the code. Resource invites arrive as `[to, null, "invite"]` with keywords
`inviter`, `resource` and `role`. `sender: log` writes codes to the router log instead, for
development.

For App Store review, set both `XCONN_IAM_REVIEW_EMAIL` and
`XCONN_IAM_REVIEW_CODE` (six digits) before starting the router.
Create the account through normal sign-up and give reviewers its email,
password and code. The fixed code replaces email delivery for verification,
login and password reset. Code requests are not limited, but five wrong
codes lock that purpose for up to an hour. Unset both variables
and restart the router to resume normal delivery.

With `resources`, each resource gets its own realm, which opens when the
resource connects with its key and closes `grace` seconds after it leaves.
Accounts with access join it with their role there; while it is closed they
get `io.xconn.error.resource_offline`. A realm with no resource, such as a
deleted one's, gives `io.xconn.error.resource_not_found` before any sign-in
is checked; a failed lookup gives `wamp.error.authentication_failed`.

```yaml
iam:
  resources:
    grace: 30                    # the default
    roles:                       # permissions in every resource's realm
      owner: [{uri: app., allow: [call, subscribe]}]
      admin: [{uri: app., allow: [call, subscribe]}]
      member: [{uri: app., allow: [call]}]
      resource:                  # the resource itself
        - {uri: app., allow: [register, publish]}
        - {uri: io.xconn.iam.resource.access., allow: [call, subscribe]}
      guest: [{uri: app.view, allow: [call]}]   # any other role, for tickets

    ticket: com.example.ticket.check   # optional
    forward: [com.example.share.authorize]   # optional
    meta_api: true               # wamp.session.* events and procedures, as a realm's meta_api
    key_roles: [files]           # optional; key roles let into resources, see below
```

Only keys the IAM service issued sign in with a role of `iam.key_roles` on
the IAM realm: no anonymous login or static user there may have one.

A key with its own role (`iam.key_roles`) isn't let into resource realms,
unless its role is in `resources.key_roles`: then it joins the resources its
account may access with that role rather than the account's, and `roles`
must give the role permissions of its own. A site whose key may only use
part of a resource, such as only its files, gets such a key. It joins with
that role whatever the account's own role there, so keep its permissions
within what `member` may do.

With `ticket`, a client may also join with a ticket. The router calls the
procedure in the IAM realm with `[authid, ticket, realm]`; it returns
`{authid, authrole}` or an error. The role must be one of the extra roles,
not `owner`, `admin`, `member`, `resource` or one of `resources.key_roles`.

Procedures in `forward` can be called in each resource's realm while it is
open; the router calls the same procedure in the IAM realm, where a service
registers it once. The service finds the caller in the invocation's
`forward_for`, `[{session, authid, authrole, realm}]`, which only the router can
set; `authrole` is the caller's role on that realm's resource. Give the realm
roles that may call them `call` permission, and don't let the resource register
the same URIs. A forwarded call fails after 30 seconds.

In its realm, the resource can call `<prefix>.resource.access.keys` for each
account with access, as `{authid, authrole, authorized_keys,
key_expires_at}`. An account with only role keys still gets an entry, with
empty `authorized_keys`. Keys with a role let in (`resources.key_roles`) are
left out by default, since a resource may keep one entry per `authid`. Pass the
keyword `key_roles: true` to get them too, each role in an entry of its own
with that role and the same `authid`. It can also subscribe to `<prefix>.resource.access.on_change`
(`[email, role or null]`) to refetch when an account's access or keys change.
Revoking access or changing a role ends that account's sessions there.

### Router management

The router executable can expose the library's management WAMP procedures.
Add a `management:` section with the roles and users of the `io.xconn.mgmt`
realm:

```yaml
management:
  roles:
    operator:
      - uri: io.xconn.mgmt.realm.list
        match: exact
        allow: [call]
      - uri: io.xconn.mgmt.session.
        allow: [call]

  users:
    - authid: operator
      role: operator
      ticket: replace-with-a-secret
```

Connect a WAMP client to `io.xconn.mgmt` and call the procedures its role
allows.

- `io.xconn.mgmt.realm.list` takes no arguments.
- `io.xconn.mgmt.session.list` takes a realm name and accepts the optional
  keyword arguments `offset` and `limit`.
- `io.xconn.mgmt.session.kill` takes a realm name and session ID and accepts
  the optional keyword argument `reason`.

To let an operator provision realms, grant call permissions for
`io.xconn.mgmt.realm.create` and `io.xconn.mgmt.realm.remove`. An existing
prefix permission for `io.xconn.mgmt.realm.` also covers both procedures.

`io.xconn.mgmt.realm.create` takes the realm name as its first argument and
a configuration dictionary as its second. The dictionary takes the same
`roles`, `users`, `anonymous_role`, `anonymous_authid` and `meta_api` fields as a realm of the router
configuration. To create `example.temporary`, pass this dictionary as the
second argument:

```yaml
roles:
  member:
    - uri: example.echo
      match: exact
      allow: [call]
users:
  - authid: member
    role: member
    ticket: replace-with-a-secret
```

`io.xconn.mgmt.realm.remove` takes the name of a realm created through this
API and disconnects its sessions. The router keeps provisioned realms in
memory until an operator removes them or the process exits.

Management is off unless the `management:` section is present. The management realm requires authenticated
credentials and reserves the `trusted` role for the internal session. The
management realm is reachable through the configured listeners. Keep plaintext
listeners local and use TLS-protected listeners for remote access.

### Snap package

From a Git checkout on a Linux Snapcraft host, run `ci/build-snap.sh` to build
the release binary and pack it into the strictly confined Core 26 snap, or
`ci/build-snap.sh <binary>` to pack one built already; CI packs the binary its
native SDK job builds, and publishes main's snap to the Snap Store's edge and
stable channels. A matching release tag such as `v0.6.6` produces version
`0.6.6`. Other commits append `+<first-six-commit-characters>` to the Cargo
version. Install the file from `target/snap` with
`sudo snap install --dangerous target/snap/xconn_<version>_<arch>.snap`. The snap exposes
the same `xconn` commands and includes Bash completion. Run the router
commands from a non-hidden directory in your home directory so the snap can
read and write the configuration.

## Verification

```sh
cargo test --locked -p xconn --features cli
```

MIT. Copyright XConnIO Ltd.
