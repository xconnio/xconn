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
cargo install --locked --git https://github.com/xconnio/xconn xconn-cli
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

## Next steps

- [Try the examples](rpc.md)
- [Require clients to log in](authentication/README.md)

See the [command-line reference](https://github.com/xconnio/xconn/blob/main/crates/xconn-cli/README.md)
for TLS, other transports, permissions and accounts. You can also embed a router in a
[Rust](https://github.com/xconnio/xconn/tree/main/crates/xconn#router) or
[Go](https://github.com/xconnio/xconn/tree/main/bindings/go#embedded-router) program.
