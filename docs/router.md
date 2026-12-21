# Run a router and make your first call

Use three terminals on the same computer. The first runs the router, the second
offers an echo procedure and the third calls it. You only need the XConn CLI.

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

In **terminal 1**, choose an empty directory. With the snap, use a non-hidden
directory inside your home directory.

```sh
xconn init router
xconn validate
xconn serve
```

The first command creates `xconn/xconn.yaml` and local keys and certificates.
Validation should print `Configuration valid`. Leave the router running.
The startup log lists every transport on port 8080 and the realm `realm1`.
Clients reach all of them at `xconn://localhost:8080`, which the CLI uses by default.

The starter configuration allows anonymous access on loopback. Before exposing
the router to other machines, [configure TLS](transports/websocket.md#use-tls)
and [require authentication](authentication/README.md).

## Try it

In **terminal 2**, register a procedure that returns whatever you send it.

```sh
xconn register com.example.echo
```

Wait for `Registered procedure 'com.example.echo'` and leave the command running.

In **terminal 3**, call the procedure.

```sh
xconn call com.example.echo hello
```

You should see your argument in the reply.

```json
{
  "args": [
    "hello"
  ],
  "kwargs": {}
}
```

If the connection fails, check that the router started in terminal 1.
If you see `wamp.error.no_such_procedure`, check the spelling and make sure
the registration in terminal 2 is still running. For other errors,
see [Troubleshoot a router](troubleshooting.md).

## Next steps

Press Ctrl+C in terminal 2 to stop the echo service. Keep the router running
while you [set up a project](README.md#set-up-a-project) and [write your own
service](rpc.md). Press Ctrl+C in terminal 1 when you finish.

To change the listeners or permissions, see [Configure a router](configuration.md).
