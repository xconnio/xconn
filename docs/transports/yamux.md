# Yamux

Yamux carries several streams over one TCP connection or Unix socket. Use it when you need byte
streams but can't use UDP, such as between services on one machine. It works in Rust, Go,
Python and Dart. The JavaScript package doesn't include it.

An [`xconn://` URL](README.md) falls back to Yamux when QUIC can't connect.

Before you start, [run a router and set up a project](../README.md), then start the
[RPC service](../rpc.md#register-a-procedure) in any language.

## Connect

The config from `xconn init router` listens for Yamux on TCP port 8080, next to WebSocket and
RawSocket. This prints `Hello, Yamux!`:

=== "Rust"

    ```rust title="src/bin/yamux.rs"
    use xconn::Payload;
    use xconn::client::connect_anonymous;

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("yamux://localhost:8080", "realm1").await?;

        let result = session.call("com.example.greet").arg("Yamux").await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await
    }
    ```

    Run it with `cargo run --bin yamux`.

=== "Go"

    ```go title="yamux/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "yamux://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("Yamux").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./yamux`.

=== "Python"

    ```python title="yamux.py"
    from xconn import Client

    with Client().connect("yamux://localhost:8080", "realm1") as session:
        result = session.call("com.example.greet").arg("Yamux").send()
        print(result.arg_str(0))
    ```

    Run it with `uv run yamux.py`.

=== "Dart"

    ```dart title="bin/yamux.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("yamux://localhost:8080", "realm1");

      try {
        final result = await session.call("com.example.greet").arg("Yamux");
        print(result.argString(0));
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/yamux.dart`.

## Addresses

| URI | Carrier | Protection |
| --- | --- | --- |
| `unix+yamux:///path/app.sock` | Unix-domain socket | Local socket permissions |
| `yamux://localhost:8080` | TCP | Plaintext; use on trusted connections |
| `yamuxs://example.org:8443` | TCP with TLS | Server certificate and hostname validation |

The URI and listener explicitly select yamux. Existing RawSocket and WebSocket
connections do not change, and TLS connections never fall back to plaintext.
WAMP authentication and realm permissions apply as usual.

## Listen in Go

Configure a router and its authentication policy, then create a listener:

```go
server := xconn.NewServer(router, authenticator, nil)
listener, err := server.ListenAndServeYamux(xconn.NetworkUnix, "/path/app.sock")
session, err := client.Connect(ctx, "unix+yamux:///path/app.sock", "example")
```

For TCP, use `ListenAndServeYamux(xconn.NetworkTCP, "127.0.0.1:8080")`.
For TLS:

```go
certificate, err := tls.LoadX509KeyPair("cert.pem", "key.pem")
listener, err := server.ListenAndServeYamuxTLS(":8443", certificate)
session, err := client.Connect(ctx, "yamuxs://example.org:8443", "example")
```

Handle errors and close sessions/listeners as with the other transports. Clients
use native system trust roots; private CA deployments must configure host trust.
Clients do not need their own TLS certificate. WAMP supplies client authentication.

## Listen in Rust

The async `Client::connect` accepts all three URI schemes. Listeners use
`Server::yamux`, `Server::yamux_tls`, or Unix-only `UnixServer::yamux`.

`yamux::connect` and `serve` also accept a Tokio `BoxStream`, so callers
can supply an already-configured TLS or other ordered byte connection.

## Lifecycle and limits

Closing a client session closes its yamux connection. Closing a listener cancels
its accepted connections and their tasks. The connection driver polls independently
of logical stream I/O. Yamux supplies flow control, half-close and stream resets;
the configuration allows 64 logical streams and a maximum aggregate receive window
of 16 MiB per connection.

Enable `rpc-streams` as well to attach application byte streams to WAMP calls
and results; see [byte streams](../byte-streams.md). Bridge forwarding is separate.
