# QUIC

QUIC runs over UDP and is always encrypted. One connection can carry several sessions and byte
streams, and a lost packet only delays the stream it belongs to. Browsers can't use QUIC
directly, so they use [WebTransport](webtransport.md).

An [`xconn://` URL](README.md) uses QUIC and falls back to Yamux on TCP when UDP is blocked.
Use `quic://` when you want QUIC only.

Before you start, [run a router and set up a project](../README.md), then start the
[RPC service](../rpc.md#register-a-procedure) in any language.

## Connect

This prints `Hello, QUIC!`:

=== "Rust"

    ```rust title="src/bin/quic.rs"
    use xconn::Payload;
    use xconn::client::connect_anonymous;

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("quic://localhost:8080", "realm1").await?;

        let result = session.call("com.example.greet").arg("QUIC").await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await
    }
    ```

    Run it with `cargo run --bin quic`.

=== "Go"

    ```go title="quic/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "quic://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("QUIC").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./quic`.

=== "Python"

    ```python title="quic.py"
    from xconn import Client

    with Client().connect("quic://localhost:8080", "realm1") as session:
        result = session.call("com.example.greet").arg("QUIC").send()
        print(result.arg_str(0))
    ```

    Run it with `uv run quic.py`.

=== "Dart"

    ```dart title="bin/quic.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("quic://localhost:8080", "realm1");

      try {
        final result = await session.call("com.example.greet").arg("QUIC");
        print(result.argString(0));
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/quic.dart`.

The router uses a self-signed certificate that `xconn init router` made. A client trusts any
certificate from a loopback host such as `localhost`, so this works without setup. For another
host, the client checks the certificate against your system's certificate authorities.

## Open several sessions on one connection

A QUIC connection can carry sessions for different realms or users. Open the connection first,
then a session on it:

=== "Go"

    ```go title="quic-connection/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectQUIC(context.Background(), "localhost:8080", "realm1", nil)
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Connection().Close()
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("QUIC").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem go run ./quic-connection`.

=== "Python"

    ```python title="quic_connection.py"
    from xconn.quic import QUICConnection

    with QUICConnection.connect("localhost:8080", server_name="localhost") as connection:
        with connection.open_session("realm1") as session:
            result = session.call("com.example.greet").arg("QUIC").send()
            print(result.arg_str(0))
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem uv run quic_connection.py`.

=== "Dart"

    ```dart title="bin/quic_connection.dart"
    import "package:xconn/quic.dart";

    Future<void> main() async {
      final connection = await QUICConnection.connect("localhost:8080", serverName: "localhost");

      try {
        final session = await connection.openSession("realm1");
        final result = await session.call("com.example.greet").arg("QUIC");
        print(result.argString(0));
        await session.close();
      } finally {
        await connection.close();
      }
    }
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem dart run bin/quic_connection.dart`.

These connections check the certificate even on `localhost`. Set `SSL_CERT_FILE` to the
`tls-cert.pem` next to your `xconn.yaml`, only for this command. You don't need it for a server
with a certificate from a public authority. In Rust, open one with `xconn::quic::Connection`.

## Set up the router

The config from `xconn init router` already turns QUIC on. QUIC always needs a certificate:

```yaml
listen:
  quic:
    address: 127.0.0.1:8080
    cert: tls-cert.pem
    key: tls-key.pem
```

Remember to open the port for UDP in your firewall.

A `quic://` or `xconn://` URL without a port uses UDP 443, so clients reach a router that serves
QUIC on 443 at `quic://example.com`.
