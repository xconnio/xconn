# RawSocket

RawSocket sends messages straight over TCP or a Unix socket, with less overhead than WebSocket.
It suits backend services on a network you control. Browsers and the JavaScript package don't
support it.

Before you start, [run a router and set up a project](../README.md), then start the
[RPC service](../rpc.md#register-a-procedure) in any language.

## Connect

The router accepts RawSocket on the same port as WebSocket, so only the address changes. This
prints `Hello, RawSocket!`:

=== "Rust"

    ```rust title="src/bin/rawsocket.rs"
    use xconn::Payload;
    use xconn::client::connect_anonymous;

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("rs://localhost:8080", "realm1").await?;

        let result = session.call("com.example.greet").arg("RawSocket").await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await
    }
    ```

    Run it with `cargo run --bin rawsocket`.

=== "Go"

    ```go title="rawsocket/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "rs://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("RawSocket").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./rawsocket`.

=== "Python"

    ```python title="rawsocket.py"
    from xconn import Client

    with Client().connect("rs://localhost:8080", "realm1") as session:
        result = session.call("com.example.greet").arg("RawSocket").send()
        print(result.arg_str(0))
    ```

    Run it with `uv run rawsocket.py`.

=== "Dart"

    ```dart title="bin/rawsocket.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("rs://localhost:8080", "realm1");

      try {
        final result = await session.call("com.example.greet").arg("RawSocket");
        print(result.argString(0));
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/rawsocket.dart`.

## Use a Unix socket

For programs on the same machine, a Unix socket avoids the network. Change `rawsocket` in the
`listen:` section of `xconn/xconn.yaml` to a path, then restart the router:

```yaml
listen:
  rawsocket: /tmp/xconn.sock
```

Connect to `unix:///tmp/xconn.sock`.
