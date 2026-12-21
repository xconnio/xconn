# WebSocket

WebSocket works in every language, in browsers and in Node.js, and passes through most firewalls
and proxies. In browsers, an [`xconn://` URL](README.md) falls back to WebSocket when
WebTransport can't connect. Use `ws://` or `wss://` to go straight to WebSocket.

## Carry RPC byte streams over WebSocket

The JavaScript client in browsers and Node.js offers `io.xconn.1` first, followed by
the standard WAMP subprotocol for the configured serializer, such as `wamp.2.json`.
The XConn router accepts both on the same WebSocket listener. No extra port or
separate Yamux listener is needed. A reverse proxy must forward the WebSocket
upgrade and the `Sec-WebSocket-Protocol` header.

* With `io.xconn.1`, the client runs [Yamux](yamux.md) over binary WebSocket messages.
  The WAMP session and [RPC byte streams](../byte-streams.md) share one connection.
  Each session selects its serializer from those enabled on the listener.
  Check for `session.transport === "yamux"` in JavaScript.
* If the router selects standard WAMP, `session.transport` is `"websocket"`.
  Calls and events still work, but RPC byte streams are unavailable. Native clients
  using `ws://` or `wss://` also use standard WAMP.

For an embedded Rust router, enable the `yamux` and `rpc-streams` features to carry
RPC byte streams. If you provide a custom WebSocket protocol list, include
`io.xconn.1` and at least one enabled WAMP subprotocol.

Before you start, [run a router and set up a project](../README.md), then start the
[RPC service](../rpc.md#register-a-procedure) in any language.

## Connect

This prints `Hello, WebSocket!`:

=== "Rust"

    ```rust title="src/bin/websocket.rs"
    use xconn::Payload;
    use xconn::client::connect_anonymous;

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("ws://localhost:8080", "realm1").await?;

        let result = session.call("com.example.greet").arg("WebSocket").await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await
    }
    ```

    Run it with `cargo run --bin websocket`.

=== "Go"

    ```go title="websocket/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "ws://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("WebSocket").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./websocket`.

=== "Python"

    ```python title="websocket.py"
    from xconn import Client

    with Client().connect("ws://localhost:8080", "realm1") as session:
        result = session.call("com.example.greet").arg("WebSocket").send()
        print(result.arg_str(0))
    ```

    Run it with `uv run websocket.py`.

=== "Dart"

    ```dart title="bin/websocket.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("ws://localhost:8080", "realm1");

      try {
        final result = await session.call("com.example.greet").arg("WebSocket");
        print(result.argString(0));
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/websocket.dart`.

=== "JavaScript"

    ```js title="websocket.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("ws://localhost:8080", "realm1");

    try {
        const result = await session.call("com.example.greet").arg("WebSocket");
        console.log(result.argString(0));
    } finally {
        await session.close();
    }
    ```

    Run it with `node --import ./setup.mjs websocket.mjs`.

## Use TLS

On a public address, use `wss://`, for example `wss://example.com:8443`. Set the router's
certificate in `xconn/xconn.yaml`, then restart it:

```yaml
tls:
  cert: fullchain.pem
  key: privkey.pem
```

This turns on TLS for the router's other TCP transports too. Pages served over HTTPS can only
connect to `wss://` addresses.
