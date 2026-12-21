# WebTransport

WebTransport brings QUIC to browsers. It runs over HTTP/3, is always encrypted, and can carry
byte streams next to your calls. Native programs can use it too, but [QUIC](quic.md) is the
simpler choice there.

In a browser, an [`xconn://` URL](README.md) uses WebTransport, and falls back to WebSocket when
the browser lacks WebTransport or UDP is blocked. The JavaScript client can still use RPC
byte streams if the router accepts [Yamux over WebSocket](websocket.md#carry-rpc-byte-streams-over-websocket).

Before you start, [run a router and set up a project](../README.md), then start the
[RPC service](../rpc.md#register-a-procedure) in any language.

## Connect from a browser

This prints `Hello, WebTransport!` in the browser console:

```js title="webtransport.mjs"
import { connect } from "@xconnio/xconn";

const session = await connect("xconn://localhost:8080", "realm1");

try {
    const result = await session.call("com.example.greet").arg("WebTransport");
    console.log(result.argString(0));
} finally {
    await session.close();
}
```

Use the [browser setup](../languages/javascript.md#use-it-in-a-browser) and replace the caller
script with `<script type="module" src="webtransport.mjs"></script>`.

Browsers don't accept a self-signed certificate, so the router makes a short-lived one for
WebTransport and renews it every day. For a loopback host such as `localhost`, the client first
asks the router for that certificate's fingerprint at `http://localhost:8080/wt-cert-hash`, then
trusts it with `serverCertificateHashes`.

To use WebTransport only, without the WebSocket fallback, connect to an `https://` URL. Pass
the fingerprint yourself:

```js
import { connect } from "@xconnio/xconn";

// Only for local development: trust the router's short-lived certificate.
const { hash } = await (await fetch("http://localhost:8080/wt-cert-hash")).json();
const value = Uint8Array.from(atob(hash), (character) => character.charCodeAt(0));

const session = await connect("https://localhost:8080", "realm1", {
    serverCertificateHashes: [{ algorithm: "sha-256", value }],
});
```

## Connect from a native program

Native programs connect to `https://` URLs. This prints `Hello, WebTransport!`:

=== "Rust"

    Turn on the feature with `cargo add xconn --features webtransport`.

    ```rust title="src/bin/webtransport.rs"
    use xconn::Payload;
    use xconn::client::connect_anonymous;

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("https://localhost:8080", "realm1").await?;

        let result = session.call("com.example.greet").arg("WebTransport").await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await
    }
    ```

    Run it with `cargo run --bin webtransport`.

=== "Go"

    ```go title="webtransport/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "https://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("WebTransport").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./webtransport`.

=== "Python"

    ```python title="webtransport.py"
    from xconn import Client

    with Client().connect("https://localhost:8080", "realm1") as session:
        result = session.call("com.example.greet").arg("WebTransport").send()
        print(result.arg_str(0))
    ```

    Run it with `uv run webtransport.py`.

=== "Dart"

    ```dart title="bin/webtransport.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("https://localhost:8080", "realm1");

      try {
        final result = await session.call("com.example.greet").arg("WebTransport");
        print(result.argString(0));
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/webtransport.dart`.

A native client trusts any certificate from a loopback host. For another host, it checks the
certificate against your system's certificate authorities.

## Set up the router

The config from `xconn init router` serves WebTransport on UDP 8080, next to QUIC:

```yaml
listen:
  websocket: 127.0.0.1:8080
  webtransport: 127.0.0.1:8080
```

Without a certificate, the router makes the short-lived one browsers accept. It prints the
fingerprint when it starts and again each time it renews the certificate:

```text
INFO Listening on https://192.168.1.20:8080 (WebTransport, --cert-hash YSyJs2B3k+Gv59C0zr7hO3omEZadw3GsJCwcOnK9xD8=)
```

A native client on another machine passes it with `--cert-hash`. A WebSocket
listener at the same address serves its fingerprint at `/wt-cert-hash`. To serve the
fingerprint on a port of its own, set `cert_hash_address`:

```yaml
listen:
  webtransport:
    address: 127.0.0.1:8080
    cert_hash_address: 127.0.0.1:8084
```

## In production

Use a certificate from a public authority. Browsers then need no fingerprint:

```yaml
listen:
  webtransport:
    address: 0.0.0.0:443
    cert: fullchain.pem
    key: privkey.pem
```

Serve WebSocket with TLS on TCP 443 at the same address too, so browsers can fall back to it on
networks that block UDP.
