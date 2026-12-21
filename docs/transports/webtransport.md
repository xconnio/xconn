# WebTransport

WebTransport brings QUIC to browsers. It runs over HTTP/3, is always encrypted, and can carry
byte streams next to your calls. Native programs can use it too, but [QUIC](quic.md) is the
simpler choice there.

Before you start, [initialize a router and set up a project](../README.md).

## Set up the router

WebTransport is off by default. Add this to the `listen:` section of `xconn/xconn.yaml`, then
restart the router:

```yaml title="webtransport.yaml"
  webtransport:
    # For native programs
    - address: 127.0.0.1:8082
      cert: tls-cert.pem
      key: tls-key.pem
    # For browsers, during development
    - address: 127.0.0.1:8083
      cert_hash_address: 127.0.0.1:8084
```

Browsers don't accept the certificate from `xconn init router`. The second listener makes a temporary
one that they do, and shares its fingerprint on port 8084.

## Connect

After restarting the router, start the [RPC service](../rpc.md#register-a-procedure)
in any language. The following clients print `Hello, WebTransport!`.

=== "Rust"

    Add these dependencies, then run `cargo build`:

    ```sh
    cargo add xconn --features webtransport
    cargo add wampproto rustls-native-certs
    cargo add rustls --no-default-features --features ring,std
    ```

    The build prints a deprecation warning from `rustls`, which you can ignore here.

    ```rust title="src/bin/webtransport.rs"
    use std::{error::Error, sync::Arc};

    use wampproto::authenticators::anonymous::AnonymousAuthenticator;
    use xconn::webtransport::Connection;
    use xconn::{Codec, Payload};

    #[tokio::main]
    async fn main() -> Result<(), Box<dyn Error>> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();

        let url = "https://localhost:8082/xconn";
        let connection = Connection::connect_with_tls(url, tls).await?.connection;
        let authenticator = AnonymousAuthenticator::new("", Default::default());
        let session = connection
            .open_session("realm1", Box::new(Codec::MsgPack), Box::new(authenticator))
            .await?;

        let result = session
            .call("com.example.greet")
            .arg("WebTransport")
            .await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await?;
        connection.close();
        Ok(())
    }
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem cargo run --bin webtransport`.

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
    	session, err := xconn.ConnectWebTransport(context.Background(), "https://localhost:8082/xconn", "realm1", nil)
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Connection().Close()
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("WebTransport").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem go run ./webtransport`.

=== "Python"

    ```python title="webtransport.py"
    from xconn.webtransport import WebTransportConnection

    with WebTransportConnection.connect("https://localhost:8082/xconn") as connection:
        with connection.open_session("realm1") as session:
            result = session.call("com.example.greet").arg("WebTransport").send()
            print(result.arg_str(0))
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem uv run webtransport.py`.

=== "Dart"

    ```dart title="bin/webtransport.dart"
    import "package:xconn/webtransport.dart";

    Future<void> main() async {
      final connection = await WebTransportConnection.connect("https://localhost:8082/xconn");

      try {
        final session = await connection.openSession("realm1");
        final result = await session.call("com.example.greet").arg("WebTransport");
        print(result.argString(0));
        await session.close();
      } finally {
        await connection.close();
      }
    }
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem dart run bin/webtransport.dart`.

=== "JavaScript"

    ```js title="webtransport.mjs"
    import { WebTransportConnection } from "@xconnio/xconn";

    // Only for local development: trust the router's temporary certificate.
    const { hash } = await (await fetch("http://localhost:8084/wt-cert-hash")).json();
    const value = Uint8Array.from(atob(hash), (character) => character.charCodeAt(0));

    const connection = await WebTransportConnection.connect("https://127.0.0.1:8083/xconn", {
        serverCertificateHashes: [{ algorithm: "sha-256", value }],
    });

    try {
        const session = await connection.openSession("realm1");
        const result = await session.call("com.example.greet").arg("WebTransport");
        console.log(result.argString(0));
        await session.close();
    } finally {
        await connection.close();
    }
    ```

    Use the [browser setup](../languages/javascript.md#use-it-in-a-browser) and replace the caller script with
    `<script type="module" src="webtransport.mjs"></script>`. The result appears in the browser console.

For the native programs: the router uses a certificate that `xconn init router` made for local use, which your computer
doesn't trust yet. Set `SSL_CERT_FILE` to the `tls-cert.pem` next to your `xconn.yaml`, only
for this command. You don't need it for a server with a certificate from a public authority.

## In production

Use one listener with a certificate from a public authority. Browsers then need no
fingerprint, so leave out `cert_hash_address` and `serverCertificateHashes`:

```yaml
listen:
  webtransport:
    address: 0.0.0.0:443
    cert: fullchain.pem
    key: privkey.pem
```
