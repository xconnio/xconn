# QUIC

QUIC runs over UDP and is always encrypted. One connection can carry several sessions and byte
streams, and a lost packet only delays the stream it belongs to. Browsers can't use QUIC
directly, so use [WebTransport](webtransport.md) there.

Before you start, [run a router and set up a project](../README.md), then start the
[RPC service](../rpc.md#register-a-procedure) in any language.

## Connect

You open a connection first, then a session on it. This prints `Hello, QUIC!`:

=== "Rust"

    Add these dependencies, then run `cargo build`:

    ```sh
    cargo add xconn --features quic
    cargo add wampproto rustls-native-certs
    cargo add quinn --no-default-features --features runtime-tokio,rustls-ring
    cargo add rustls --no-default-features --features ring,std
    ```

    The build prints a deprecation warning from `rustls`, which you can ignore here.

    ```rust title="src/bin/quic.rs"
    use std::{error::Error, sync::Arc};

    use quinn::crypto::rustls::QuicClientConfig;
    use wampproto::authenticators::anonymous::AnonymousAuthenticator;
    use xconn::{Codec, Payload, quic};

    #[tokio::main]
    async fn main() -> Result<(), Box<dyn Error>> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![quic::ALPN.to_vec()];
        let config = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));

        let address = "127.0.0.1:8080".parse()?;
        let connection = quic::Connection::connect(address, "localhost", config).await?;
        let authenticator = AnonymousAuthenticator::new("", Default::default());
        let session = connection
            .open_session("realm1", Box::new(Codec::MsgPack), Box::new(authenticator))
            .await?;

        let result = session.call("com.example.greet").arg("QUIC").await?;
        println!("{}", result.arg_str_or(0, ""));

        session.leave().await?;
        connection.close();
        Ok(())
    }
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem cargo run --bin quic`.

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

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem go run ./quic`.

=== "Python"

    ```python title="quic.py"
    from xconn.quic import QUICConnection

    with QUICConnection.connect("localhost:8080", server_name="localhost") as connection:
        with connection.open_session("realm1") as session:
            result = session.call("com.example.greet").arg("QUIC").send()
            print(result.arg_str(0))
    ```

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem uv run quic.py`.

=== "Dart"

    ```dart title="bin/quic.dart"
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

    Run it with `SSL_CERT_FILE=/path/to/xconn/tls-cert.pem dart run bin/quic.dart`.

The router uses a certificate that `xconn init router` made for local use, which your computer
doesn't trust yet. Set `SSL_CERT_FILE` to the `tls-cert.pem` next to your `xconn.yaml`, only
for this command. You don't need it for a server with a certificate from a public authority.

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

A `quic://` URL without a port uses UDP 443, so the `xconn` CLI reaches a router that serves
QUIC on 443 at `quic://example.com`.
