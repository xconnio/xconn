# Cryptosign

Cryptosign uses an Ed25519 key pair. The router sends a random challenge, and the client signs
it with its private key. The router only needs the public key, so it never holds a secret.

```mermaid
sequenceDiagram
    Client->>Router: Request login
    Router-->>Client: Random challenge
    Client->>Router: Signed response
    Router-->>Client: Login accepted
```

## Create a key pair

```sh
xconn keygen
```

This prints a public key for the router and a private key for the client. Keep the private key
secret. Don't commit it to your repository.

## Set up the router

In `xconn/xconn.yaml`, replace the `realms:` section with this one:

```yaml title="xconn/xconn.yaml"
realms:
  realm1:
    roles:
      member:
        - uri: ''
          allow: [call, register, publish, subscribe]
    users:
      - authid: carol
        role: member
        authorized_keys:
          - <public key>
```

Replace `<public key>` with yours. To let `carol` log in from several devices, give each one
its own key pair and list all the public keys.

Check the file with `xconn validate`, then restart `xconn serve`.

## Log in

Choose **Async** or **Blocking** for [Rust](../languages/rust.md#install) or
[Python](../languages/python.md#use-asyncio). Save just one version of the file.

Replace `<private key>` with yours. This prints `Logged in as carol`:

=== "Rust"

    === "Async"

        ```rust title="src/bin/cryptosign.rs"
        use xconn::client::connect_cryptosign;

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_cryptosign(
                "xconn://localhost:8080",
                "realm1",
                "carol",
                "<private key>",
            )
            .await?;
            println!("Logged in as {}", session.details().authid());

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/cryptosign.rs"
        use xconn::sync::client::connect_cryptosign;

        fn main() -> Result<(), xconn::Error> {
            let session = connect_cryptosign(
                "xconn://localhost:8080",
                "realm1",
                "carol",
                "<private key>",
            )?;
            println!("Logged in as {}", session.details().authid());

            session.leave()
        }
        ```

    Run it with `cargo run --bin cryptosign`.

=== "Go"

    ```go title="cryptosign/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectCryptosign(
    		context.Background(), "xconn://localhost:8080", "realm1", "carol", "<private key>",
    	)
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	fmt.Println("Logged in as", session.Details().AuthID())
    }
    ```

    Run it with `go run ./cryptosign`.

=== "Python"

    === "Async"

        ```python title="cryptosign.py"
        import asyncio

        from xconn import AsyncClient, CryptoSignAuthenticator


        async def main() -> None:
            authenticator = CryptoSignAuthenticator("carol", "<private key>")

            async with await AsyncClient(authenticator).connect("xconn://localhost:8080", "realm1") as session:
                print("Logged in as", session.details.authid)


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="cryptosign.py"
        from xconn import Client, CryptoSignAuthenticator

        authenticator = CryptoSignAuthenticator("carol", "<private key>")

        with Client(authenticator).connect("xconn://localhost:8080", "realm1") as session:
            print("Logged in as", session.details.authid)
        ```

    Run it with `uv run cryptosign.py`.

=== "Dart"

    ```dart title="bin/cryptosign.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectCryptosign("xconn://localhost:8080", "realm1", "carol", "<private key>");
      print("Logged in as carol");
      await session.close();
    }
    ```

    Run it with `dart run bin/cryptosign.dart`.

=== "JavaScript"

    ```js title="cryptosign.mjs"
    import { connectCryptosign } from "@xconnio/xconn";

    const session = await connectCryptosign("xconn://localhost:8080", "realm1", "carol", "<private key>");
    console.log("Logged in as", session.details.authid);
    await session.close();
    ```

    Run it with `node --import ./setup.mjs cryptosign.mjs`.

If the router doesn't have the matching public key, connecting fails with
`wamp.error.authentication_failed`.
