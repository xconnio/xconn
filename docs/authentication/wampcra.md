# Challenge Response

The router sends a random challenge, and the client signs it with a secret they share. The
secret itself never crosses the network, but the router has to store it. In the APIs, this
method is called WAMP-CRA.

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
      - authid: bob
        role: member
        secret: bob-secret
```

Check the file with `xconn validate`, then restart `xconn serve`.

## Log in

Choose **Async** or **Blocking** for [Rust](../languages/rust.md#install) or
[Python](../languages/python.md#use-asyncio). Save just one version of the file.

This prints `Logged in as bob`:

=== "Rust"

    === "Async"

        ```rust title="src/bin/wampcra.rs"
        use xconn::client::connect_wampcra;

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_wampcra(
                "xconn://localhost:8080",
                "realm1",
                "bob",
                "bob-secret",
            )
            .await?;
            println!("Logged in as {}", session.details().authid());

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/wampcra.rs"
        use xconn::sync::client::connect_wampcra;

        fn main() -> Result<(), xconn::Error> {
            let session = connect_wampcra(
                "xconn://localhost:8080",
                "realm1",
                "bob",
                "bob-secret",
            )?;
            println!("Logged in as {}", session.details().authid());

            session.leave()
        }
        ```

    Run it with `cargo run --bin wampcra`.

=== "Go"

    ```go title="wampcra/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectCRA(
    		context.Background(), "xconn://localhost:8080", "realm1", "bob", "bob-secret",
    	)
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	fmt.Println("Logged in as", session.Details().AuthID())
    }
    ```

    Run it with `go run ./wampcra`.

=== "Python"

    === "Async"

        ```python title="wampcra.py"
        import asyncio

        from xconn import AsyncClient, WAMPCRAAuthenticator


        async def main() -> None:
            authenticator = WAMPCRAAuthenticator("bob", "bob-secret")

            async with await AsyncClient(authenticator).connect("xconn://localhost:8080", "realm1") as session:
                print("Logged in as", session.details.authid)


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="wampcra.py"
        from xconn import Client, WAMPCRAAuthenticator

        authenticator = WAMPCRAAuthenticator("bob", "bob-secret")

        with Client(authenticator).connect("xconn://localhost:8080", "realm1") as session:
            print("Logged in as", session.details.authid)
        ```

    Run it with `uv run wampcra.py`.

=== "Dart"

    ```dart title="bin/wampcra.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectCRA("xconn://localhost:8080", "realm1", "bob", "bob-secret");
      print("Logged in as bob");
      await session.close();
    }
    ```

    Run it with `dart run bin/wampcra.dart`.

=== "JavaScript"

    ```js title="wampcra.mjs"
    import { connectCRA } from "@xconnio/xconn";

    const session = await connectCRA("xconn://localhost:8080", "realm1", "bob", "bob-secret");
    console.log("Logged in as", session.details.authid);
    await session.close();
    ```

    Run it with `node --import ./setup.mjs wampcra.mjs`.

If the secret is wrong, connecting fails with `wamp.error.authentication_failed`.
