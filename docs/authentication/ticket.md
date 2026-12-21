# Ticket

The client sends a secret, called a ticket, and the router compares it with the one in its
config. It's the simplest method, but anyone who can read the connection can read the ticket,
so use it only with TLS outside your own machine.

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
      - authid: alice
        role: member
        ticket: alice-ticket
```

Check the file with `xconn validate`, then restart `xconn serve`.

## Log in

Choose **Async** or **Blocking** for [Rust](../languages/rust.md#install) or
[Python](../languages/python.md#use-asyncio). Save just one version of the file.

This prints `Logged in as alice`:

=== "Rust"

    === "Async"

        ```rust title="src/bin/ticket.rs"
        use xconn::client::connect_ticket;

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_ticket(
                "xconn://localhost:8080",
                "realm1",
                "alice",
                "alice-ticket",
            )
            .await?;
            println!("Logged in as {}", session.details().authid());

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/ticket.rs"
        use xconn::sync::client::connect_ticket;

        fn main() -> Result<(), xconn::Error> {
            let session = connect_ticket(
                "xconn://localhost:8080",
                "realm1",
                "alice",
                "alice-ticket",
            )?;
            println!("Logged in as {}", session.details().authid());

            session.leave()
        }
        ```

    Run it with `cargo run --bin ticket`.

=== "Go"

    ```go title="ticket/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectTicket(
    		context.Background(), "xconn://localhost:8080", "realm1", "alice", "alice-ticket",
    	)
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	fmt.Println("Logged in as", session.Details().AuthID())
    }
    ```

    Run it with `go run ./ticket`.

=== "Python"

    === "Async"

        ```python title="ticket.py"
        import asyncio

        from xconn import AsyncClient, TicketAuthenticator


        async def main() -> None:
            authenticator = TicketAuthenticator("alice", "alice-ticket")

            async with await AsyncClient(authenticator).connect("xconn://localhost:8080", "realm1") as session:
                print("Logged in as", session.details.authid)


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="ticket.py"
        from xconn import Client, TicketAuthenticator

        authenticator = TicketAuthenticator("alice", "alice-ticket")

        with Client(authenticator).connect("xconn://localhost:8080", "realm1") as session:
            print("Logged in as", session.details.authid)
        ```

    Run it with `uv run ticket.py`.

=== "Dart"

    ```dart title="bin/ticket.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectTicket("xconn://localhost:8080", "realm1", "alice", "alice-ticket");
      print("Logged in as alice");
      await session.close();
    }
    ```

    Run it with `dart run bin/ticket.dart`.

=== "JavaScript"

    ```js title="ticket.mjs"
    import { connectTicket } from "@xconnio/xconn";

    const session = await connectTicket("xconn://localhost:8080", "realm1", "alice", "alice-ticket");
    console.log("Logged in as", session.details.authid);
    await session.close();
    ```

    Run it with `node --import ./setup.mjs ticket.mjs`.

If the ticket is wrong, connecting fails with `wamp.error.authentication_failed`.
