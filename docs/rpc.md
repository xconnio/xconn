# RPC

With a remote procedure call (RPC), one program registers a procedure and another calls it
by name. The router passes the call along and returns the result.

Before you start, [run a router and set up a project](README.md). Pick your language in any
example below and the others switch with it. Services and clients work across languages, so
you can run each side in a different one.

For Rust and Python, choose **Async** or **Blocking** and save only that version
of each file. [Blocking Rust](languages/rust.md#install) needs the `sync` feature.
Async Python uses [asyncio](languages/python.md#use-asyncio).

## Register a procedure

Start this first. It keeps running and answers calls:

=== "Rust"

    === "Async"

        ```rust title="src/bin/callee.rs"
        use xconn::Payload;
        use xconn::client::connect_anonymous;
        use xconn::types::{Invocation, Result as RpcResult};

        async fn greet(invocation: Invocation) -> RpcResult {
            let name = invocation.arg_str_or(0, "stranger");
            RpcResult::arg(format!("Hello, {name}!"))
        }

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;
            session.register("com.example.greet", greet).await?;

            println!("Waiting for calls");
            session.wait_disconnect().await;
            Ok(())
        }
        ```

    === "Blocking"

        ```rust title="src/bin/callee.rs"
        use xconn::Payload;
        use xconn::sync::client::connect_anonymous;
        use xconn::types::{Invocation, Result as RpcResult};

        fn greet(invocation: Invocation) -> RpcResult {
            let name = invocation.arg_str_or(0, "stranger");
            RpcResult::arg(format!("Hello, {name}!"))
        }

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;
            session.register("com.example.greet", greet).send()?;

            println!("Waiting for calls");
            session.wait_disconnect();
            Ok(())
        }
        ```

    Run it with `cargo run --bin callee`.

=== "Go"

    ```go title="callee/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func greet(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
    	name := invocation.ArgStringOr(0, "stranger")
    	return xconn.NewResult("Hello, " + name + "!")
    }

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	if response := session.Register("com.example.greet", greet).Send(); response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	fmt.Println("Waiting for calls")
    	<-session.Done()
    }
    ```

    Run it with `go run ./callee`.

=== "Python"

    === "Async"

        ```python title="callee.py"
        import asyncio

        from xconn import AsyncClient, Invocation, Result


        async def greet(invocation: Invocation) -> Result:
            name = invocation.arg_str(0)
            return Result.create(f"Hello, {name}!")


        async def main() -> None:
            disconnected = asyncio.Event()
            async with await AsyncClient().connect(
                "xconn://localhost:8080", "realm1", disconnect_callback=disconnected.set
            ) as session:
                await session.register("com.example.greet", greet)
                print("Waiting for calls")
                await disconnected.wait()


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="callee.py"
        from xconn import Client, Invocation, Result


        def greet(invocation: Invocation) -> Result:
            name = invocation.arg_str(0)
            return Result.create(f"Hello, {name}!")


        with Client().connect("xconn://localhost:8080", "realm1") as session:
            session.register("com.example.greet", greet).send()
            print("Waiting for calls")
            session.run_forever()
        ```

    Run it with `uv run callee.py`.

=== "Dart"

    ```dart title="bin/callee.dart"
    import "package:xconn/xconn.dart";

    Future<Result> greet(Invocation invocation) async {
      final name = invocation.argString(0);
      return Result(args: ["Hello, $name!"]);
    }

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");
      await session.register("com.example.greet", greet);
      print("Waiting for calls");
    }
    ```

    Run it with `dart run bin/callee.dart`.

=== "JavaScript"

    ```js title="callee.mjs"
    import { connect, Result } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    await session.register("com.example.greet", (invocation) => {
        const name = invocation.argString(0);
        return Result.create(`Hello, ${name}!`);
    });

    console.log("Waiting for calls");
    ```

    Run it with `node --import ./setup.mjs callee.mjs`.

A URI is made of components separated by dots, without spaces or `#`. Only a prefix or wildcard
pattern can have empty components; anything else fails with `wamp.error.invalid_uri`.

URIs below `wamp.` are reserved for the router. Registering one fails with
`wamp.error.not_authorized`, and a prefix or wildcard registration never receives calls to them.

### Handle several procedures

A registration covers one exact URI by default. Use a prefix to cover every URI that starts the same
way, or a wildcard, in which an empty component matches any. The handler finds the called URI in the
`procedure` detail:

=== "Go"

    ```go
    handler := func(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
    	return xconn.NewResult(invocation.Details()["procedure"])
    }
    session.Register("com.example.lamp.", handler).Prefix().Send()     // com.example.lamp.on
    session.Register("com.example..status", handler).Wildcard().Send() // com.example.fan.status
    ```

=== "Python"

    ```python
    def handler(invocation):
        return Result([invocation.details["procedure"]])

    session.register("com.example.lamp.", handler).prefix().send()  # com.example.lamp.on
    session.register("com.example..status", handler).wildcard().send()  # com.example.fan.status
    ```

=== "Dart"

    ```dart
    Future<Result> handler(Invocation invocation) async => Result(args: [invocation.details["procedure"]]);
    await session.register("com.example.lamp.", handler).prefix(); // com.example.lamp.on
    await session.register("com.example..status", handler).wildcard(); // com.example.fan.status
    ```

=== "JavaScript"

    ```js
    const handler = (invocation) => new Result([invocation.details.procedure]);
    await session.register("com.example.lamp.", handler).prefix(); // com.example.lamp.on
    await session.register("com.example..status", handler).wildcard(); // com.example.fan.status
    ```

### Share a procedure

Only one session can register a procedure by default. To run several instances of a service, register
each one with the same invocation policy: `first`, `last`, `roundrobin` or `random`. The policy chooses
the instance that gets each call:

=== "Go"

    ```go
    // Import "github.com/xconnio/xconn/bindings/go/protocol".
    session.Register("com.example.resize", resize).Invoke(protocol.InvokeRoundRobin).Send()
    ```

=== "Python"

    ```python
    from xconn.types import InvokeOptions

    session.register("com.example.resize", resize).invoke(InvokeOptions.ROUNDROBIN).send()
    ```

=== "Dart"

    ```dart
    await session.register("com.example.resize", resize).invoke(InvocationPolicy.roundrobin);
    ```

=== "JavaScript"

    ```js
    await session.register("com.example.resize", resize).invoke("roundrobin");
    ```

## Call it

Run this in another terminal. It prints `Hello, Alice!`:

=== "Rust"

    === "Async"

        ```rust title="src/bin/caller.rs"
        use xconn::Payload;
        use xconn::client::connect_anonymous;

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;

            let result = session.call("com.example.greet").arg("Alice").await?;
            println!("{}", result.arg_str_or(0, ""));

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/caller.rs"
        use xconn::Payload;
        use xconn::sync::client::connect_anonymous;

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;

            let result = session.call("com.example.greet").arg("Alice").send()?;
            println!("{}", result.arg_str_or(0, ""));

            session.leave()
        }
        ```

    Run it with `cargo run --bin caller`.

=== "Go"

    ```go title="caller/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("Alice").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./caller`.

=== "Python"

    === "Async"

        ```python title="caller.py"
        import asyncio

        from xconn import AsyncClient


        async def main() -> None:
            async with await AsyncClient().connect("xconn://localhost:8080", "realm1") as session:
                result = await session.call("com.example.greet").arg("Alice")
                print(result.arg_str(0))


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="caller.py"
        from xconn import Client

        with Client().connect("xconn://localhost:8080", "realm1") as session:
            result = session.call("com.example.greet").arg("Alice").send()
            print(result.arg_str(0))
        ```

    Run it with `uv run caller.py`.

=== "Dart"

    ```dart title="bin/caller.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");

      try {
        final result = await session.call("com.example.greet").arg("Alice");
        print(result.argString(0));
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/caller.dart`.

=== "JavaScript"

    ```js title="caller.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    try {
        const result = await session.call("com.example.greet").arg("Alice");
        console.log(result.argString(0));
    } finally {
        await session.close();
    }
    ```

    Run it with `node --import ./setup.mjs caller.mjs`.

## Next steps

- [Get progress during a long call](streaming-calls.md)
- [Read arguments and results safely](payload.md)
- [Check whether a procedure is registered](probe.md)
- [Understand when requests are sent](fluent-api.md)
