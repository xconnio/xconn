# Pub/Sub

With publish/subscribe, a program publishes an event to a topic, and the router sends it to
every program subscribed to that topic. Publishers and subscribers don't need to know about
each other.

Before you start, [run a router and set up a project](README.md). Pick your language in any
example below and the others switch with it. Services and clients work across languages, so
you can run each side in a different one.

For Rust and Python, choose **Async** or **Blocking** and save only that version
of each file. [Blocking Rust](languages/rust.md#install) needs the `sync` feature.
Async Python uses [asyncio](languages/python.md#use-asyncio).

## Subscribe to a topic

Start this first. It keeps running and prints each event:

=== "Rust"

    === "Async"

        ```rust title="src/bin/subscriber.rs"
        use xconn::Payload;
        use xconn::client::connect_anonymous;
        use xconn::types::Event;

        async fn on_news(event: Event) {
            println!("News: {}", event.arg_str_or(0, ""));
        }

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;
            session.subscribe("com.example.news", on_news).await?;

            println!("Waiting for events");
            session.wait_disconnect().await;
            Ok(())
        }
        ```

    === "Blocking"

        ```rust title="src/bin/subscriber.rs"
        use xconn::Payload;
        use xconn::sync::client::connect_anonymous;
        use xconn::types::Event;

        fn on_news(event: Event) {
            println!("News: {}", event.arg_str_or(0, ""));
        }

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;
            session.subscribe("com.example.news", on_news).send()?;

            println!("Waiting for events");
            session.wait_disconnect();
            Ok(())
        }
        ```

    Run it with `cargo run --bin subscriber`.

=== "Go"

    ```go title="subscriber/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func onNews(event *xconn.Event) {
    	fmt.Println("News:", event.ArgStringOr(0, ""))
    }

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	if response := session.Subscribe("com.example.news", onNews).Send(); response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	fmt.Println("Waiting for events")
    	<-session.Done()
    }
    ```

    Run it with `go run ./subscriber`.

=== "Python"

    === "Async"

        ```python title="subscriber.py"
        import asyncio

        from xconn import AsyncClient, Event


        async def on_news(event: Event) -> None:
            print("News:", event.arg_str(0))


        async def main() -> None:
            disconnected = asyncio.Event()
            async with await AsyncClient().connect(
                "xconn://localhost:8080", "realm1", disconnect_callback=disconnected.set
            ) as session:
                await session.subscribe("com.example.news", on_news)
                print("Waiting for events")
                await disconnected.wait()


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="subscriber.py"
        from xconn import Client, Event


        def on_news(event: Event) -> None:
            print("News:", event.arg_str(0))


        with Client().connect("xconn://localhost:8080", "realm1") as session:
            session.subscribe("com.example.news", on_news).send()
            print("Waiting for events")
            session.run_forever()
        ```

    Run it with `uv run subscriber.py`.

=== "Dart"

    ```dart title="bin/subscriber.dart"
    import "package:xconn/xconn.dart";

    void onNews(Event event) {
      print("News: ${event.argString(0)}");
    }

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");
      await session.subscribe("com.example.news", onNews);
      print("Waiting for events");
    }
    ```

    Run it with `dart run bin/subscriber.dart`.

=== "JavaScript"

    ```js title="subscriber.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    await session.subscribe("com.example.news", (event) => {
        console.log("News:", event.argString(0));
    });

    console.log("Waiting for events");
    ```

    Run it with `node --import ./setup.mjs subscriber.mjs`.

To receive several topics with one subscription, use a prefix or a wildcard, in which an empty component
matches any. The handler finds the event's topic in the `topic` detail:

=== "Go"

    ```go
    session.Subscribe("com.example.news.", handler).Prefix().Send()    // com.example.news.sport
    session.Subscribe("com.example..alert", handler).Wildcard().Send() // com.example.fan.alert
    ```

=== "Python"

    ```python
    session.subscribe("com.example.news.", handler).prefix().send()  # com.example.news.sport
    session.subscribe("com.example..alert", handler).wildcard().send()  # com.example.fan.alert
    ```

=== "Dart"

    ```dart
    await session.subscribe("com.example.news.", handler).prefix(); // com.example.news.sport
    await session.subscribe("com.example..alert", handler).wildcard(); // com.example.fan.alert
    ```

=== "JavaScript"

    ```js
    await session.subscribe("com.example.news.", handler).prefix(); // com.example.news.sport
    await session.subscribe("com.example..alert", handler).wildcard(); // com.example.fan.alert
    ```

Topics below `wamp.` are reserved for the router. You can subscribe to them, but publishing to one is
not authorized.

## Publish an event

Run this in another terminal. The subscriber prints `News: XConn is running`:

=== "Rust"

    === "Async"

        ```rust title="src/bin/publisher.rs"
        use xconn::client::connect_anonymous;

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;

            session
                .publish("com.example.news")
                .arg("XConn is running")
                .option("acknowledge", true)
                .await?;
            println!("Published");

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/publisher.rs"
        use xconn::sync::client::connect_anonymous;

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;

            session
                .publish("com.example.news")
                .arg("XConn is running")
                .option("acknowledge", true)
                .send()?;
            println!("Published");

            session.leave()
        }
        ```

    Run it with `cargo run --bin publisher`.

=== "Go"

    ```go title="publisher/main.go"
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

    	response := session.Publish("com.example.news").Arg("XConn is running").Acknowledge(true).Send()
    	if response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	fmt.Println("Published")
    }
    ```

    Run it with `go run ./publisher`.

=== "Python"

    === "Async"

        ```python title="publisher.py"
        import asyncio

        from xconn import AsyncClient


        async def main() -> None:
            async with await AsyncClient().connect("xconn://localhost:8080", "realm1") as session:
                await session.publish("com.example.news").arg("XConn is running").acknowledge(True)
                print("Published")


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="publisher.py"
        from xconn import Client

        with Client().connect("xconn://localhost:8080", "realm1") as session:
            session.publish("com.example.news").arg("XConn is running").acknowledge(True).send()
            print("Published")
        ```

    Run it with `uv run publisher.py`.

=== "Dart"

    ```dart title="bin/publisher.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");

      try {
        await session.publish("com.example.news").arg("XConn is running").acknowledge(true);
        print("Published");
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/publisher.dart`.

=== "JavaScript"

    ```js title="publisher.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    try {
        await session.publish("com.example.news").arg("XConn is running").acknowledge();
        console.log("Published");
    } finally {
        await session.close();
    }
    ```

    Run it with `node --import ./setup.mjs publisher.mjs`.

The examples ask the router to acknowledge the event, so they know it was accepted before
they disconnect.

A session doesn't receive the events it publishes itself. Events only reach programs that are
subscribed at that moment. To read earlier ones, use [event history](event-history.md).
