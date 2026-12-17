# Pub/Sub

With publish/subscribe, a program publishes an event to a topic, and the router sends it to
every program subscribed to that topic. Publishers and subscribers don't need to know about
each other.

Before you start, [run a router and set up a project](README.md). Pick your language in any
example below and the others switch with it. Services and clients work across languages, so
you can run each side in a different one.

## Subscribe to a topic

Start this first. It keeps running and prints each event:

=== "Rust"

    ```rust title="src/bin/subscriber.rs"
    use xconn::Payload;
    use xconn::client::connect_anonymous;
    use xconn::types::Event;

    async fn on_news(event: Event) {
        println!("News: {}", event.arg_str_or(0, ""));
    }

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("ws://localhost:8080", "realm1").await?;
        session.subscribe("com.example.news", on_news).await?;

        println!("Waiting for events");
        session.wait_disconnect().await;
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
    	session, err := xconn.ConnectAnonymous(context.Background(), "ws://localhost:8080", "realm1")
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

    ```python title="subscriber.py"
    from xconn import Client, Event


    def on_news(event: Event) -> None:
        print("News:", event.arg_str(0))


    with Client().connect("ws://localhost:8080", "realm1") as session:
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
      final session = await connectAnonymous("ws://localhost:8080", "realm1");
      await session.subscribe("com.example.news", onNews);
      print("Waiting for events");
    }
    ```

    Run it with `dart run bin/subscriber.dart`.

=== "JavaScript / TypeScript"

    ```js title="subscriber.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("ws://localhost:8080", "realm1");

    await session.subscribe("com.example.news", (event) => {
        console.log("News:", event.argString(0));
    });

    console.log("Waiting for events");
    ```

    Run it with `node --import ./setup.mjs subscriber.mjs`.

## Publish an event

Run this in another terminal. The subscriber prints `News: XConn is running`:

=== "Rust"

    ```rust title="src/bin/publisher.rs"
    use xconn::client::connect_anonymous;

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let session = connect_anonymous("ws://localhost:8080", "realm1").await?;

        session
            .publish("com.example.news")
            .arg("XConn is running")
            .option("acknowledge", true)
            .await?;
        println!("Published");

        session.leave().await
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
    	session, err := xconn.ConnectAnonymous(context.Background(), "ws://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	response := session.Publish("com.example.news").Arg("XConn is running").Option("acknowledge", true).Send()
    	if response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	fmt.Println("Published")
    }
    ```

    Run it with `go run ./publisher`.

=== "Python"

    ```python title="publisher.py"
    from xconn import Client

    with Client().connect("ws://localhost:8080", "realm1") as session:
        session.publish("com.example.news").arg("XConn is running").option("acknowledge", True).send()
        print("Published")
    ```

    Run it with `uv run publisher.py`.

=== "Dart"

    ```dart title="bin/publisher.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("ws://localhost:8080", "realm1");

      try {
        await session.publish("com.example.news").arg("XConn is running").option("acknowledge", true);
        print("Published");
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/publisher.dart`.

=== "JavaScript / TypeScript"

    ```js title="publisher.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("ws://localhost:8080", "realm1");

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
