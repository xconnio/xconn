# Streaming calls

A normal call sends one request and gets one result. A streaming call can send several
results, several inputs, or both. All five languages support both directions.

Before you start, [run a router and set up a project](README.md). Pick your language in any
example below and the others switch with it. Services and clients work across languages, so
you can run each side in a different one.

For Rust and Python, choose **Async** or **Blocking** and save only that version
of each file. [Blocking Rust](languages/rust.md#install) needs the `sync` feature.
Async Python uses [asyncio](languages/python.md#use-asyncio).

## Receive progress

The procedure sends updates while it works, then returns the final result.

```mermaid
sequenceDiagram
    Client->>Service: Start download
    Service-->>Client: Progress 25%
    Service-->>Client: Progress 50%
    Service-->>Client: Progress 75%
    Service-->>Client: Download complete
```

### Service

=== "Rust"

    === "Async"

        ```rust title="src/bin/progress_callee.rs"
        use std::time::Duration;

        use xconn::client::connect_anonymous;
        use xconn::session::InvocationContext;
        use xconn::types::Result as RpcResult;

        async fn download(context: InvocationContext) -> RpcResult {
            for percent in ["25%", "50%", "75%"] {
                if let Err(error) = context
                    .send_progress(vec![percent.into()], Default::default())
                    .await
                {
                    eprintln!("Could not send progress: {error}");
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }

            RpcResult::arg("Download complete")
        }

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;
            session
                .register_context("com.example.download", Default::default(), download)
                .await?;

            println!("Waiting for calls");
            session.wait_disconnect().await;
            Ok(())
        }
        ```

    === "Blocking"

        ```rust title="src/bin/progress_callee.rs"
        use std::time::Duration;

        use xconn::sync::client::connect_anonymous;
        use xconn::sync::session::InvocationContext;
        use xconn::types::Result as RpcResult;

        fn download(context: InvocationContext) -> RpcResult {
            for percent in ["25%", "50%", "75%"] {
                if let Err(error) = context.send_progress(vec![percent.into()], Default::default()) {
                    eprintln!("Could not send progress: {error}");
                }
                std::thread::sleep(Duration::from_millis(500));
            }

            RpcResult::arg("Download complete")
        }

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;
            session.register_context("com.example.download", Default::default(), download)?;

            println!("Waiting for calls");
            session.wait_disconnect();
            Ok(())
        }
        ```

    Run it with `cargo run --bin progress_callee`.

=== "Go"

    ```go title="progress_callee/main.go"
    package main

    import (
        "context"
        "fmt"
        "log"
        "time"

        "github.com/xconnio/xconn/bindings/go"
    )

    func download(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
        for _, percent := range []string{"25%", "50%", "75%"} {
            if err := invocation.SendProgress([]any{percent}, nil); err != nil {
                return &xconn.Result{Err: err}
            }
            time.Sleep(500 * time.Millisecond)
        }

        return xconn.NewResult("Download complete")
    }

    func main() {
        session, err := xconn.ConnectAnonymous(context.Background(), "xconn://localhost:8080", "realm1")
        if err != nil {
            log.Fatal(err)
        }
        defer session.Close()

        if response := session.Register("com.example.download", download).Send(); response.Err != nil {
            log.Fatal(response.Err)
        }

        fmt.Println("Waiting for calls")
        <-session.Done()
    }
    ```

    Run it with `go run ./progress_callee`.

=== "Python"

    === "Async"

        ```python title="progress_callee.py"
        import asyncio

        from xconn import AsyncClient, Invocation, Result


        async def download(invocation: Invocation) -> Result:
            for percent in (25, 50, 75):
                await invocation.send_progress(f"{percent}%")
                await asyncio.sleep(0.5)

            return Result.create("Download complete")


        async def main() -> None:
            disconnected = asyncio.Event()
            async with await AsyncClient().connect(
                "xconn://localhost:8080", "realm1", disconnect_callback=disconnected.set
            ) as session:
                await session.register("com.example.download", download)
                print("Waiting for calls")
                await disconnected.wait()


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="progress_callee.py"
        import time

        from xconn import Client, Invocation, Result


        def download(invocation: Invocation) -> Result:
            for percent in (25, 50, 75):
                invocation.send_progress(f"{percent}%")
                time.sleep(0.5)

            return Result.create("Download complete")


        with Client().connect("xconn://localhost:8080", "realm1") as session:
            session.register("com.example.download", download).send()
            print("Waiting for calls")
            session.run_forever()
        ```

    Run it with `uv run progress_callee.py`.

=== "Dart"

    ```dart title="bin/progress_callee.dart"
    import "package:xconn/xconn.dart";

    Future<Result> download(Invocation invocation) async {
      for (final percent in ["25%", "50%", "75%"]) {
        await invocation.sendProgress([percent], null);
        await Future<void>.delayed(const Duration(milliseconds: 500));
      }

      return Result(args: ["Download complete"]);
    }

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");
      await session.register("com.example.download", download);
      print("Waiting for calls");
    }
    ```

    Run it with `dart run bin/progress_callee.dart`.

=== "JavaScript"

    ```js title="progress_callee.mjs"
    import { connect, Result } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    await session.register("com.example.download", async (invocation) => {
        for (const percent of ["25%", "50%", "75%"]) {
            await invocation.sendProgress([percent]);
            await new Promise((resolve) => setTimeout(resolve, 500));
        }

        return Result.create("Download complete");
    });

    console.log("Waiting for calls");
    ```

    Run it with `node --import ./setup.mjs progress_callee.mjs`.

### Client

=== "Rust"

    === "Async"

        ```rust title="src/bin/progress_caller.rs"
        use xconn::Payload;
        use xconn::client::connect_anonymous;

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;

            let call = session.call("com.example.download").stream().await?;
            while let Some(result) = call.receive().await? {
                let label = if result.is_progress() {
                    "Progress"
                } else {
                    "Result"
                };
                println!("{label}: {}", result.arg_str_or(0, ""));
            }

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/progress_caller.rs"
        use xconn::Payload;
        use xconn::sync::client::connect_anonymous;

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;

            let call = session.call("com.example.download").stream()?;
            while let Some(result) = call.receive()? {
                let label = if result.is_progress() { "Progress" } else { "Result" };
                println!("{label}: {}", result.arg_str_or(0, ""));
            }

            session.leave()
        }
        ```

    Run it with `cargo run --bin progress_caller`.

=== "Go"

    ```go title="progress_caller/main.go"
    package main

    import (
        "context"
        "errors"
        "fmt"
        "io"
        "log"

        "github.com/xconnio/xconn/bindings/go"
    )

    func main() {
        ctx := context.Background()

        session, err := xconn.ConnectAnonymous(ctx, "xconn://localhost:8080", "realm1")
        if err != nil {
            log.Fatal(err)
        }
        defer session.Close()

        call, err := session.Call("com.example.download").Stream()
        if err != nil {
            log.Fatal(err)
        }
        defer call.Close()

        for {
            result, err := call.Receive(ctx)
            if errors.Is(err, io.EOF) {
                return
            }
            if err != nil {
                log.Fatal(err)
            }

            if result.Progress() {
                fmt.Println("Progress:", result.ArgStringOr(0, ""))
            } else {
                fmt.Println("Result:", result.ArgStringOr(0, ""))
            }
        }
    }
    ```

    Run it with `go run ./progress_caller`.

=== "Python"

    === "Async"

        ```python title="progress_caller.py"
        import asyncio

        from xconn import AsyncClient


        async def main() -> None:
            async with await AsyncClient().connect("xconn://localhost:8080", "realm1") as session:
                async with await session.call("com.example.download").stream() as call:
                    async for result in call.results():
                        print("Progress:" if result.progress else "Result:", result.arg_str(0))


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="progress_caller.py"
        from xconn import Client

        with Client().connect("xconn://localhost:8080", "realm1") as session:
            with session.call("com.example.download").stream() as call:
                for result in call.results():
                    print("Progress:" if result.progress else "Result:", result.arg_str(0))
        ```

    Run it with `uv run progress_caller.py`.

=== "Dart"

    ```dart title="bin/progress_caller.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");

      try {
        final call = await session.call("com.example.download").stream();

        await for (final result in call.results()) {
          final label = result.progress ? "Progress" : "Result";
          print("$label: ${result.argString(0)}");
        }
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/progress_caller.dart`.

=== "JavaScript"

    ```js title="progress_caller.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    try {
        const call = await session.call("com.example.download").stream();

        for await (const result of call.results()) {
            console.log(result.progress ? "Progress:" : "Result:", result.argString(0));
        }
    } finally {
        await session.close();
    }
    ```

    Run it with `node --import ./setup.mjs progress_caller.mjs`.

The client prints each update as it arrives:

```text
Progress: 25%
Progress: 50%
Progress: 75%
Result: Download complete
```

## Send input in chunks

The client starts the call with the first chunk, then sends more. The service's handler runs
once for each chunk. While more are coming, it finishes without a final result.

### Service

=== "Rust"

    === "Async"

        ```rust title="src/bin/upload_callee.rs"
        use xconn::Payload;
        use xconn::client::connect_anonymous;
        use xconn::session::InvocationContext;
        use xconn::types::Result as RpcResult;

        // Runs once for each chunk.
        async fn upload(context: InvocationContext) -> RpcResult {
            let chunk = context.invocation.arg_str_or(0, "");
            let reply = format!("Received {chunk}");
            if let Err(error) = context
                .send_progress(vec![reply.into()], Default::default())
                .await
            {
                eprintln!("Could not send progress: {error}");
            }

            if context.invocation.details.get("progress") == Some(&true.into()) {
                return RpcResult::no_result(); // More chunks are coming.
            }

            RpcResult::arg("Upload complete")
        }

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;
            session
                .register_context("com.example.upload", Default::default(), upload)
                .await?;

            println!("Waiting for calls");
            session.wait_disconnect().await;
            Ok(())
        }
        ```

    === "Blocking"

        ```rust title="src/bin/upload_callee.rs"
        use xconn::Payload;
        use xconn::sync::client::connect_anonymous;
        use xconn::sync::session::InvocationContext;
        use xconn::types::Result as RpcResult;

        // Runs once for each chunk.
        fn upload(context: InvocationContext) -> RpcResult {
            let chunk = context.arg_str_or(0, "");
            let reply = format!("Received {chunk}");
            if let Err(error) = context.send_progress(vec![reply.into()], Default::default()) {
                eprintln!("Could not send progress: {error}");
            }

            if context.details.get("progress") == Some(&true.into()) {
                return RpcResult::no_result(); // More chunks are coming.
            }

            RpcResult::arg("Upload complete")
        }

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;
            session.register_context("com.example.upload", Default::default(), upload)?;

            println!("Waiting for calls");
            session.wait_disconnect();
            Ok(())
        }
        ```

    Run it with `cargo run --bin upload_callee`.

=== "Go"

    ```go title="upload_callee/main.go"
    package main

    import (
        "context"
        "fmt"
        "log"

        "github.com/xconnio/xconn/bindings/go"
    )

    // Runs once for each chunk.
    func upload(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
        chunk := invocation.ArgStringOr(0, "")
        if err := invocation.SendProgress([]any{"Received " + chunk}, nil); err != nil {
            return &xconn.Result{Err: err}
        }

        if invocation.Progress() {
            return xconn.NewResultError(xconn.ErrNoResult) // More chunks are coming.
        }

        return xconn.NewResult("Upload complete")
    }

    func main() {
        session, err := xconn.ConnectAnonymous(context.Background(), "xconn://localhost:8080", "realm1")
        if err != nil {
            log.Fatal(err)
        }
        defer session.Close()

        if response := session.Register("com.example.upload", upload).Send(); response.Err != nil {
            log.Fatal(response.Err)
        }

        fmt.Println("Waiting for calls")
        <-session.Done()
    }
    ```

    Run it with `go run ./upload_callee`.

=== "Python"

    === "Async"

        ```python title="upload_callee.py"
        import asyncio

        from xconn import AsyncClient, Invocation, Result


        # Runs once for each chunk.
        async def upload(invocation: Invocation) -> Result | None:
            await invocation.send_progress(f"Received {invocation.arg_str(0)}")

            if invocation.details.get("progress"):
                return None  # More chunks are coming.

            return Result.create("Upload complete")


        async def main() -> None:
            disconnected = asyncio.Event()
            async with await AsyncClient().connect(
                "xconn://localhost:8080", "realm1", disconnect_callback=disconnected.set
            ) as session:
                await session.register("com.example.upload", upload)
                print("Waiting for calls")
                await disconnected.wait()


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="upload_callee.py"
        from xconn import Client, Invocation, Result


        # Runs once for each chunk.
        def upload(invocation: Invocation) -> Result | None:
            invocation.send_progress(f"Received {invocation.arg_str(0)}")

            if invocation.details.get("progress"):
                return None  # More chunks are coming.

            return Result.create("Upload complete")


        with Client().connect("xconn://localhost:8080", "realm1") as session:
            session.register("com.example.upload", upload).send()
            print("Waiting for calls")
            session.run_forever()
        ```

    Run it with `uv run upload_callee.py`.

=== "Dart"

    ```dart title="bin/upload_callee.dart"
    import "package:xconn/xconn.dart";

    // Runs once for each chunk.
    Future<Result?> upload(Invocation invocation) async {
      await invocation.sendProgress(["Received ${invocation.argString(0)}"], null);

      if (invocation.details["progress"] == true) {
        return null; // More chunks are coming.
      }

      return Result(args: ["Upload complete"]);
    }

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");
      await session.register("com.example.upload", upload);
      print("Waiting for calls");
    }
    ```

    Run it with `dart run bin/upload_callee.dart`.

=== "JavaScript"

    ```js title="upload_callee.mjs"
    import { connect, Result } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    // Runs once for each chunk.
    await session.register("com.example.upload", async (invocation) => {
        await invocation.sendProgress([`Received ${invocation.argString(0)}`]);

        if (invocation.details.progress) {
            return; // More chunks are coming.
        }

        return Result.create("Upload complete");
    });

    console.log("Waiting for calls");
    ```

    Run it with `node --import ./setup.mjs upload_callee.mjs`.

### Client

=== "Rust"

    === "Async"

        ```rust title="src/bin/upload_caller.rs"
        use xconn::client::connect_anonymous;
        use xconn::{Payload, StreamOptions};

        #[tokio::main]
        async fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;

            let options = StreamOptions {
                progressive_input: true,
                ..Default::default()
            };
            let call = session
                .call("com.example.upload")
                .arg("chunk 1")
                .stream_with(options)
                .await?;
            call.write(vec!["chunk 2".into()], Default::default())
                .await?;
            call.end(vec!["chunk 3".into()], Default::default()).await?;

            while let Some(result) = call.receive().await? {
                let label = if result.is_progress() {
                    "Progress"
                } else {
                    "Result"
                };
                println!("{label}: {}", result.arg_str_or(0, ""));
            }

            session.leave().await
        }
        ```

    === "Blocking"

        ```rust title="src/bin/upload_caller.rs"
        use xconn::sync::client::connect_anonymous;
        use xconn::{Payload, StreamOptions};

        fn main() -> Result<(), xconn::Error> {
            let session = connect_anonymous("xconn://localhost:8080", "realm1")?;

            let options = StreamOptions {
                progressive_input: true,
                ..Default::default()
            };
            let call = session.call("com.example.upload").arg("chunk 1").stream_with(options)?;
            call.write(vec!["chunk 2".into()], Default::default())?;
            call.end(vec!["chunk 3".into()], Default::default())?;

            while let Some(result) = call.receive()? {
                let label = if result.is_progress() { "Progress" } else { "Result" };
                println!("{label}: {}", result.arg_str_or(0, ""));
            }

            session.leave()
        }
        ```

    Run it with `cargo run --bin upload_caller`.

=== "Go"

    ```go title="upload_caller/main.go"
    package main

    import (
        "context"
        "errors"
        "fmt"
        "io"
        "log"

        "github.com/xconnio/xconn/bindings/go"
    )

    func main() {
        ctx := context.Background()

        session, err := xconn.ConnectAnonymous(ctx, "xconn://localhost:8080", "realm1")
        if err != nil {
            log.Fatal(err)
        }
        defer session.Close()

        call, err := session.Call("com.example.upload").Arg("chunk 1").Stream(xconn.StreamOptions{ProgressiveInput: true})
        if err != nil {
            log.Fatal(err)
        }
        defer call.Close()

        if err := call.Write(ctx, []any{"chunk 2"}, nil); err != nil {
            log.Fatal(err)
        }
        if err := call.End(ctx, []any{"chunk 3"}, nil); err != nil {
            log.Fatal(err)
        }

        for {
            result, err := call.Receive(ctx)
            if errors.Is(err, io.EOF) {
                return
            }
            if err != nil {
                log.Fatal(err)
            }

            if result.Progress() {
                fmt.Println("Progress:", result.ArgStringOr(0, ""))
            } else {
                fmt.Println("Result:", result.ArgStringOr(0, ""))
            }
        }
    }
    ```

    Run it with `go run ./upload_caller`.

=== "Python"

    === "Async"

        ```python title="upload_caller.py"
        import asyncio

        from xconn import AsyncClient


        async def main() -> None:
            async with await AsyncClient().connect("xconn://localhost:8080", "realm1") as session:
                request = session.call("com.example.upload").arg("chunk 1")
                async with await request.stream(progressive_input=True) as call:
                    await call.write("chunk 2")
                    await call.end("chunk 3")

                    async for result in call.results():
                        print("Progress:" if result.progress else "Result:", result.arg_str(0))


        asyncio.run(main())
        ```

    === "Blocking"

        ```python title="upload_caller.py"
        from xconn import Client

        with Client().connect("xconn://localhost:8080", "realm1") as session:
            with session.call("com.example.upload").arg("chunk 1").stream(progressive_input=True) as call:
                call.write("chunk 2")
                call.end("chunk 3")

                for result in call.results():
                    print("Progress:" if result.progress else "Result:", result.arg_str(0))
        ```

    Run it with `uv run upload_caller.py`.

=== "Dart"

    ```dart title="bin/upload_caller.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("xconn://localhost:8080", "realm1");

      try {
        final call = await session.call("com.example.upload").arg("chunk 1").stream(progressiveInput: true);
        await call.write(["chunk 2"]);
        await call.end(["chunk 3"]);

        await for (final result in call.results()) {
          final label = result.progress ? "Progress" : "Result";
          print("$label: ${result.argString(0)}");
        }
      } finally {
        await session.close();
      }
    }
    ```

    Run it with `dart run bin/upload_caller.dart`.

=== "JavaScript"

    ```js title="upload_caller.mjs"
    import { connect } from "@xconnio/xconn";

    const session = await connect("xconn://localhost:8080", "realm1");

    try {
        const call = await session.call("com.example.upload").arg("chunk 1").stream({ progressiveInput: true });
        await call.write(["chunk 2"]);
        await call.end(["chunk 3"]);

        for await (const result of call.results()) {
            console.log(result.progress ? "Progress:" : "Result:", result.argString(0));
        }
    } finally {
        await session.close();
    }
    ```

    Run it with `node --import ./setup.mjs upload_caller.mjs`.

The client prints:

```text
Progress: Received chunk 1
Progress: Received chunk 2
Progress: Received chunk 3
Result: Upload complete
```

If you send many chunks, receive results at the same time as you send. By default a call
holds up to 32 unread results, and fails if more arrive.

## Next steps

- [Timeouts, cancellation and buffering](streaming.md)
- [Send raw bytes such as files](byte-streams.md)
