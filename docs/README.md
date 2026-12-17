# XConn documentation

XConn is an open-source connectivity toolkit for distributed applications. It gives
services, devices and apps remote procedure calls, publish/subscribe messaging and byte
streams, either routed through a server or directly between peers.

It has a shared core written in Rust, with APIs for Rust, Go, Python, Dart/Flutter and
JavaScript/TypeScript.

## 1. Run a router

On Linux:

```sh
sudo snap install xconn

xconn init
xconn serve
```

On another system, see [Run a router](router.md).

## 2. Set up a project

=== "Rust"

    ```sh
    cargo new demo
    cd demo
    cargo add xconn
    cargo add tokio --features macros,rt-multi-thread
    ```

    More: [Rust setup](languages/rust.md).

=== "Go"

    You need a C compiler, `pkg-config` and `curl`. Install the XConn SDK once:

    ```sh
    curl -fL https://raw.githubusercontent.com/xconnio/xconn/main/scripts/install-xconn-sdk.sh -o install-xconn-sdk.sh
    sh install-xconn-sdk.sh
    ```

    Then create a project:

    ```sh
    mkdir demo
    cd demo
    go mod init example.com/demo
    go get github.com/xconnio/xconn/bindings/go
    ```

    More: [Go setup](languages/go.md).

=== "Python"

    With [uv](https://docs.astral.sh/uv/):

    ```sh
    uv init demo
    cd demo
    uv add xconn
    ```

    More: [Python setup, including pip](languages/python.md).

=== "Dart"

    ```sh
    dart create demo
    cd demo
    dart pub add xconn
    ```

    In a Flutter app, run `flutter pub add xconn` instead.

    More: [Dart and Flutter setup](languages/dart.md).

=== "JavaScript / TypeScript"

    Install from npm. TypeScript types are included:

    ```sh
    npm install @xconnio/xconn
    ```

    Using Vite? Add [one line to its config](languages/javascript.md#use-it-in-a-browser).

    To run the examples in Node.js 24, save this file too:

    ```js title="setup.mjs"
    import { readFile } from "node:fs/promises";

    import { initializeWasm } from "@xconnio/xconn";

    const wasm = new URL("./wasm/xconn_browser_bg.wasm", import.meta.resolve("@xconnio/xconn"));
    await initializeWasm(await readFile(wasm));
    ```

    More: [browser and Node.js setup](languages/javascript.md).

## 3. Try the examples

Each example is a complete program you can copy and run:

- [RPC](rpc.md): call a procedure in another program
- [Pub/Sub](pubsub.md): send events to every subscriber
- [Progressive calls](progressive-calls.md): get progress, or send input in chunks
- [Serializers](serializers.md): choose how messages are encoded

## Go further

- [Choose a transport](transports/README.md)
- [Make clients log in](authentication/README.md)
- [Send files and other byte streams](rpc-streams.md)
- [Decide who may subscribe to a topic](subscription-guards.md)
- [Read past events](event-history.md)
- [Connect two peers directly](peer-connections.md)
