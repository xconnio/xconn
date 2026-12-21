# Serializers

A serializer turns your arguments and results into bytes for the network. XConn uses
MessagePack unless you choose another, and most programs never need to change it.

| Serializer | Format | Use it when |
| --- | --- | --- |
| MessagePack | Binary | You have no special needs. This is the default. |
| CBOR | Binary | You work with other systems that use CBOR. |
| JSON | Text | You want to read messages while debugging, or a router only accepts JSON. |

## Choose a serializer

[Run a router and set up a project](README.md). Stop the quickstart echo
service if it is running. This program registers `com.example.echo` itself,
then calls it with each serializer in turn.

=== "Rust"

    This example also needs the `wampproto` crate. Add it with `cargo add wampproto`.

    ```rust title="src/bin/serializers.rs"
    use wampproto::authenticators::anonymous::AnonymousAuthenticator;
    use xconn::client::connect_anonymous;
    use xconn::types::{Invocation, Result as RpcResult};
    use xconn::{Client, Codec, Payload};

    async fn echo(invocation: Invocation) -> RpcResult {
        RpcResult::new(invocation.args, invocation.kwargs)
    }

    #[tokio::main]
    async fn main() -> Result<(), xconn::Error> {
        let service = connect_anonymous("xconn://localhost:8080", "realm1").await?;
        service.register("com.example.echo", echo).await?;

        for (name, codec) in [
            ("MessagePack", Codec::MsgPack),
            ("CBOR", Codec::Cbor),
            ("JSON", Codec::Json),
        ] {
            let authenticator = AnonymousAuthenticator::new("", Default::default());
            let client = Client::new(Box::new(codec), Box::new(authenticator));
            let session = client.connect("xconn://localhost:8080", "realm1").await?;

            let result = session
                .call("com.example.echo")
                .arg(format!("hello from {name}"))
                .await?;
            println!("{}", result.arg_str_or(0, ""));

            session.leave().await?;
        }

        service.leave().await
    }
    ```

    Run it with `cargo run --bin serializers`.

=== "Go"

    ```go title="serializers/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func echo(_ context.Context, invocation *xconn.Invocation) *xconn.Result {
    	return xconn.NewResult(invocation.Args()...)
    }

    func callWith(ctx context.Context, name string, serializer xconn.SerializerSpec) {
    	client := &xconn.Client{SerializerSpec: serializer}

    	session, err := client.Connect(ctx, "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	result := session.Call("com.example.echo").Arg("hello from " + name).Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }

    func main() {
    	ctx := context.Background()

    	service, err := xconn.ConnectAnonymous(ctx, "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer service.Close()

    	if response := service.Register("com.example.echo", echo).Send(); response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	callWith(ctx, "MessagePack", xconn.MsgPackSerializerSpec)
    	callWith(ctx, "CBOR", xconn.CBORSerializerSpec)
    	callWith(ctx, "JSON", xconn.JSONSerializerSpec)
    }
    ```

    Run it with `go run ./serializers`.

=== "Python"

    ```python title="serializers.py"
    from xconn import CBORSerializer, Client, Invocation, JSONSerializer, MsgPackSerializer, Result


    def echo(invocation: Invocation) -> Result:
        return Result.create(invocation.arg_str(0))


    with Client().connect("xconn://localhost:8080", "realm1") as service:
        service.register("com.example.echo", echo).send()

        for name, serializer in [
            ("MessagePack", MsgPackSerializer()),
            ("CBOR", CBORSerializer()),
            ("JSON", JSONSerializer()),
        ]:
            with Client(serializer=serializer).connect("xconn://localhost:8080", "realm1") as session:
                result = session.call("com.example.echo").arg(f"hello from {name}").send()
                print(result.arg_str(0))
    ```

    Run it with `uv run serializers.py`.

=== "Dart"

    ```dart title="bin/serializers.dart"
    import "package:xconn/xconn.dart";

    Future<Result> echo(Invocation invocation) async {
      return Result(args: invocation.args);
    }

    Future<void> main() async {
      final service = await connectAnonymous("xconn://localhost:8080", "realm1");

      try {
        await service.register("com.example.echo", echo);

        final serializers = {"MessagePack": MsgPackSerializer(), "CBOR": CBORSerializer(), "JSON": JSONSerializer()};

        for (final MapEntry(key: name, value: serializer) in serializers.entries) {
          final client = Client(config: ClientConfig(serializer: serializer));
          final session = await client.connect("xconn://localhost:8080", "realm1");

          try {
            final result = await session.call("com.example.echo").arg("hello from $name");
            print(result.argString(0));
          } finally {
            await session.close();
          }
        }
      } finally {
        await service.close();
      }
    }
    ```

    Run it with `dart run bin/serializers.dart`.

=== "JavaScript"

    ```js title="serializers.mjs"
    import { CBORSerializer, connect, JSONSerializer, MsgPackSerializer, Result } from "@xconnio/xconn";

    const service = await connect("xconn://localhost:8080", "realm1");

    try {
        await service.register("com.example.echo", (invocation) => Result.create(...invocation.args));

        const serializers = {
            MessagePack: new MsgPackSerializer(),
            CBOR: new CBORSerializer(),
            JSON: new JSONSerializer(),
        };

        for (const [name, serializer] of Object.entries(serializers)) {
            const session = await connect("xconn://localhost:8080", "realm1", { serializer });

            try {
                const result = await session.call("com.example.echo").arg(`hello from ${name}`);
                console.log(result.argString(0));
            } finally {
                await session.close();
            }
        }
    } finally {
        await service.close();
    }
    ```

    Run it with `node --import ./setup.mjs serializers.mjs`.

It prints:

```text
hello from MessagePack
hello from CBOR
hello from JSON
```

## Details

**Programs can use different serializers.** Each connection has its own, and the router
converts between them. In the example, the service always uses MessagePack.

**The router must accept it.** The client asks for its serializer when it connects. The XConn
router accepts all three by default. To allow fewer, list them in `xconn.yaml`:

```yaml
listen:
  websocket:
    address: 127.0.0.1:8080
    serializers: [json, cbor]
```

A client that asks for any other serializer can't connect.

**Bytes work with all three.** MessagePack and CBOR send them as they are. JSON has no type
for bytes, so XConn sends them as base64 text, which is about a third larger. See
[binary values in JSON](payload.md#binary-values-in-json).
