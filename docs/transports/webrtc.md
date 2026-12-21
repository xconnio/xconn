# WebRTC

WebRTC lets a client connect directly to an edge router. First, they exchange
connection details through a shared hub router. This step is called signaling.
Once connected, the client sends calls over the encrypted WebRTC connection.

This guide sets up the connection manually. For automatic switching between
hub and direct routes, see [Direct edge connections](../direct-edge-connections.md).

Before you start, [run a router and set up a project](../README.md).

## Accept connections

The service needs an embedded router for its direct clients. This example uses Go.
Rust services can run `cargo add xconn --features webrtc` and use `xconn::webrtc`.
See the [RTC patch instructions](https://github.com/xconnio/xconn/blob/main/docs/rtc-patch.md)
to avoid a delay during connection setup.

Start this first:

=== "Go"

    ```go title="webrtc_service/main.go"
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

    // newRouter creates the router that WebRTC clients connect to.
    func newRouter() (*xconn.Router, error) {
    	router, err := xconn.NewRouter(nil)
    	if err != nil {
    		return nil, err
    	}

    	// WebRTC clients may only call procedures.
    	permissions := []xconn.Permission{{URI: "com.example.", MatchPolicy: "prefix", AllowCall: true}}
    	config := &xconn.RealmConfig{Roles: []xconn.RealmRole{{Name: "anonymous", Permissions: permissions}}}

    	return router, router.AddRealm("realm1", config)
    }

    func main() {
    	ctx := context.Background()

    	router, err := newRouter()
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer router.Close()

    	local, err := xconn.ConnectInMemory(router, "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer local.Close()

    	if response := local.Register("com.example.greet", greet).Send(); response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	// The shared router only carries the messages that set up each connection.
    	signaling, err := xconn.ConnectAnonymous(ctx, "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer signaling.Close()

    	provider := xconn.NewWebRTCHandler()
    	err = provider.SetupContext(ctx, &xconn.WebRTCProviderConfig{
    		Session:                     signaling,
    		Router:                      router,
    		ProcedureHandleOffer:        "com.example.webrtc.offer",
    		TopicHandleRemoteCandidates: "com.example.webrtc.to_service",
    		TopicPublishLocalCandidate:  "com.example.webrtc.to_client",
    	})
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer provider.Close()

    	fmt.Println("Waiting for WebRTC clients")
    	<-signaling.Done()
    }
    ```

    Run it with `go run ./webrtc_service`.

## Connect

Clients can use Go, Python, Dart or a browser. This prints `Hello, WebRTC!`:

=== "Go"

    ```go title="webrtc/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	ctx := context.Background()

    	signaling, err := xconn.ConnectAnonymous(ctx, "xconn://localhost:8080", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer signaling.Close()

    	session, err := xconn.ConnectWebRTCContext(ctx, &xconn.WebRTCClientConfig{
    		Session:                  signaling,
    		Realm:                    "realm1",
    		ProcedureWebRTCOffer:     "com.example.webrtc.offer",
    		TopicAnswererOnCandidate: "com.example.webrtc.to_service",
    		TopicOffererOnCandidate:  "com.example.webrtc.to_client",
    	})
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Connection().Close()
    	defer session.Close()

    	result := session.Call("com.example.greet").Arg("WebRTC").Send()
    	if result.Err != nil {
    		log.Fatal(result.Err)
    	}

    	fmt.Println(result.ArgStringOr(0, ""))
    }
    ```

    Run it with `go run ./webrtc`.

=== "Python"

    ```python title="webrtc.py"
    from xconn import Client
    from xconn.webrtc import WebRTCOptions, connect

    options = WebRTCOptions(
        offer_procedure="com.example.webrtc.offer",
        remote_candidates_topic="com.example.webrtc.to_client",
        local_candidates_topic="com.example.webrtc.to_service",
    )

    with Client().connect("xconn://localhost:8080", "realm1") as signaling:
        session = connect(signaling, "realm1", options)

        with session.connection:
            result = session.call("com.example.greet").arg("WebRTC").send()
            print(result.arg_str(0))
            session.close()
    ```

    Run it with `uv run webrtc.py`.

=== "Dart"

    ```dart title="bin/webrtc.dart"
    import "package:xconn/webrtc.dart";
    import "package:xconn/xconn.dart";

    const options = WebRTCOptions(
      offerProcedure: "com.example.webrtc.offer",
      remoteCandidatesTopic: "com.example.webrtc.to_client",
      localCandidatesTopic: "com.example.webrtc.to_service",
    );

    Future<void> main() async {
      final signaling = await connectAnonymous("xconn://localhost:8080", "realm1");

      try {
        final session = await WebRTCConnection.connect(signaling, "realm1", options);

        try {
          final result = await session.call("com.example.greet").arg("WebRTC");
          print(result.argString(0));
        } finally {
          await session.close();
          await session.connection.close();
        }
      } finally {
        await signaling.close();
      }
    }
    ```

    Run it with `dart run bin/webrtc.dart`.

=== "JavaScript"

    ```js title="webrtc.mjs"
    import { connect, WebRTCConnection } from "@xconnio/xconn";

    const signaling = await connect("xconn://localhost:8080", "realm1");

    try {
        const session = await WebRTCConnection.connect(signaling, "realm1", {
            offerProcedure: "com.example.webrtc.offer",
            remoteCandidatesTopic: "com.example.webrtc.to_client",
            localCandidatesTopic: "com.example.webrtc.to_service",
        });

        try {
            const result = await session.call("com.example.greet").arg("WebRTC");
            console.log(result.argString(0));
        } finally {
            await session.close();
            await session.connection.close();
        }
    } finally {
        await signaling.close();
    }
    ```

    Use the [browser setup](../languages/javascript.md#use-it-in-a-browser) and replace the caller script with
    `<script type="module" src="webrtc.mjs"></script>`. The result appears in the browser console.

## Connect across networks

On one machine or local network, the examples work as they are. Across the internet, both sides
usually need a STUN server to find their public address. Some networks block direct connections,
and then you also need a TURN server to relay the traffic.

Set them on both sides: `ICEServers` in Go, `ice_servers` in Python and `iceServers` in Dart and
JavaScript. Run `xconn doctor` to check whether your network allows direct connections.
