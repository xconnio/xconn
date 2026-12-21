# Service bridges

Use an RPC bridge when a procedure lives on one router and callers connect
to another. For example, a gateway can expose a single device procedure
to a dashboard without giving the dashboard a connection to the device's
router. To share registrations and subscriptions across a whole realm,
consider [cluster links](cluster.md).

```mermaid
flowchart TD
    Dashboard --> S[Source router] --> Bridge --> T[Target router] --> Device
```

The bridge registers a procedure on the source and calls it on the target.
The caller receives the device's reply or application error.

## RPC bridges

Start the [quickstart router](router.md#start) on port 8080. In a separate
terminal, start a second router using this local demo file.

```yaml title="target.yaml"
version: '1'
listen:
  websocket: 127.0.0.1:8085
realms:
  realm1:
    anonymous_role: demo
    roles:
      demo:
        - uri: com.example.echo
          match: exact
          allow: [call, register]
```

```sh
xconn serve -c target.yaml
```

In another terminal, register the echo service on the target. Stop any
earlier registration of `com.example.echo` on port 8080 first.

```sh
xconn register --url ws://127.0.0.1:8085 com.example.echo
```

In your [Go project](languages/go.md), save the bridge as `bridge/main.go`.

```go title="bridge/main.go"
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/xconnio/xconn/bindings/go"
)

func main() {
    ctx := context.Background()
    source, err := xconn.ConnectAnonymous(ctx, "xconn://127.0.0.1:8080", "realm1")
    if err != nil {
        log.Fatal(err)
    }
    defer source.Close()

    target, err := xconn.ConnectAnonymous(ctx, "ws://127.0.0.1:8085", "realm1")
    if err != nil {
        log.Fatal(err)
    }
    defer target.Close()

    bridge, err := source.Bridge(ctx, xconn.BridgeConfig{
        Target: target,
        Routes: []xconn.BridgeRoute{{Procedure: "com.example.echo"}},
    })
    if err != nil {
        log.Fatal(err)
    }
    defer bridge.Close()

    fmt.Println("Forwarding calls")
    <-source.Done()
}
```

Run `go run ./bridge`. When you see `Forwarding calls`, call the **source**
router from another terminal.

```sh
xconn call --url xconn://127.0.0.1:8080 com.example.echo hello
```

The target terminal should show the invocation and the caller should receive
`hello` in `args`. Stop the bridge with Ctrl+C. Repeating the call on port
8080 should now return `wamp.error.no_such_procedure`.

## Session ownership

Use a shared target session when all forwarded calls should use the same
identity. To give each caller its own target session, supply a factory
(`BridgeConfig.NewSession` in Go). In Rust, enable the `services` feature
and use `services::bridge::Bridge`.

The application owns the source and shared target sessions. The bridge owns
sessions created by its factory and closes them when their callers leave.
Factory mode requires caller disclosure and `wamp.session.on_leave` meta events.
Explicit `close` waits for cleanup. Dropping the bridge schedules cleanup on its
original Tokio runtime, which must remain alive for that work to complete.

The bridge forwards [streaming calls](streaming-calls.md)
and propagates cancellation. Late input cannot reopen a completed call.

With `rpc-streams` enabled, bridges also translate stream arguments/results and
own byte forwarding across session boundaries. Result streams can outlive the
final RPC reply; closing the bridge stops its transfers while leaving shared
sessions open. See [forwarding byte streams](byte-streams.md#rpc-bridges).

For reconnection, endpoint discovery, packet encryption and managed
connections, see [Rust service APIs](service-apis.md).
