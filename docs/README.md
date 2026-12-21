# XConn documentation

XConn connects services, devices and apps. A program can call a function in another
program, publish events to subscribers or transfer files. A router connects the
programs. Clients can also connect directly to an edge router over WebRTC.

**[Run a router and make your first call](router.md)** with the XConn command-line
tool. You can try it locally before installing a language library.

## Set up a project

Keep the router running and follow the setup instructions for your language.

| Language | What you'll set up |
| --- | --- |
| [Rust](languages/rust.md) | Tokio or a blocking client |
| [Go](languages/go.md) | The native SDK and Go module |
| [Python](languages/python.md) | A blocking or asyncio client with uv or pip |
| [Dart](languages/dart.md) | A Dart or Flutter project |
| [JavaScript](languages/javascript.md) | A browser or Node.js project |

Start with [RPC](rpc.md) to build a greeting service and call it. You can write
each side in a different language.

## Choose a feature

| What do you want to do? | Start here |
| --- | --- |
| Call a function by name | [RPC](rpc.md) |
| Send an event to multiple clients | [Pub/Sub](pubsub.md) |
| Receive progress or send input in chunks | [Streaming calls](streaming-calls.md) |
| Upload or download a file | [Byte streams](byte-streams.md) |
| Read past events | [Event history](event-history.md) |
| Check for a service or subscribers | [Probing](probe.md) |
| Forward calls between routers | [Service bridges](services.md) |
| Approve subscriptions per customer | [Subscription guards](subscription-guards.md) |
| Reach a service without routing calls through the hub | [Direct edge connections](direct-edge-connections.md) |

See [core concepts](concepts.md) for how these programs communicate.

## Run your own router

[Configure listeners and realms](configuration.md), [require clients to log in](authentication/README.md),
[connect multiple routers](cluster.md) or [manage them from a controller](controller.md).
If something goes wrong, [troubleshoot the router](troubleshooting.md).
