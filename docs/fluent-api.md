# Fluent request execution

Use `send()` to run a call, register, subscribe or publish builder in Python,
JavaScript, Dart and Rust. Go provides `Send()` and `SendContext(ctx)` on each
builder. Configuring a builder is a local operation.

Progressive RPCs use a separate terminal, `stream()`, returning an owned call. See
the [streaming API](streaming.md) for progressive input, results and cancellation.

| Language | Example |
| --- | --- |
| Python blocking | `session.call("echo").arg("hello").send()` |
| Python async | `await session.call("echo").arg("hello").send()` |
| Go | `session.Call("echo").Arg("hello").SendContext(ctx)` |
| JavaScript | `await session.call("echo").arg("hello").send()` |
| Dart | `await session.call("echo").arg("hello").send()` |
| Rust blocking | `session.call("echo").arg("hello").send()?` |
| Rust async | `session.call("echo").arg("hello").send().await?` |

Async Rust, Python, JavaScript and Dart clients can also await any of the four
builders directly. For example, use `session.call("echo").arg("hello").await?`
in Rust or `await session.call("echo").arg("hello")` in Python, JavaScript and
Dart. Both forms return the same response and use the same error and
cancellation behavior.

Rust builders are consumed when sent or awaited. JavaScript, async Python
and Dart share one execution across calls to `send()` and direct awaits.
Use a fresh call builder to open a stream if the original builder has already
started an RPC. A builder used to open a stream cannot send another request.
Create a fresh builder to retry or send again. In async Python, cancelling a
waiter also cancels the shared execution. In Go and blocking Python, each
explicit send starts a new execution.

## Payload accessor consistency

Invocation, Event and Result now share strict typed accessors and defaulting
helpers across all languages. See the [payload parsing contract](payload.md) for
names, error kinds, numeric rules and the shared cross-language test matrix.
