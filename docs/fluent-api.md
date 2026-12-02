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

Python async and Dart also support directly awaiting a builder.

## Payload accessor consistency

Invocation, Event and Result now share strict typed accessors and defaulting
helpers across all languages. See the [payload parsing contract](payload.md) for
names, error kinds, numeric rules and the shared cross-language test matrix.
