# Result payloads

A handler returns a `Result` to the caller. Progressive calls use the same
type for intermediate and final replies. Each result exposes positional
arguments, keyword arguments, protocol details and [typed accessors](payload.md).
Where the language distinguishes an omitted collection from an empty one,
the constructor preserves that distinction.

## Handler replies

The first example in each language returns a positional greeting and a
keyword argument named `count`. The second shows an alternative constructor.
Choose one form per reply.

### Python

```python
from xconn import Result

return Result(args=["hello"], kwargs={"count": 1})
```

```python
return Result.create("hello", count=1)
```

### JavaScript and TypeScript

```js
return new Result(["hello"], { count: 1 });
```

```js
return Result.create("hello");
```

### Dart

```dart
return Result(args: ['hello'], kwargs: {'count': 1});
```

```dart
return Result.create(['hello'], {'count': 1});
```

### Go

```go
return &xconn.Result{
    Args:   []any{"hello"},
    Kwargs: map[string]any{"count": 1},
}
```

```go
return xconn.NewResult("hello")
```

### Rust

Use the alias `RpcResult` to distinguish `xconn::Result` from `std::result::Result`.

```rust
use xconn::Result as RpcResult;

RpcResult::new(
    vec!["hello".into()],
    std::collections::HashMap::from([("count".into(), 1.into())]),
)
```

```rust
RpcResult::arg("hello")
```

Rust also provides `Result::args`, `Result::kwarg`, `Result::kwargs` and `Default`.

## Received values and errors

| Language | Call result | Application errors |
| --- | --- | --- |
| Python | `Result` or awaitable `Result` | Raises `ApplicationError` |
| JavaScript and TypeScript | `Promise<Result>` | Rejects with `ApplicationError` |
| Dart | `Future<Result>` | Throws `ApplicationError` |
| Go | `*Result` | `Result.Err` holds a `*xconn.Error` for WAMP errors |
| Rust | `std::result::Result<xconn::Result, xconn::Error>` | The payload's `error` field holds a `WampError`. Transport and runtime failures return `Err`. |

In Go, use `NewResultError(uri, args...)` to return an error reply. In Rust,
use `Result::error(uri)` for a WAMP error or `Result::no_result()` to keep a
progressive invocation open without replying.

Use keyword arguments for application data. The `details` field describes
received protocol metadata. Use the [progress APIs](streaming.md) to send
intermediate replies.

A handler can return the result of a nested call directly. Go and Rust retain
the error in the result. In Python, JavaScript and Dart, awaiting the nested
call propagates application exceptions.
