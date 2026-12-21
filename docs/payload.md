# Reading payloads

Invocation, Event and Result expose the same strict typed accessors for positional
and keyword arguments in each language. Use a strict accessor for required values
and a defaulting accessor when a fallback is appropriate.

| Type | Python suffix | JS suffix | Dart suffix | Go suffix | Rust suffix |
| --- | --- | --- | --- | --- | --- |
| String | `str` | `String` | `String` | `String` | `str` |
| Boolean | `bool` | `Bool` | `Bool` | `Bool` | `bool` |
| Signed 64-bit integer | `int` | `Int64` | `Int` | `Int64` | `int` |
| Unsigned 64-bit integer | `uint` | `UInt64` | `UInt` | `UInt64` | `uint` |
| Float64 | `float` | `Float64` | `Float` | `Float64` | `float` |
| Bytes | `bytes` | `Bytes` | `Bytes` | `Bytes` | `bytes` |
| List | `list` | `List` | `List` | `List` | `list` |
| String-keyed dictionary | `dict` | `Dict` | `Map` | `Dict` | `dict` |

Use `arg` to read a positional argument and `kwarg` to read a keyword argument.
The examples read the first argument as a string and use zero as the default
for `count`.

```python
name = invocation.arg_str(0)
count = event.kwarg_int_or("count", 0)
```

```js
const name = invocation.argString(0);
const count = event.kwargInt64Or("count", 0n);
```

```dart
final name = invocation.argString(0);
final count = event.kwargIntOr('count', 0);
```

```go
name, err := invocation.ArgString(0)
count := event.KwargInt64Or("count", 0)
```

```rust
use xconn::Payload;

let name = invocation.arg_str(0)?;
let count = event.kwarg_int_or("count", 0);
```

## Binary values in JSON

WAMP encodes binary values in JSON as a NUL character followed by base64 data.
For example, the bytes `[0, 1, 2, 255]` travel as `"\u0000AAEC/w=="`.
This lets JSON and CBOR clients exchange bytes in either direction.

The NUL prefix is reserved. A JSON string with this prefix and valid base64
decodes to bytes. Other strings that start with NUL remain strings.

## Conversion rules

- Strings and booleans require the corresponding type. There is no implicit
  stringification, truthiness conversion or numeric-string parsing.
- Integer accessors enforce signed/unsigned 64-bit bounds. Floating-point inputs
  must be finite, whole numbers within +/- (2^53 - 1). They are never truncated.
  Use actual integer payloads for larger values: Python int, Go integer types,
  Rust Int/UInt, Dart int/BigInt and JS BigInt.
- JS integer accessors always return BigInt. Dart unsigned accessors return
  BigInt; signed accessors return int. Other languages use native 64-bit integer
  types, or range-checked Python int.
- Float accessors accept numeric values except booleans, and reject non-finite
  values. Converting a large integer to float may round, as with a normal float64
  conversion; use an integer accessor when exactness matters.
- Bytes require a byte buffer (not a string or an ordinary integer list). List
  accessors exclude byte buffers. Dictionaries must have string keys.
- A strict typed accessor reports `missing`, `null`, `type` or `range`. Python,
  JS and Dart expose PayloadError with a `kind` field; Go returns *PayloadError
  with Kind; Rust returns PayloadError::{Missing, Null, Type, Range}.
- Every typed accessor has an `Or`/`_or` counterpart. It returns the supplied
  fallback when the strict accessor fails. Empty strings/containers, false and
  zero remain valid values rather than triggering defaults.

Raw strict lookup is `require_arg` / `requireArg` in Python/JS/Dart, `arg` / `kwarg`
returning Result in Rust, and List.Get / Dict.Get in Go. It preserves explicit null.
Existing optional raw lookup helpers remain available where already provided.
Host struct/dataclass decoding and generic Dart argAt/kwargAt remain convenience
APIs outside this typed conversion contract.

For example, asking for an integer from `"42"` reports a type error. Send
the number `42` if the receiver expects an integer.
