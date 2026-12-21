# Streaming call reference

Options, cancellation and limits for streaming calls in every language. For complete programs
to copy, start with the [streaming call examples](streaming-calls.md).

WAMP calls these progressive calls, so the option names start with `progressive`. They carry
ordinary messages. To send raw bytes such as files, use [byte streams](byte-streams.md).

## Start a call

Use `stream()` instead of `send()`. It returns a call that you read results from. By default,
you send one input and can receive several results.

| Language | Several results (default) | Several inputs and results |
| --- | --- | --- |
| Rust | `.stream()` | `.stream_with(StreamOptions { progressive_input: true, ..Default::default() })` |
| Go | `.Stream()` | `.Stream(xconn.StreamOptions{ProgressiveInput: true})` |
| Python | `.stream()` | `.stream(progressive_input=True)` |
| Dart | `.stream()` | `.stream(progressiveInput: true)` |
| JavaScript | `.stream()` | `.stream({ progressiveInput: true })` |

To send several inputs but receive only the final result, also turn off progressive results:

| Language | Option |
| --- | --- |
| Rust | `progressive_results: false` |
| Go | `Results: xconn.ResultsFinalOnly` |
| Python | `progressive_results=False` |
| Dart | `progressiveResults: false` |
| JavaScript | `progressiveResults: false` |

In Rust, these options override conflicting `progress` and `receive_progress` request options.

## Send input

The arguments you start the call with are the first input. After that:

- `write` sends another input.
- `end` sends the last one, which may be empty.

Results can keep arriving after `end`. The service may also finish early, and then further
writes fail.

## Receive results

`receive` returns each intermediate result, then one final result. After that it returns `None`
in Rust and Python, `null` in Dart and JavaScript, and `io.EOF` in Go. Only one `receive` can
wait at a time, but you can send input while it waits.

An application error from the service keeps its URI and arguments. See
[received values and errors](results.md#received-values-and-errors).

## Handle a streaming call

The service's handler runs once for each input:

- Send an intermediate result with `send_progress` in Rust and Python, `SendProgress` in Go, or
  `sendProgress` in Dart and JavaScript.
- The invocation's `progress` detail is true while more inputs are coming. Finish those runs
  without a result.
- For the last input, return a normal result. This completes the call.

To finish a run without a result:

| Language | Return |
| --- | --- |
| Rust | `Result::no_result()` |
| Go | `xconn.NewResultError(xconn.ErrNoResult)` |
| Python | `None` |
| Dart | `null` |
| JavaScript | Nothing (`return;`) |

## Cancel a call

Call `cancel()` to stop early. The router tells the service to stop, and the caller doesn't
wait for it. Cancelling more than once is safe.

Release a call that you stop reading before its final result:

| Language | How |
| --- | --- |
| Rust | Drop the last handle to the call |
| Go | `defer call.Close()` |
| Python | Use the call in a `with` or `async with` block |
| Dart | `await call.close()` |
| JavaScript | `await call.close()` |

In a Rust service, `InvocationContext::cancelled()` returns when the call is cancelled or
finished, or when the session ends.

## Limits

**Timeout.** Rust, Python and Dart have a `timeout` option that covers the whole call, including
the wait after the last input. There's none by default. In Go, pass a context with a deadline to
`StreamContext`. In JavaScript, call `.timeout(milliseconds)` before `.stream()`.

**Buffer.** A call holds up to 32 results that you haven't read yet. If more arrive, the call
fails and is cancelled, so no result is lost silently. Read results while you send many inputs,
or raise the limit, up to 65536:

| Language | Option |
| --- | --- |
| Rust | `buffer_size` |
| Go | `BufferSize` |
| Python | `buffer_size` |
| Dart | `bufferSize` |
| JavaScript | `bufferSize` |

## Call IDs

You only need this if you write your own WAMP client. Once a caller has sent several inputs in
one call, each new call ID in that session must be higher than the last. Later inputs reuse
their call's ID, and the router ignores inputs that arrive after the call has finished. A
session that runs out of call IDs has to reconnect.
