# Streams as RPC arguments and results

A byte stream occupies an ordinary positional argument. An upload can carry a
filename at index 0 and its content stream at index 1. Downloads and interactive
endpoints return streams in result arguments. WAMP selects and authorizes the
procedure; the native transport carries the bytes.

Enable Rust's optional `rpc-streams` feature together with `quic`, `webtransport`
or [yamux](transports/yamux.md). Native WebRTC uses `xconn-webrtc/rpc-streams`.
In-process sessions also support the extension. The native
FFI SDK enables RPC streams by default; Go requires an SDK built with this support.
Existing WAMP and progressive RPC APIs retain their behavior.

## Upload

```go
file, err := os.Open("report.pdf")
if err != nil {
    return err
}

result := session.Call("app.upload").
    Arg("report.pdf").
    Arg(xconn.ReadStream(file)).
    SendContext(ctx)
return result.Err
```

Register an ordinary procedure. `saveUpload` is application code responsible for
choosing the destination, enforcing access policy and copying the content.

```go
session.Register("app.upload", func(ctx context.Context, inv *xconn.Invocation) *xconn.Result {
    name, err := inv.ArgString(0)
    if err != nil {
        return xconn.NewResultError("app.invalid_argument", err.Error())
    }

    stream, err := inv.ArgStream(1)
    if err != nil {
        return xconn.NewResultError("app.invalid_argument", err.Error())
    }
    defer stream.Close()

    if err := saveUpload(ctx, name, stream); err != nil {
        return xconn.NewResultError("app.upload_failed", err.Error())
    }

    return xconn.NewResult()
}).SendContext(ctx)
```

## Download

The handler returns `xconn.NewResult(xconn.ReadStream(file))`, after opening the
file under its application policy. It transfers ownership of that file to XConn;
it must not defer closing it inside the handler.

```go
result := session.Call("app.download").Arg("report.pdf").SendContext(ctx)
if result.Err != nil {
    return result.Err
}

stream, err := result.ArgStream(0)
if err != nil {
    return err
}
defer stream.Close()

_, err = io.Copy(destination, stream)
return err
```

The RPC result becomes available before the transfer completes. Returning from
the handler does not close its result streams.

## Bidirectional endpoints

Return `xconn.NewResult(xconn.DuplexStream(endpoint))` from a procedure such as
`app.shell`. The endpoint implements `io.ReadWriteCloser`, for example a PTY or
socket. The caller obtains it with `result.ArgStream(0)` and uses ordinary reads
and writes. Stream closure closes the supplied endpoint; the application's PTY
adapter remains responsible for terminating/reaping its process. Socket sources
implementing `CloseWrite` retain half-close behavior.

## Ownership

- `ReadStream` takes an `io.ReadCloser`; `DuplexStream` takes an
  `io.ReadWriteCloser`. Their I/O must unblock when `Close` is called.
- Executing a request transfers ownership of accepted sources, including cleanup
  on RPC rejection. Returning sources in a successful reply transfers ownership
  when the runtime prepares that reply. A `StreamSource` can be transferred once.
- Plain `io.ReadCloser` arguments/results are also treated as readable sources.
  Use `DuplexStream` explicitly when both directions are needed.
- `ArgStream` uses the same positional index as `ArgString` and other helpers.
  An incoming endpoint may be opened once. Close it when finished.
- In Go, the execution context controls received result streams even after the RPC has
  returned. Input streams end with their invocation. When a handler returns
  streams, its context stays alive until those transfers close, so context-bound
  shell processes survive the final RPC reply. Consumer or transport closure
  ends those transfers and then cancels the handler context.
- An unclaimed association expires after 30 seconds. Established transfers have
  no fixed duration limit. Associations and pending streams are bounded per realm.

## Authorization and transport

The router binds references only after procedure authorization and dealer
selection. Each reference is restricted to the selected caller/callee session
pair in that realm. Knowing another call's reference does not authorize a third
session to claim it. Input associations end on invocation completion/interruption;
result associations can outlive the final result. Leaving either session revokes
its associations. Forwarding preserves transport backpressure and half-close.

WAMP carries a reserved dictionary containing `io.xconn.stream.v1` and an opaque
256-bit random reference. The transport control stream uses the otherwise invalid
RawSocket handshake `7f 00 00 00`, followed by that reference. It belongs to the first
session that joined on its connection. On QUIC and WebTransport, later sessions precede
it with `7f 00 00 01` and their big-endian 64-bit session ID, which the router accepts
only for a session that joined on that same connection. Ordinary raw streams
and valid WAMP RawSocket handshakes retain their previous classification.

## RPC bridges

The existing bridge API forwards stream arguments and results when `services`
and `rpc-streams` are enabled. Source and target sessions must both support
RPC streams. Connect them normally, then configure ordinary procedure routes:

```go
bridge, err := upstream.Bridge(ctx, xconn.BridgeConfig{
    Target: localApplicationSession,
    Routes: []xconn.BridgeRoute{{
        Procedure: "app.",
        Options: xconn.Options{"match": "prefix"},
    }},
})
```

Rust uses the existing `services::bridge::Bridge` and `BridgeRoute` APIs.
Uploads, downloads and duplex endpoints keep the same application APIs on either
side; no application-level stream relay is required.

Each bridge opens a stream on its next session, replaces the reference in the
forwarded payload, and copies opaque bytes with bounded buffers and backpressure.
References stay authorized to their session pair on each router. Bridges can be
chained across QUIC, WebTransport, Yamux, native WebRTC and in-process sessions.

Write-side EOF preserves the reverse direction until its reply drains. Input
streams end with the source invocation; result streams survive the final RPC
reply. Cancellation, session loss and bridge closure release the relevant relays.
If translation fails partway through a payload, its new relays are rolled back.

Closing the bridge stops active transfers but leaves source and shared target
sessions open. Sessions created by `BridgeConfig.NewSession` remain bridge-owned;
a caller's departure closes its target without affecting other callers. Factory
mode retains its existing caller-disclosure and session-meta requirements. See
[bridge ownership](services.md#rpc-bridges).

## Native WebRTC carrier

Native Rust and Go WebRTC sessions use the same RPC stream APIs above. Each byte
stream opens a reliable, ordered SCTP data channel with protocol
`xconn.rpc.stream.v1`; WebRTC supplies multiplexing without a Yamux layer.

Binary packets contain a zero byte followed by up to 16 KiB of data. A single
`1` byte signals write-side EOF, preserving the reverse direction. Closing a
channel before receiving EOF produces an I/O error. Unordered and partially
reliable channels are rejected. Each connection allows up to 64 stream channels,
with bounded packet queues and 64 KiB duplex buffers.

SCTP has a shared receive window: a paused stream can also stall other data
channels until its consumer resumes reading. Browser and Dart adapters do not yet
implement this RPC stream carrier.

## Current boundaries

- The stream-capable endpoints and router must use this implementation. There is
  no negotiation or compatibility promise with an older router for this extension.
- Every WAMP session on a QUIC/WebTransport connection can carry streams, including
  sessions in different realms. Sessions after the first need a router that accepts
  session IDs on streams; an older router drops their streams.
- On WebRTC, only the first authenticated WAMP session on each connection can carry
  streams. Secondary sessions retain ordinary WAMP support and reject stream offers
  explicitly.
- In Go, pass streams as top-level positional arguments or results with
  `Send` or `SendContext`. Nested streams, keyword streams and streams combined
  with progressive RPCs are unsupported.
- Plain WebSocket and RawSocket sessions cannot carry byte streams.
  Use yamux for byte streams over Unix sockets or TCP.

- Rust supplies lower-level `Session::offer_stream`, `open_stream_argument` and
  `InvocationContext::arg_stream`; fluent adapters for Rust-owned I/O are separate
  work. The Go binding adapts host-owned readers/writers to these native streams.

## Browser and Dart adapters

This example assumes the download handler returns metadata at index 0 and
the stream at index 1. Use index 0 if the handler returns only a stream.

```typescript
const result = await session.call("app.download").arg("report.pdf").send();
const stream = await result.argStream(1);

try {
    for (;;) {
        const bytes = await stream.read();
        if (bytes === undefined) break;
        // Consume bytes without buffering the complete file.
    }
} finally {
    await stream.close();
}
```

Dart uses `await result.argStream(1)` as well; `read()` returns an empty
`Uint8List` at EOF. Both adapters expose `session.offerStream()` for a duplex
upload: pass the returned `reference` as a positional argument and use its
`stream` for byte I/O while the call is pending. Close the stream when finished.
`writeEof()` closes only the sending direction.

The browser supports WebTransport and reliable ordered WebRTC data channels.
Dart delegates stream creation, authorization and I/O to the native runtime.
Plain WebSocket and RawSocket sessions reject stream operations. Every session on a
QUIC/WebTransport connection supports RPC streams; on WebRTC only the first one does.
WAMP protocol options, procedure authorization and stream-reference binding remain unchanged.
