# Byte streams

To upload a large file, pass its name as one RPC argument and its contents
as a stream in the next. The receiver can start copying bytes before the
whole file arrives. Use [streaming calls](streaming-calls.md) instead for
a sequence of messages such as progress updates.

```mermaid
sequenceDiagram
    Caller->>Router: Start upload
    Router->>Service: Forward call
    Caller->>Router: File bytes
    Router->>Service: File bytes
    Service-->>Router: Upload result
    Router-->>Caller: Upload result
```

## Choose a transport

Both ends of the call need stream support. For a local Go project, connect
both the caller and the service to `xconn://localhost:8080` on the
[starter router](router.md). It uses QUIC, or Yamux when UDP is blocked, and
both carry byte streams. Browsers use WebTransport first and can also carry byte
streams over [Yamux over WebSocket](transports/websocket.md#carry-rpc-byte-streams-over-websocket).
In JavaScript, check that `session.transport` is `"webtransport"`, `"yamux"` or `"webrtc"`.

| Task | Go sender | Go receiver |
| --- | --- | --- |
| Upload a file | Pass `xconn.ReadStream(file)` as an argument | Read from `inv.ArgStream(index)` |
| Download a file | Return `xconn.ReadStream(file)` in the result | Read from `result.ArgStream(index)` |
| Exchange data in both directions | Return `xconn.DuplexStream(endpoint)` | Read and write through `result.ArgStream(index)` |

The Go fragments use a connected `session`, a live `ctx` and a native SDK
with RPC stream support. For Rust, enable `rpc-streams` with `yamux`, `quic`,
`webtransport` or `webrtc`. In-process sessions also support streams.
See [Python](#python) and [browser and Dart adapters](#browser-and-dart-adapters) for
other clients.

## Upload

Start the [local router](router.md) and [set up Go](languages/go.md).
Save this program as `upload/main.go`. It opens two sessions, one to
register `app.upload` and another to call it. Run it only on a local test
router because the service accepts uploads from anyone who can call it.

```go title="upload/main.go"
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"

	"github.com/xconnio/xconn/bindings/go"
)

func saveUpload(_ context.Context, inv *xconn.Invocation) *xconn.Result {
	stream, err := inv.ArgStream(1)
	if err != nil {
		return xconn.NewResultError("app.invalid_argument", err.Error())
	}
	defer stream.Close()

	// Never use a caller-supplied filename as a local path.
	file, err := os.CreateTemp(".", "received-*")
	if err != nil {
		return xconn.NewResultError("app.upload_failed", err.Error())
	}
	size, copyErr := io.Copy(file, stream)
	closeErr := file.Close()
	if copyErr != nil || closeErr != nil {
		os.Remove(file.Name())
		return xconn.NewResultError("app.upload_failed")
	}
	return xconn.NewResult(file.Name(), size)
}

func connect() *xconn.Session {
	session, err := xconn.ConnectAnonymous(context.Background(), "xconn://localhost:8080", "realm1")
	if err != nil {
		log.Fatal(err)
	}
	return session
}

func main() {
	service := connect()
	defer service.Close()
	if reply := service.Register("app.upload", saveUpload).Send(); reply.Err != nil {
		log.Fatal(reply.Err)
	}

	caller := connect()
	defer caller.Close()
	file, err := os.Open("report.txt")
	if err != nil {
		log.Fatal(err)
	}
	reply := caller.Call("app.upload").Arg(file.Name()).Arg(xconn.ReadStream(file)).Send()
	if reply.Err != nil {
		log.Fatal(reply.Err)
	}
	fmt.Printf("Saved %d bytes to %s\n", reply.ArgInt64Or(1, 0), reply.ArgStringOr(0, ""))
}
```

From the project directory, create a small test file and run the program.

```sh
printf 'hello' > report.txt
go run ./upload
```

Expect `Saved 5 bytes to ./received-…`. Open the named file to check that
it contains `hello`. The caller passes the filename at index 0 and the stream
at index 1. The service chooses a fresh local filename and copies the bytes
before returning. The caller hands ownership of the open file to XConn.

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

## Python

Start the [local router](router.md) and [set up Python](languages/python.md).
This program opens two sessions, one to register an upload and a download and
another to call them. Run it only on a local test router because the service
accepts uploads from anyone who can call it.

=== "Python"

    ```python title="files.py"
    import os
    import shutil
    import tempfile

    from xconn import Client, ReadStream, Result


    def save_upload(invocation):
        # Never use a caller-supplied filename as a local path.
        with invocation.arg_stream(1) as stream, tempfile.NamedTemporaryFile(
            dir=".", prefix="received-", delete=False
        ) as file:
            shutil.copyfileobj(stream, file)
            return Result([os.path.basename(file.name), file.tell()])


    def send_report(_):
        return Result([ReadStream(open("report.txt", "rb"))])


    def connect():
        return Client().connect("xconn://localhost:8080", "realm1")


    with connect() as service, connect() as caller:
        service.register("app.upload", save_upload).send()
        service.register("app.download", send_report).send()

        file = open("report.txt", "rb")
        name, size = caller.call("app.upload").arg("report.txt").arg(ReadStream(file)).send().args
        print(f"Saved {size} bytes to {name}")

        result = caller.call("app.download").send()
        with result.arg_stream(0) as stream, open("copy.txt", "wb") as copy:
            shutil.copyfileobj(stream, copy)
        print("Downloaded copy.txt")
    ```

=== "Python (asyncio)"

    ```python title="files.py"
    import asyncio
    import os
    import tempfile

    from xconn import AsyncClient, ReadStream, Result


    async def copy(stream, file):
        async with stream:
            while data := await stream.read():
                await asyncio.to_thread(file.write, data)


    async def save_upload(invocation):
        # Never use a caller-supplied filename as a local path.
        with tempfile.NamedTemporaryFile(dir=".", prefix="received-", delete=False) as file:
            await copy(await invocation.arg_stream(1), file)
            return Result([os.path.basename(file.name), file.tell()])


    async def send_report(_):
        return Result([ReadStream(open("report.txt", "rb"))])


    async def connect():
        return await AsyncClient().connect("xconn://localhost:8080", "realm1")


    async def main():
        async with await connect() as service, await connect() as caller:
            await service.register("app.upload", save_upload)
            await service.register("app.download", send_report)

            file = open("report.txt", "rb")
            result = await caller.call("app.upload").arg("report.txt").arg(ReadStream(file))
            name, size = result.args
            print(f"Saved {size} bytes to {name}")

            result = await caller.call("app.download")
            with open("copy.txt", "wb") as file:
                await copy(await result.arg_stream(0), file)
            print("Downloaded copy.txt")


    asyncio.run(main())
    ```

Create a small test file and run the program:

```sh
printf 'hello' > report.txt
python files.py
```

Expect `Saved 5 bytes to received-…`, then `Downloaded copy.txt`.

- Pass `ReadStream(file)` as a positional argument or in the `args` of a `Result`. The object
  needs a `read(size)` method that returns `bytes`. A thread reads it while it is sent, so
  asyncio programs are not held up. XConn closes the object afterwards, also if the call
  fails, and only logs an error from closing it. A `ReadStream` can be sent once.
- An upload ends with its call: once the handler has returned, the rest of the file is not
  sent. A download continues after the call has returned.
- `arg_stream(index)` opens a received stream, once. `read(size)` waits for data and
  returns `b""` at the end. Close the stream when finished, or use `with`. A QUIC connection
  carries about 100 streams at a time, and further ones wait until others are closed. A
  returned stream that you never open counts too, for up to 30 seconds, so open and close
  streams that you do not need.
- If you cancel an asyncio `read()` or it times out, close the stream, because received data
  may be lost.
- `ReadStream` works only as a top-level positional argument or result of an ordinary call. It
  raises `TypeError` in keyword arguments, nested values, `stream()` calls and publications.
- If reading the file fails during an upload, the call raises that error, even if the handler
  also rejects the incomplete data. During a download
  the error is only logged where the file is. The receiver may see the data end in both cases,
  as it may when the sender disconnects. Send the size or a checksum if the receiver must
  recognize an incomplete file.
- Closing a stream or losing its session ends pending reads and writes. Sessions over plain
  WebSocket or RawSocket raise `RuntimeError` when they send or open a stream.

To send data in both directions, create a stream with `offer_stream()` and pass its
reference as an argument. `write_eof()` finishes sending and leaves reading open. The call
must run at the same time, so use a task, or a thread with a blocking session. This
fragment expects `app.shell` to read from and write to `invocation.arg_stream(0)`:

```python
reference, stream = await session.offer_stream()
async with stream:
    call = asyncio.create_task(session.call("app.shell").arg(reference).send())
    await stream.write(b"date\n")
    await stream.write_eof()
    while data := await stream.read():
        print(data.decode(), end="")
    await call
```

If the session uses [direct connections](direct-edge-connections.md#python), name the
procedure: `offer_stream("app.shell")` offers the stream on the path that the call would
use. Without it, the stream and its call stay on the hub connection, which fails if that
is a plain WebSocket.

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
  no fixed duration limit. The router bounds active associations per realm and
  pending streams per connection.

## Authorization and transport

The router authorizes each call and selects its callee before forwarding streams.
QUIC, WebTransport and yamux use the [multiplexed wire protocol](multiplex.md).
A positional argument such as `{"$s":5}` identifies a stream opened by the sender.
The router opens a stream toward the recipient and replaces the ID in the
invocation or result. It forwards bytes in both directions with backpressure
and independent half-close.

Finish sending before you close a stream that you write to: `shutdown()` in Rust, `CloseWrite()`
in Go, `write_eof()` in Python. Over Yamux, the receiver otherwise gets an error after the data
instead of its end. Files and readers passed as arguments or results are finished for you.
If the receiver had already finished sending on the stream, Yamux cannot report that it was cut
off, and the receiver sees a normal end. Send the size or a checksum if such a receiver must
recognize incomplete data.

All sessions on one connection share stream IDs. Use separate connections for
mutually untrusted clients. This applies even when sessions join different realms.
Ending a session revokes its associations. Unpaired input streams expire when
the invocation finishes. Result streams can outlive the final result.

## RPC bridges

The [bridge API](services.md#rpc-bridges) forwards stream arguments and results when `services`
and `rpc-streams` are enabled. Source and target sessions must both support
byte streams. Connect them normally, then configure ordinary procedure routes:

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
[bridge ownership](services.md#session-ownership).

## Native WebRTC carrier

Use reliable, ordered data channels. A paused reader can stall other
channels on the connection. See the [wire protocol](multiplex.md#native-webrtc-carrier)
for framing and channel limits.

## Compatibility and limits

- The stream-capable endpoints and router must use this implementation. There is
  no negotiation or compatibility promise with an older router for this extension.
- Every session on a stream-capable connection can carry byte streams.
- In Go, pass streams as top-level positional arguments or results with
  `Send` or `SendContext`. Nested streams, keyword streams and streams combined
  with streaming calls are unsupported.
- In Rust, use `Session::offer_stream`, `open_stream_argument` and
  `InvocationContext::arg_stream` to work with individual streams.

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
Plain WebSocket and RawSocket sessions reject stream operations.
