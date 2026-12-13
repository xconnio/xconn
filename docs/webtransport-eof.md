# WebTransport graceful EOF dependency issue

With Quion 0.2.2 and webtrans-quion 0.6.0, a browser could receive the
complete reply and still see `writeEof()` fail with
`WebTransportError: Received STOP_SENDING`. Dropping the receiver sent
`STOP_SENDING` even after EOF. Waiting for the server's FIN acknowledgement
did not reliably prevent the error.

The current wtransport/Quinn backend does not send `STOP_SENDING` after a
complete read. Browser verification is still pending.

To reproduce the original failure, connect a browser `WebTransportConnection`
to a native raw echo server and run these operations in order.

```js
const stream = await connection.openStream();

try {
    await stream.write(new Uint8Array([0, 255, 42]));
    await stream.read();

    await stream.writeEof(); // May reject after the server reads EOF and drops its stream.
    await stream.read();
} finally {
    await stream.close();
}
```

Core's shared `transport_peer` example provides a raw echo server for this test.
A fix should cover both write-EOF-before-read and duplex response-before-write-EOF
ordering, preserve real cancellation errors, and avoid retaining completed stream
handles indefinitely. Carrying the entire upstream crate solely for a drop-path
patch is deferred until the dependency strategy is decided.

DeskConn's existing shell/file relay protocols use control records followed by
explicit stream cancellation rather than graceful writer-close. The app migration
tests exercise that cancellation path. This issue remains relevant to other Core
users relying on graceful WebTransport half-close, and is not claimed as fixed.
