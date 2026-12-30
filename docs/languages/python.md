# Python

XConn for Python has a blocking client and an asyncio client.

## Install

With [uv](https://docs.astral.sh/uv/):

```sh
uv init demo
cd demo
uv add xconn
```

Run the [RPC caller](../rpc.md#call-it) with `uv run caller.py` after saving it.

Or use pip in a virtual environment, and run programs with `python caller.py`:

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install xconn
```

On Debian and Ubuntu, install the `python3-venv` package first.

You need Python 3.10 or newer. Prebuilt wheels cover Linux x86-64 and ARM64
(glibc 2.28 or newer) and Apple Silicon macOS. On other systems, pip builds from source,
which needs a [Rust toolchain](https://rustup.rs/).

## Use asyncio

The same installation includes both clients. Choose **Python → Blocking**
in the [RPC walkthrough](../rpc.md) for a script using `Client` and `.send()`.
Choose **Python → Async** for an asyncio application using `AsyncClient`.
Await each request and use `async with` to close the session on exit.

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Streaming calls](../streaming-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [Create an embedded router in Python](https://github.com/xconnio/xconn/blob/main/bindings/python/README.md#embedded-router)
- [Serve QUIC and WebTransport clients from a Python router](https://github.com/xconnio/xconn/blob/main/bindings/python/README.md#accept-quic-and-webtransport-clients)
- [Restrict who can use a Python router](https://github.com/xconnio/xconn/blob/main/bindings/python/README.md#restrict-access)
- [QUIC, WebTransport and WebRTC in Python](https://github.com/xconnio/xconn/blob/main/bindings/python/README.md#quic-connections)
