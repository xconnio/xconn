# Python

XConn for Python has a blocking client and an asyncio client.

## Install

With [uv](https://docs.astral.sh/uv/):

```sh
uv init demo
cd demo
uv add xconn
```

Run programs with `uv run caller.py`.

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

[Start a service](../rpc.md#register-a-procedure) first. `AsyncClient`
has the same methods. Await each request:

```python
import asyncio

from xconn import AsyncClient


async def main() -> None:
    async with await AsyncClient().connect("ws://localhost:8080", "realm1") as session:
        result = await session.call("com.example.greet").arg("asyncio")
        print(result.arg_str(0))


asyncio.run(main())
```

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Progressive calls](../progressive-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [QUIC, WebTransport and WebRTC in Python](https://github.com/xconnio/xconn/blob/main/bindings/python/README.md#quic-connections)
