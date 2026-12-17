# Go

The Go module uses cgo to call the shared Rust library, so you install a native SDK once
before building.

## Install

You need Go, a C compiler, `pkg-config` and `curl`. Install the SDK once:

```sh
curl -fL https://raw.githubusercontent.com/xconnio/xconn/main/scripts/install-xconn-sdk.sh -o install-xconn-sdk.sh
sh install-xconn-sdk.sh
```

Then create a project:

```sh
mkdir demo
cd demo
go mod init example.com/demo
go get github.com/xconnio/xconn/bindings/go
```

This works on Linux (x86-64 and ARM64) and Apple Silicon Macs. For Windows or other
setups, see [native SDK installation](../native-install.md).

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Progressive calls](../progressive-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [Embed a router in a Go program](https://github.com/xconnio/xconn/blob/main/bindings/go/README.md#embedded-router)
- [QUIC, WebTransport and WebRTC in Go](https://github.com/xconnio/xconn/blob/main/bindings/go/README.md#webrtc)
