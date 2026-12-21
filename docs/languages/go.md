# Go

The Go module uses cgo to call the native XConn library. Install the SDK before building.

## Install

Use Go 1.26 or newer, a C compiler, `pkg-config`, `curl` and `tar`.
On Linux (x86-64 or ARM64 with glibc 2.28+) or Apple Silicon macOS 12+,
install the SDK once. For Windows or a custom location, follow the
[native SDK instructions](../native-install.md#manual-sdk-installation).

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

If the build cannot find XConn, run `pkg-config --modversion xconn` to
check which [native SDK](../native-install.md) your compiler sees.

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Streaming calls](../streaming-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [Embed a router in a Go program](https://github.com/xconnio/xconn/blob/main/bindings/go/README.md#embedded-router)
- [QUIC, WebTransport and WebRTC in Go](https://github.com/xconnio/xconn/blob/main/bindings/go/README.md#webrtc)
