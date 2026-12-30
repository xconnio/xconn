# Dart

The same package works in Dart programs and in Flutter apps on mobile and desktop. For
Flutter Web, use the [JavaScript package](javascript.md).

## Install

```sh
dart create demo
cd demo
dart pub add xconn
```

In an existing Flutter app, use this command instead.

```sh
flutter pub add xconn
```

You need Dart 3.10 or newer. The first build downloads the native library from GitHub and
checks it, so it needs network access. You don't need a Rust toolchain.

Supported platforms:

- Android ARM64, API 24 or newer
- iOS 13 or newer, on ARM64 devices and Apple Silicon simulators
- Linux x86-64 and ARM64
- macOS on Apple Silicon

Windows and Intel Macs aren't supported yet.

## Good to know

- Close each session when you finish with it. A program keeps running while one is open.
- On an Android emulator, `localhost` is the emulator itself. Use `ws://10.0.2.2:8080` to
  reach a router on your computer.
- To ship a command-line program, use `dart build cli`, which bundles the native library.
  `dart compile exe` doesn't.

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Streaming calls](../streaming-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [Create an embedded router in Dart](https://github.com/xconnio/xconn/blob/main/bindings/dart/README.md#embedded-router)
- [Restrict who can use a Dart router](https://github.com/xconnio/xconn/blob/main/bindings/dart/README.md#restrict-access)
- [Encrypt connections to a Dart router](https://github.com/xconnio/xconn/blob/main/bindings/dart/README.md#encrypt-connections)
- [QUIC, WebTransport and WebRTC in Dart](https://github.com/xconnio/xconn/blob/main/bindings/dart/README.md#quic)
