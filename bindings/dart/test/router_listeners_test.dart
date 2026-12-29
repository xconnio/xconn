import "dart:async";
import "dart:convert";
import "dart:io";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

const _schemes = {"websocket": "ws", "rawsocket": "rs", "yamux": "yamux"};

Future<Session> _connect(RouterListener listener, String transport) =>
    Client().connect("${_schemes[transport]}://${listener.address}", "realm");

int _port(RouterListener listener) => int.parse(listener.address.split(":").last);

Future<void> _bind(int port) async => (await ServerSocket.bind(InternetAddress.loopbackIPv4, port)).close();

Future<Result> _echo(Invocation invocation) async => Result(args: invocation.args);

void main() {
  late Router router;

  setUp(() async {
    router = Router();
    await router.addRealm("realm");
  });
  tearDown(() => router.close());

  test("clients on different listeners share a realm", () async {
    final sessions = <String, Session>{};
    final events = StreamController<(String, Object?)>();
    addTearDown(events.close);
    final received = StreamIterator(events.stream);
    addTearDown(received.cancel);
    for (final transport in _schemes.keys) {
      final session = sessions[transport] = await _connect(await router.listen("127.0.0.1:0", transport), transport);
      addTearDown(session.close);
      await session.register("echo.$transport", _echo).send();
      await session.subscribe("events", (event) => events.add((transport, event.args.single))).send();
    }

    for (final MapEntry(key: transport, value: session) in sessions.entries) {
      for (final callee in _schemes.keys) {
        expect((await session.call("echo.$callee").arg(transport).send()).args, [transport]);
      }
      await session.publish("events").arg(transport).option("acknowledge", true).send();
      final others = {
        for (final name in _schemes.keys)
          if (name != transport) (name, transport),
      };
      final delivered = <(String, Object?)>{};
      while (delivered.length < others.length) {
        await received.moveNext().timeout(const Duration(seconds: 5));
        delivered.add(received.current);
      }
      expect(delivered, others);
    }
  });

  test("closing a listener leaves the others serving", () async {
    final closed = await router.listen("127.0.0.1:0");
    final other = await router.listen("127.0.0.1:0", "rawsocket");
    final dropped = await _connect(closed, "websocket");
    addTearDown(dropped.close);
    final existing = await _connect(other, "rawsocket");
    addTearDown(existing.close);
    await existing.register("echo", _echo).send();
    expect((await dropped.call("echo").arg(1).send()).args, [1]);
    await closed.close();
    await closed.close();

    await expectLater(dropped.call("echo").arg(1).send(), throwsA(anything));
    await expectLater(Socket.connect(InternetAddress.loopbackIPv4, _port(closed)), throwsA(isA<SocketException>()));
    final added = await _connect(other, "rawsocket");
    addTearDown(added.close);
    expect((await added.call("echo").arg(1).send()).args, [1]);
  });

  for (final transport in _schemes.keys) {
    test("every close waits for the $transport port", () async {
      for (var attempt = 0; attempt < 20; attempt++) {
        final router = Router();
        final first = await router.listen("127.0.0.1:0", transport);
        final second = await router.listen("127.0.0.1:0", transport);
        first.close().ignore();
        await first.close();
        await _bind(_port(first));
        router.close().ignore();
        await router.close();
        await _bind(_port(second));
        await second.close();
      }
    });
  }

  test("a failed listen leaves the router usable", () async {
    final taken = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final address = "127.0.0.1:${taken.port}";
    await expectLater(router.listen(address), throwsA(isA<ProtocolError>()));
    await taken.close();
    expect((await router.listen(address)).address, address);
    await expectLater(router.listen("127.0.0.1:0", "unknown"), throwsA(isA<ProtocolError>()));

    await router.close();
    await expectLater(router.listen("127.0.0.1:0"), throwsStateError);
  });

  test("closing the router while a listener starts rejects the listener", () async {
    final starting = expectLater(router.listen("127.0.0.1:0"), throwsA(anyOf(isA<StateError>(), isA<ProtocolError>())));
    await router.close();
    await starting;
  });

  test("closing the router waits for a listener that is still starting", () async {
    final free = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final port = free.port;
    await free.close();

    final starting = expectLater(router.listen("127.0.0.1:$port"), throwsStateError);
    // Hold the isolate so that the port is bound before Dart learns about the listener.
    sleep(const Duration(milliseconds: 200));
    await router.close();
    // Check without yielding, or the pending listen could free the port in the meantime.
    expect(() => RawSynchronousSocket.connectSync(InternetAddress.loopbackIPv4, port), throwsA(isA<SocketException>()));
    await _bind(port);
    await starting;
  });

  final binary = Platform.environment["XCONN_REFERENCE_GO_BIN"];
  for (final transport in ["websocket", "rawsocket"]) {
    test("the original Go client works over $transport", () async {
      final listener = await router.listen("127.0.0.1:0", transport);
      final callee = await _connect(listener, transport);
      addTearDown(callee.close);
      await callee.register("rust.echo", _echo).send();
      final result = await Process.run(binary!, ["client", "${_schemes[transport]}://${listener.address}"]);
      expect(result.exitCode, 0, reason: result.stderr as String);
      expect((result.stdout as String).trim(), "ok");
    }, skip: binary == null ? "Set XCONN_REFERENCE_GO_BIN" : false);
  }

  test("a client that shares no code with XConn can use RPC and pub/sub", () async {
    final listener = await router.listen("127.0.0.1:0");
    final session = await _connect(listener, "websocket");
    addTearDown(session.close);
    final published = Completer<Event>();
    await session.register("echo", _echo).send();
    await session.subscribe("to-session", published.complete).send();

    final socket = await WebSocket.connect("ws://${listener.address}", protocols: ["wamp.2.json"]);
    addTearDown(socket.close);
    final messages = StreamIterator(socket);
    void send(List<Object?> message) => socket.add(jsonEncode(message));
    Future<List<Object?>> receive() async {
      expect(await messages.moveNext().timeout(const Duration(seconds: 5)), isTrue);
      return (jsonDecode(messages.current as String) as List).cast();
    }

    send([
      1,
      "realm",
      {
        "roles": {"caller": <String, Object?>{}, "publisher": <String, Object?>{}, "subscriber": <String, Object?>{}},
      },
    ]);
    expect((await receive()).first, 2);
    send([
      48,
      1,
      <String, Object?>{},
      "echo",
      ["hello"],
    ]);
    final result = await receive();
    expect(result.take(2), [50, 1]);
    expect(result[3], ["hello"]);
    send([
      16,
      2,
      <String, Object?>{},
      "to-session",
      ["from socket"],
    ]);
    expect((await published.future.timeout(const Duration(seconds: 5))).args, ["from socket"]);
    send([32, 3, <String, Object?>{}, "to-socket"]);
    final subscribed = await receive();
    expect(subscribed.take(2), [33, 3]);
    await session.publish("to-socket").arg("from session").send();
    final event = await receive();
    expect(event.take(2), [36, subscribed[2]]);
    expect(event[4], ["from session"]);
  });
}
