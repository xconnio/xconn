import "dart:async";
import "dart:convert";
import "dart:io";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

void main() {
  test("cancelling a pooled TLS dial releases the socket", () async {
    final listener = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(listener.close);
    final pool = TransportPool();
    addTearDown(pool.close);
    final attempt = Client(
      transportPool: pool,
    ).connect("yamuxs://127.0.0.1:${listener.port}", "realm").timeout(const Duration(milliseconds: 300));
    final timeout = expectLater(attempt, throwsA(isA<TimeoutException>()));
    final socket = await listener.first;
    addTearDown(socket.destroy);
    await timeout;
    await socket.drain<void>().timeout(const Duration(seconds: 3));
  });

  test("a direct connect timeout releases a late successful connection", () async {
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(() => server.close(force: true));
    final accepted = Completer<WebSocket>();
    final hello = Completer<void>();
    final disconnected = Completer<void>();
    server.listen((request) async {
      final socket = await WebSocketTransformer.upgrade(request, protocolSelector: (offered) => offered.first);
      accepted.complete(socket);
      socket.listen((_) {
        if (!hello.isCompleted) {
          hello.complete();
        }
      }, onDone: disconnected.complete);
    });
    final connecting = Client(
      config: ClientConfig(serializer: JSONSerializer()),
    ).connect("ws://127.0.0.1:${server.port}", "realm").timeout(const Duration(milliseconds: 100));
    final timeout = expectLater(connecting, throwsA(isA<TimeoutException>()));
    await hello.future.timeout(const Duration(seconds: 3));
    await timeout;
    final socket = await accepted.future;
    addTearDown(socket.close);
    socket.add(
      jsonEncode([
        2,
        1,
        {"roles": <String, dynamic>{}},
      ]),
    );
    await disconnected.future.timeout(const Duration(seconds: 3));
  });

  test("abandoned sessions are collected unless they have handlers", () async {
    final process = await Process.start(Platform.resolvedExecutable, [
      "--enable-vm-service=0",
      "run",
      "test/fixtures/session_gc.dart",
    ]);
    final output = process.stdout.transform(utf8.decoder).join();
    final errors = process.stderr.transform(utf8.decoder).join();
    final status = await process.exitCode.timeout(
      const Duration(seconds: 20),
      onTimeout: () {
        process.kill();
        throw TimeoutException("Session GC subprocess did not release its ports");
      },
    );
    expect(status, 0, reason: "${await output}\n${await errors}");
    expect(await output, contains("Idle session collected and transport closed"));
    expect(await output, contains("Sessions with failed requests collected"));
    expect(await output, contains("Sessions with handlers kept serving"));
    expect(await output, contains("Sessions without handlers or a connection collected"));
  });
}
