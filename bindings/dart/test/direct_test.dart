import "dart:async";
import "dart:typed_data";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

import "transport_peer.dart";

Future<void> _waitFor(Session session, ConnectionPath path) async {
  final deadline = DateTime.now().add(const Duration(seconds: 20));
  while (await session.path() != path) {
    if (DateTime.now().isAfter(deadline)) {
      fail("path stayed ${await session.path()}: ${await session.directError()}");
    }
    await Future<void>.delayed(const Duration(milliseconds: 50));
  }
}

void main() {
  final skip = TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false;
  test("routed sessions report their path without a direct manager", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client().connect(server.addresses["ws"] as String, "edge");
    expect(await session.path(), ConnectionPath.routed);
    expect(await session.directError(), isNull);
    expect((await session.call("app.path").send()).args, ["routed"]);
    await session.close();
    expect(await session.path(), ConnectionPath.closed);
  }, skip: skip);

  test("a live routed session upgrades once and reports path changes", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client().connect(server.addresses["ws"] as String, "edge");
    addTearDown(session.close);
    final changes = session.pathChanges.toList();
    expect((await session.call("app.path").send()).args, ["routed"]);
    const config = DirectConfig(iceServers: []);
    await Future.wait([session.enableDirect(config), session.enableDirect(config)]);
    await session.pathChanges.firstWhere((path) => path == ConnectionPath.direct).timeout(const Duration(seconds: 10));
    expect((await session.call("app.path").send()).args, ["direct"]);
    await session.close();
    expect(await changes, [ConnectionPath.routed, ConnectionPath.direct, ConnectionPath.closed]);
  }, skip: skip);

  test("a pooled direct path belongs only to the negotiating session", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final pool = TransportPool();
    addTearDown(pool.close);
    final url = "xconn://${server.addresses["quic"]}";
    final routed = await Client(transportPool: pool).connect(url, "edge");
    addTearDown(routed.close);
    final direct = await Client(
      transportPool: pool,
      config: ClientConfig(direct: const DirectConfig(iceServers: [])),
    ).connect(url, "edge");
    addTearDown(direct.close);
    await _waitFor(direct, ConnectionPath.direct);
    expect((await direct.call("app.path").send()).args, ["direct"]);
    expect((await routed.call("app.path").send()).args, ["routed"]);
  }, skip: skip);

  test("calls move to the direct path once it is negotiated", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client(
      config: ClientConfig(direct: const DirectConfig(iceServers: [])),
    ).connect(server.addresses["ws"] as String, "edge");
    addTearDown(session.close);

    await _waitFor(session, ConnectionPath.direct);
    expect(await session.directError(), isNull);
    expect((await session.call("app.path").send()).args, ["direct"]);

    final call = await session.call("app.path").stream();
    addTearDown(call.close);
    expect((await call.results().single).args, ["direct"]);
  }, skip: skip);

  test("probes stay on the routed path", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final url = server.addresses["ws"] as String;
    final session = await Client(
      config: ClientConfig(direct: const DirectConfig(iceServers: [])),
    ).connect(url, "edge");
    addTearDown(session.close);
    final other = await Client().connect(url, "edge");
    addTearDown(other.close);
    await _waitFor(session, ConnectionPath.direct);

    final request = session.probe("probe.topic").subscribers();
    final updates = StreamIterator(request.watch());
    addTearDown(updates.cancel);
    expect(await updates.moveNext(), isTrue);
    expect(updates.current, isFalse);
    // Only the hub knows about this subscription.
    await other.subscribe("probe.topic", (_) {});
    expect(await updates.moveNext(), isTrue);
    expect(updates.current, isTrue);
    expect(await request, isTrue);
    await request.wait(timeout: const Duration(seconds: 5));
  }, skip: skip);

  test("streams offered for a direct call stay on the direct path", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client(
      config: ClientConfig(direct: const DirectConfig(iceServers: [])),
    ).connect(server.addresses["ws"] as String, "edge");
    addTearDown(session.close);
    await _waitFor(session, ConnectionPath.direct);

    if ((await session.call("app.streams").send()).args.first != true) {
      markTestSkipped("transport_peer was built without rpc-streams");
      return;
    }
    final offered = await session.offerStream(procedure: "rpc.upload");
    final completion = session.call("rpc.upload").arg(null).arg(offered.reference).send();
    final data = Uint8List.fromList(List.generate(70000, (i) => i % 251));
    await offered.stream.writeAll(data);
    await offered.stream.writeEof();
    final echoed = BytesBuilder();
    while (echoed.length < data.length) {
      final chunk = await offered.stream.read();
      if (chunk.isEmpty) {
        break;
      }
      echoed.add(chunk);
    }
    expect(echoed.takeBytes(), data);
    await completion;
  }, skip: skip);

  test("explicit startup failures can be retried on the routed session", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client().connect(server.addresses["ws"] as String, "edge");
    addTearDown(session.close);
    const invalid = DirectConfig(
      iceServers: [
        {"urls": 42},
      ],
    );
    await expectLater(session.enableDirect(invalid), throwsA(anything));
    expect(await session.directError(), isNotNull);
    expect(await session.path(), ConnectionPath.routed);
    await session.enableDirect(const DirectConfig(iceServers: []));
    await _waitFor(session, ConnectionPath.direct);
    expect(await session.directError(), isNull);
  }, skip: skip);

  test("a direct manager that cannot start leaves the session routed", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client(
      config: ClientConfig(
        direct: const DirectConfig(
          iceServers: [
            {"urls": 42},
          ],
        ),
      ),
    ).connect(server.addresses["ws"] as String, "edge");
    addTearDown(session.close);
    final deadline = DateTime.now().add(const Duration(seconds: 10));
    while (await session.directError() == null && DateTime.now().isBefore(deadline)) {
      await Future<void>.delayed(const Duration(milliseconds: 20));
    }
    expect(await session.directError(), isNotNull);
    expect(await session.path(), ConnectionPath.routed);
    expect((await session.call("app.path").send()).args, ["routed"]);
  }, skip: skip);

  test("closing the session stops the direct manager", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final session = await Client(
      config: ClientConfig(direct: const DirectConfig(iceServers: [])),
    ).connect(server.addresses["ws"] as String, "edge");
    await _waitFor(session, ConnectionPath.direct);
    await session.close();
    expect(await session.path(), ConnectionPath.closed);
    await expectLater(session.call("app.path").send(), throwsA(anything));
  }, skip: skip);
}
