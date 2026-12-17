import "dart:typed_data";

import "package:crypto/crypto.dart";
import "package:test/test.dart";
import "package:xconn/quic.dart";

import "rpc_streams.dart";
import "transport_peer.dart";

void main() {
  test("QUIC verifies identity and multiplexes WAMP with byte streams", () async {
    final peer = await TransportPeer.start();
    addTearDown(peer.close);
    await expectLater(
      QUICConnection.connect(
        peer.addresses["quic"] as String,
        serverName: "wrong.invalid",
        certificate: peer.certificate("quic"),
      ),
      throwsException,
    );
    final connection = await QUICConnection.connect(
      peer.addresses["quic"] as String,
      serverName: "localhost",
      certificate: peer.certificate("quic"),
    );
    addTearDown(connection.close);
    final first = await connection.openSession("realm");
    await exerciseRPCStreams(first);
    final second = await connection.openSession("realm");
    addTearDown(second.close);
    await exerciseRPCStreams(second);
    expect((await first.call("echo").arg("hello").send()).args, ["hello"]);
    await first.close();
    expect((await second.call("echo").arg(42).send()).args, [42]);
    final stream = await connection.openStream();
    addTearDown(stream.close);
    await stream.writeAll(Uint8List.fromList([1, 2, 3]));
    await stream.writeEof();
    expect(await stream.read(), [1, 2, 3]);
    expect(await stream.read(), isEmpty);
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);

  test("QUIC accepts a peer certificate the caller verifies", () async {
    final peer = await TransportPeer.start();
    addTearDown(peer.close);
    final pinned = sha256.convert(peer.certificate("quic"));
    bool pin(List<Uint8List> chain) => sha256.convert(chain.first) == pinned;
    final connection = await QUICConnection.connect(
      peer.addresses["quic"] as String,
      serverName: "wrong.invalid",
      verifyPeerCertificate: pin,
    );
    addTearDown(connection.close);
    final session = await connection.openSession("realm");
    addTearDown(session.close);
    expect((await session.call("echo").arg("pinned").send()).args, ["pinned"]);
    await expectLater(
      QUICConnection.connect(
        peer.addresses["quic"] as String,
        serverName: "localhost",
        verifyPeerCertificate: (_) => false,
      ),
      throwsStateError,
    );
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);
}
