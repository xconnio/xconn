import "dart:typed_data";

import "package:crypto/crypto.dart";
import "package:test/test.dart";
import "package:xconn/xconn.dart";

import "rpc_streams.dart";
import "transport_peer.dart";

void main() {
  test("clients share a pinned pool and keep independent sessions", () async {
    final peer = await TransportPeer.start();
    addTearDown(peer.close);
    final url = "xconn://${peer.addresses["quic"]}";
    final pin = Uint8List.fromList(sha256.convert(peer.certificate("quic")).bytes);
    final pool = TransportPool(certificateFingerprint: pin);
    final first = await Client(transportPool: pool).connect(url, "edge");
    final second = await Client(transportPool: pool).connect(url, "realm");
    addTearDown(second.close);
    await first.close();
    await pool.close();
    expect((await second.call("echo").arg(42).send()).args, [42]);
    await expectLater(Client(transportPool: pool).connect(url, "realm"), throwsException);
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);

  test("explicit trust applies to QUIC and WebTransport", () async {
    final peer = await TransportPeer.start();
    addTearDown(peer.close);
    final url = "xconn://${peer.addresses["quic"]}";
    final certificate = peer.certificate("quic");
    final pin = Uint8List.fromList(sha256.convert(certificate).bytes);
    final client = Client(config: ClientConfig(certificateFingerprint: pin));
    final session = await client.connect(url, "realm");
    addTearDown(session.close);
    expect(session.transport, "quic");
    expect((await session.call("echo").arg(42).send()).args, [42]);

    final web = peer.addresses["webtransport"] as String;
    final roots = Client(config: ClientConfig(rootCertificates: [peer.certificate("webtransport")]));
    final trusted = await roots.connect(web, "realm");
    addTearDown(trusted.close);
    expect(trusted.transport, "webtransport");
    await expectLater(client.connect(web, "realm"), throwsException);

    for (final config in [
      ClientConfig(certificateFingerprint: Uint8List(32)),
      ClientConfig(certificateFingerprint: Uint8List(0)),
      ClientConfig(rootCertificates: []),
      ClientConfig(rootCertificates: [certificate], certificateFingerprint: pin),
    ]) {
      await expectLater(Client(config: config).connect(url, "realm"), throwsException);
    }
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);

  test("quic:// and https:// URLs carry WAMP and RPC streams", () async {
    final peer = await TransportPeer.start();
    addTearDown(peer.close);
    // Clients trust any certificate on a loopback address.
    for (final url in ["quic://${peer.addresses["quic"]}", peer.addresses["webtransport"] as String]) {
      final session = await connectAnonymous(url, "realm");
      addTearDown(session.close);
      expect(session.transport, url.startsWith("quic:") ? "quic" : "webtransport");
      expect((await session.call("echo").arg(url).send()).args, [url]);
      await exerciseRPCStreams(session);
    }
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);
}
