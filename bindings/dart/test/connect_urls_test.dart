import "package:test/test.dart";
import "package:xconn/xconn.dart";

import "rpc_streams.dart";
import "transport_peer.dart";

void main() {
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
