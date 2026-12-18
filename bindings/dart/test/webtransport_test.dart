import "package:test/test.dart";
import "package:xconn/webtransport.dart";

import "rpc_streams.dart";
import "transport_peer.dart";

void main() {
  test("WebTransport verifies certificates and transports WAMP and RPC streams", () async {
    final peer = await TransportPeer.start();
    addTearDown(peer.close);
    final url = peer.addresses["webtransport"] as String;
    await expectLater(WebTransportConnection.connect(url), throwsException);
    final connection = await WebTransportConnection.connect(url, certificate: peer.certificate("webtransport"));
    addTearDown(connection.close);
    final session = await connection.openSession("realm");
    addTearDown(session.close);
    expect((await session.call("echo").arg("HTTP/3").send()).args, ["HTTP/3"]);
    await exerciseRPCStreams(session);
    await expectLater(connection.openStream(), throwsException);
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);
}
