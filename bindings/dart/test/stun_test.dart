import "dart:io";
import "dart:typed_data";

import "package:test/test.dart";
import "package:xconn/stun.dart" as stun;

const magic = 0x2112A442;

/// Answers each Binding request with XOR-MAPPED-ADDRESS.
Future<String> stunServer() async {
  final socket = await RawDatagramSocket.bind(InternetAddress.loopbackIPv4, 0);
  addTearDown(socket.close);
  socket.listen((event) {
    final request = event == RawSocketEvent.read ? socket.receive() : null;
    if (request == null || request.data.length < 20) {
      return;
    }
    final ip = ByteData.sublistView(Uint8List.fromList(request.address.rawAddress)).getUint32(0);
    final response = ByteData(32)
      ..setUint16(0, 0x0101)
      ..setUint16(2, 12)
      ..setUint16(20, 0x0020)
      ..setUint16(22, 8)
      ..setUint16(24, 1)
      ..setUint16(26, request.port ^ (magic >> 16))
      ..setUint32(28, ip ^ magic);
    final bytes = response.buffer.asUint8List()..setRange(4, 20, request.data, 4);
    socket.send(bytes, request.address, request.port);
  });
  return "127.0.0.1:${socket.port}";
}

void main() {
  test("probe compares two servers", () async {
    final first = await stunServer();
    final second = await stunServer();
    final report = await stun.probe([first, "stun:$second"]);
    expect([report.server, report.second], [first, second]);
    expect([report.public, report.secondPublic], [report.local, report.local]);
    expect([report.nat, report.direct, report.udpBlocked], ["none", "likely", false]);
  });

  test("a silent server means UDP is blocked", () async {
    final silent = await RawDatagramSocket.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(silent.close);
    final report = await stun.probe(["127.0.0.1:${silent.port}"]);
    expect([report.udpBlocked, report.direct], [true, "unlikely"]);
  });

  test("invalid servers throw", () async {
    await expectLater(stun.probe(["127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"]), throwsException);
  });
}
