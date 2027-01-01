import "dart:async";
import "dart:io";
import "dart:typed_data";

import "package:test/test.dart";
import "package:xconn/webrtc.dart";
import "package:xconn/xconn.dart";

import "rpc_streams.dart";
import "transport_peer.dart";

Future<WebRTCConnection> _connect(TransportPeer server) async {
  final signaling = await Client().connect(server.addresses["ws"] as String, "realm");
  addTearDown(signaling.close);
  final peer = await WebRTCConnection.connect(
    signaling,
    "realm",
    const WebRTCOptions(
      offerProcedure: "offer",
      remoteCandidatesTopic: "to-client",
      localCandidatesTopic: "to-provider",
    ),
  );
  addTearDown(peer.connection.close);
  return peer.connection;
}

Matcher _throwsProtocolError(String message) =>
    throwsA(isA<ProtocolError>().having((error) => error.message, "message", contains(message)));

void main() {
  test("WebRTC trickles ICE and multiplexes WAMP and large raw messages", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final signaling = await Client().connect(server.addresses["ws"] as String, "realm");
    addTearDown(signaling.close);
    final peer = await WebRTCConnection.connect(
      signaling,
      "realm",
      const WebRTCOptions(
        offerProcedure: "offer",
        remoteCandidatesTopic: "to-client",
        localCandidatesTopic: "to-provider",
        iceServers: [
          {
            "urls": ["stun:127.0.0.1:9"],
          },
        ],
      ),
    );
    addTearDown(peer.connection.close);
    await expectLater(
      peer.connection.acceptChannel(timeout: const Duration(milliseconds: 10)),
      throwsA(isA<ProtocolError>().having((error) => error.message, "message", contains("timed out"))),
    );
    await exerciseRPCStreams(peer);
    final second = await peer.connection.openSession("realm");
    addTearDown(second.close);
    expect((await peer.call("echo").arg("rtc").send()).args, ["rtc"]);
    await peer.close();
    expect((await second.call("echo").arg(42).send()).args, [42]);
    final channel = await peer.connection.openChannel("files");
    addTearDown(channel.close);
    final data = Uint8List.fromList(List.generate(150000, (i) => i % 256));
    await channel.writeMessage(data);
    expect(await channel.readMessage(), data);
    await channel.writeMessage(Uint8List(0));
    expect(await channel.readMessage(), isEmpty);
    final packets = await peer.connection.openChannel("packets");
    addTearDown(packets.close);
    await expectLater(packets.waitBufferedBelow(-1), throwsArgumentError);
    expect(await packets.bufferedAmount, greaterThanOrEqualTo(0));
    await packets.send("text packet");
    await packets.waitBufferedBelow(0);
    expect(await packets.receive(), "text packet");
    await packets.send(Uint8List.fromList([0, 255]));
    expect(await packets.receive(), [0, 255]);
    final closed = packets.closed;
    await packets.close();
    await closed.timeout(const Duration(seconds: 3));
    final trigger = await peer.connection.openChannel("trigger-remote");
    addTearDown(trigger.close);
    final remote = await peer.connection.acceptChannel();
    addTearDown(remote.close);
    expect(await remote.readMessage(), "server first".codeUnits);
    expect((await signaling.call("echo").arg("signaling alive").send()).args, ["signaling alive"]);
  }, skip: TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false);

  final skip = TransportPeer.binary == null ? "Set XCONN_TRANSPORT_PEER" : false;

  test("the remote address is known while connected", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final connection = await _connect(server);
    expect(InternetAddress.tryParse((await connection.selectedRemoteAddress)!), isNotNull);
    // End the connection as a network failure does, keeping the handle.
    await connection.request("webrtc_connection_close");
    expect(await connection.selectedRemoteAddress, isNull);
    await connection.close();
    await expectLater(connection.selectedRemoteAddress, throwsStateError);
  }, skip: skip);

  test("receive limits apply to whole messages", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final connection = await _connect(server);
    final unlimited = await connection.openChannel("files");
    // One and three fragments.
    for (final limit in [5, 40000]) {
      final channel = await connection.openChannel("files", receiveLimit: limit);
      for (final size in [limit, limit + 1, 2 * limit, 1]) {
        await channel.writeMessage(Uint8List(size));
      }
      expect(await channel.readMessage(), hasLength(limit));
      await expectLater(channel.readMessage(), _throwsProtocolError("receive limit"));
      await expectLater(channel.readMessage(), _throwsProtocolError("receive limit"));
      expect(await channel.readMessage(), hasLength(1));
    }
    await unlimited.writeMessage(Uint8List(100000));
    expect(await unlimited.readMessage(), hasLength(100000));

    await connection.openChannel("trigger-remote");
    // The peer sends "server first", 12 bytes, before the channel is accepted.
    final accepted = await connection.acceptChannel(receiveLimit: 11);
    await expectLater(accepted.readMessage(), _throwsProtocolError("receive limit"));
    await accepted.writeMessage(Uint8List(11));
    expect(await accepted.readMessage(), hasLength(11));

    for (final limit in [0, -1, 16 * 1024 * 1024 + 1]) {
      await expectLater(connection.openChannel("files", receiveLimit: limit), _throwsProtocolError("receive_limit"));
    }
  }, skip: skip);

  for (final owner in ["remote", "local"]) {
    test("a $owner close is seen behind unread packets", () async {
      final server = await TransportPeer.start();
      addTearDown(server.close);
      final connection = await _connect(server);
      final channel = await connection.openChannel("packets", maxRetransmits: 10);
      // The peer echoes more packets than the receive queue holds.
      for (var index = 0; index < 100; index++) {
        await channel.send(Uint8List.fromList([index]));
      }
      var closed = false;
      final closing = channel.closed.then((_) => closed = true);
      await Future<void>.delayed(const Duration(milliseconds: 500));
      expect(closed, isFalse);

      owner == "remote" ? await server.process.stdin.close() : await connection.close();
      await closing.timeout(const Duration(seconds: 5));
      for (var index = 0; index < 100; index++) {
        expect(await channel.receive(), [index]);
      }
      await expectLater(channel.receive(), _throwsProtocolError("closed"));
    }, skip: skip);
  }

  test("closing waits for queued data until the timeout", () async {
    final server = await TransportPeer.start();
    addTearDown(server.close);
    final connection = await _connect(server);
    final channels = [for (var i = 0; i < 6; i++) await connection.openChannel("files")];
    final [brief, zero, standard, long, unlimited, other] = channels;
    // Nothing sent to a stopped peer is acknowledged.
    server.process.kill(ProcessSignal.sigstop);
    addTearDown(() => server.process.kill(ProcessSignal.sigcont));
    for (final channel in channels) {
      await channel.writeMessage(Uint8List(10000));
    }
    final waiting = [long.close(timeout: const Duration(seconds: 20)), unlimited.close(timeout: null)];
    var closed = 0;
    for (final close in waiting) {
      unawaited(close.whenComplete(() => closed++));
    }

    final elapsed = Stopwatch()..start();
    await expectLater(zero.close(timeout: Duration.zero), _throwsProtocolError("flush timeout"));
    await expectLater(brief.close(timeout: const Duration(milliseconds: 100)), _throwsProtocolError("flush timeout"));
    expect(elapsed.elapsed, lessThan(const Duration(milliseconds: 1500)));
    await expectLater(brief.close(), _throwsProtocolError("flush timeout"));
    await expectLater(brief.writeMessage(Uint8List(1)), throwsStateError);
    elapsed.reset();
    await expectLater(standard.close(), _throwsProtocolError("flush timeout"));
    expect(elapsed.elapsed, greaterThan(const Duration(milliseconds: 1900)));
    expect(closed, 0);

    server.process.kill(ProcessSignal.sigcont);
    await Future.wait(waiting).timeout(const Duration(seconds: 10));
    await long.close(timeout: Duration.zero);
    expect(await other.readMessage(), hasLength(10000));
  }, skip: skip);
}
