import "dart:async";
import "dart:convert";
import "dart:io";
import "dart:typed_data";

import "package:crypto/crypto.dart";
import "package:test/test.dart";
import "package:xconn/xconn.dart";

import "rpc_streams.dart";

// Self-signed for localhost and 127.0.0.1. Valid until 2126.
const _certificate = """
-----BEGIN CERTIFICATE-----
MIIBlzCCAT6gAwIBAgIUM4nIfbWS+6I8sMxojj1IyYTCc4IwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIzMDA5MzMzOFoYDzIxMjYxMjA2
MDkzMzM4WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQca3F1K0Ap19ihJ/lvUji0bWmNs8cY9PRFDofTWOEMwmFrHZFoik3N
zM4mMD9PRcAq0k+s3VUEEIf4djC5fn8ho2wwajAdBgNVHQ4EFgQUB6x3BWMxt1sZ
UsvzQTD2tnfH+rIwHwYDVR0jBBgwFoAUB6x3BWMxt1sZUsvzQTD2tnfH+rIwGgYD
VR0RBBMwEYIJbG9jYWxob3N0hwR/AAABMAwGA1UdEwEB/wQCMAAwCgYIKoZIzj0E
AwIDRwAwRAIgCtvzPVmA2pi4XlZCHbxVuaxgUUxL6QKWR/yn/K36OpgCIDIUyP2y
tJmKapxJ1pZii8sZDVN2Gg0pryWkQZEFueOy
-----END CERTIFICATE-----
""";
const _key = """
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgdJ2ij9wIID/GgKWH
cDVUb4X7XffqNOJiarAmqJPN4pqhRANCAAQca3F1K0Ap19ihJ/lvUji0bWmNs8cY
9PRFDofTWOEMwmFrHZFoik3NzM4mMD9PRcAq0k+s3VUEEIf4djC5fn8h
-----END PRIVATE KEY-----
""";
const _otherKey = """
-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIGeAzlI2EOq3ReolxjF+3nV/ariG8SCjd7BasLjueAw4oAoGCCqGSM49
AwEHoUQDQgAE+dZoY/2XhXilid4i6zwks+Rm4M4oS/GJOHEsi3S+ItoWxyHtBKXb
PxLyJnpq0S4+czbsPx14xVD0VK1msMVDHA==
-----END EC PRIVATE KEY-----
""";
final _der = base64.decode(LineSplitter.split(_certificate).where((line) => !line.startsWith("-")).join());

enum _Transport { quic, webtransport }

Future<RouterListener> _listen(
  Router router,
  _Transport transport, {
  String address = "127.0.0.1:0",
  String certificate = _certificate,
  String privateKey = _key,
}) => switch (transport) {
  _Transport.quic => router.listenQuic(address, certificate: certificate, privateKey: privateKey),
  _Transport.webtransport => router.listenWebTransport(
    address,
    certificate: certificate,
    privateKey: privateKey,
    path: "/wamp",
  ),
};

String _uri(RouterListener listener, _Transport transport) => switch (transport) {
  _Transport.quic => "quic://${listener.address}",
  _Transport.webtransport => "https://${listener.address}/wamp",
};

Future<Session> _connect(String uri, [ClientConfig? config]) async {
  final session = await Client(config: config).connect(uri, "realm");
  addTearDown(session.close);
  return session;
}

Future<void> _expectFreed(RouterListener listener) async {
  final port = int.parse(listener.address.split(":").last);
  (await RawDatagramSocket.bind(InternetAddress.loopbackIPv4, port, reuseAddress: false)).close();
}

Future<Result> _echo(Invocation invocation) async => Result(args: invocation.args);

void main() {
  late Router router;

  setUp(() async {
    router = Router();
    await router.addRealm("realm");
  });
  tearDown(() => router.close());

  for (final transport in _Transport.values) {
    group(transport.name, () {
      test("clients exchange calls, events and streams", () async {
        final uri = _uri(await _listen(router, transport), transport);
        final callee = await _connect(uri);
        final caller = await _connect(uri);
        final other = await _connect("ws://${(await router.listen("127.0.0.1:0")).address}");
        expect(caller.transport, transport.name);

        final published = Completer<Event>();
        await callee.register("echo", _echo).send();
        await callee.subscribe("events", published.complete).send();
        expect((await caller.call("echo").arg("hello").send()).args, ["hello"]);
        expect((await other.call("echo").arg("hello").send()).args, ["hello"]);
        await caller.publish("events").arg("news").option("acknowledge", true).send();
        expect((await published.future.timeout(const Duration(seconds: 5))).args, ["news"]);

        await registerRPCStreams(callee);
        await exerciseRPCStreams(caller);
      });

      test("clients are authenticated and authorized", () async {
        final router = Router(
          authenticator: (request) => request.authid == "alice" ? const Credentials("reader", ticket: "secret") : null,
        );
        addTearDown(router.close);
        await router.addRealm(
          "realm",
          roles: const {
            "reader": [Permission("news", subscribe: true)],
          },
        );
        final uri = _uri(await _listen(router, transport), transport);

        final session = await _connect(uri, ClientConfig(authenticator: TicketAuthenticator("alice", "secret")));
        await session.subscribe("news", (_) {}).send();
        await expectLater(
          session.publish("news").option("acknowledge", true).send(),
          throwsA(isA<ApplicationError>().having((error) => error.message, "message", "wamp.error.not_authorized")),
        );
        for (final authenticator in [
          TicketAuthenticator("alice", "wrong"),
          TicketAuthenticator("unknown", "secret"),
          null,
        ]) {
          await expectLater(
            _connect(uri, ClientConfig(authenticator: authenticator)),
            throwsA(predicate((error) => "$error".contains("wamp.error.authentication_failed"))),
          );
        }
      });

      test("clients can verify the certificate", () async {
        final uri = _uri(await _listen(router, transport), transport);
        final pin = Uint8List.fromList(sha256.convert(_der).bytes);
        for (final config in [
          ClientConfig(certificateFingerprint: pin),
          ClientConfig(rootCertificates: [_der]),
        ]) {
          await (await _connect(uri, config)).close();
        }
        await expectLater(_connect(uri, ClientConfig(certificateFingerprint: Uint8List(32))), throwsException);
      });

      test("an invalid configuration leaves the router usable", () async {
        for (final listen in [
          () => _listen(router, transport, certificate: ""),
          () => _listen(router, transport, certificate: _key),
          () => _listen(router, transport, certificate: _certificate.replaceFirst("M", "!")),
          () => _listen(router, transport, certificate: _certificate + _certificate.split("-----END").first),
          () => _listen(router, transport, privateKey: _certificate),
          () => _listen(router, transport, privateKey: _key.replaceAll("PRIVATE", "ENCRYPTED PRIVATE")),
        ]) {
          await expectLater(listen(), throwsArgumentError);
        }
        // Encoded properly, but not a certificate, and not the key of the certificate.
        const other = "-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----";
        await expectLater(_listen(router, transport, certificate: other), throwsA(isA<ProtocolError>()));
        await expectLater(_listen(router, transport, privateKey: _otherKey), throwsA(isA<ProtocolError>()));

        final listener = await _listen(router, transport);
        await expectLater(_listen(router, transport, address: listener.address), throwsA(isA<ProtocolError>()));
        await _connect(_uri(listener, transport));
      });

      test("closing a listener leaves the others serving", () async {
        final closed = await _listen(router, transport);
        final other = await _listen(router, transport);
        final dropped = await _connect(_uri(closed, transport));
        final existing = await _connect(_uri(other, transport));
        await existing.register("echo", _echo).send();
        expect((await dropped.call("echo").arg(1).send()).args, [1]);
        await closed.close();
        await closed.close();
        await _expectFreed(closed);

        await expectLater(dropped.call("echo").arg(1).send(), throwsA(anything));
        final added = await _connect(_uri(other, transport));
        expect((await added.call("echo").arg(1).send()).args, [1]);

        await router.close();
        await _expectFreed(other);
        await expectLater(_listen(router, transport), throwsStateError);
      });
    });
  }

  test("a WebTransport listener serves only its path", () async {
    final listener = await _listen(router, _Transport.webtransport);
    await expectLater(_connect("https://${listener.address}/other"), throwsException);
    await _connect("https://${listener.address}/wamp");

    final root = await router.listenWebTransport("127.0.0.1:0", certificate: _certificate, privateKey: _key);
    await _connect("https://${root.address}");
    await expectLater(
      router.listenWebTransport("127.0.0.1:0", certificate: _certificate, privateKey: _key, path: "wamp"),
      throwsA(isA<ProtocolError>()),
    );
  });
}
