import "dart:convert";
import "dart:io";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

const _config = """
version: '1'
listen:
  websocket: 127.0.0.1:0
  rawsocket: 127.0.0.1:0
realms:
  realm:
    anonymous_role: user
    roles:
      user:
        - uri: app.
          match: prefix
          allow: [publish, history]
    event_history:
      rules:
        - uri: app.
          match: prefix
          max_samples: 10
  plain:
    anonymous_role: user
    roles:
      user:
        - uri: app.
          match: prefix
          allow: [history]
""";

/// Runs the xconn CLI, because embedded routers in Dart cannot keep event history.
/// Returns its WebSocket and RawSocket addresses.
Future<(String, String)> _startRouter(String binary) async {
  final directory = await Directory.systemTemp.createTemp("xconn-history-");
  addTearDown(() => directory.delete(recursive: true));
  final file = File("${directory.path}/history.yaml");
  await file.writeAsString(_config);
  final router = await Process.start(binary, ["serve", "-c", file.path]);
  addTearDown(() async {
    router.kill();
    await router.exitCode;
  });

  final output = StringBuffer();
  await router.stderr.transform(utf8.decoder).transform(const LineSplitter()).firstWhere((line) {
    output.writeln(line);
    return line.contains("Router ready");
  }, orElse: () => fail("router did not start: $output"));
  String address(String scheme) => RegExp("$scheme://[\\d.:]+").firstMatch(output.toString())![0]!;
  return (address("ws"), address("rs"));
}

Matcher _throwsURI(String uri) => throwsA(isA<ApplicationError>().having((error) => error.message, "URI", uri));

void main() {
  final binary = Platform.environment["XCONN_BIN"];
  final skip = binary == null ? "Set XCONN_BIN to the xconn CLI to test event history" : false;
  const topic = "app.lamp";

  test("filters select events", () async {
    final (websocket, _) = await _startRouter(binary!);
    final session = await connectAnonymous(websocket, "realm");
    addTearDown(session.close);
    for (var i = 0; i < 5; i++) {
      await session.publish(topic).arg(i).kwarg("unit", "C").acknowledge(true).discloseMe(i == 4).send();
      // Give each event its own timestamp, which has millisecond precision.
      await Future<void>.delayed(const Duration(milliseconds: 3));
    }

    HistoryRequest history() => session.history(topic);
    final events = await history();
    expect(events, hasLength(5));
    final middle = events[2];
    final last = events[4];
    expect(middle.topic, topic);
    expect(middle.kwargString("unit"), "C");
    expect(middle.timestamp.isUtc, isTrue);
    expect(DateTime.now().difference(middle.timestamp).abs(), lessThan(const Duration(minutes: 1)));
    expect((middle.publisher, middle.publisherAuthid, middle.publisherAuthrole), (null, null, null));
    expect((last.publisher, last.publisherAuthrole), (session.id, "user"));
    expect(last.publisherAuthid, isNotEmpty);

    final id = middle.publication;
    final at = middle.timestamp;
    for (final (name, request, expected) in [
      ("all", history(), [0, 1, 2, 3, 4]),
      ("limit", history().limit(2), [0, 1]),
      ("reverse", history().reverse(true), [4, 3, 2, 1, 0]),
      ("newest", history().reverse(true).limit(2), [4, 3]),
      ("not reversed", history().reverse(true).reverse(false).limit(1), [0]),
      ("from publication", history().fromPublication(id), [2, 3, 4]),
      ("after publication", history().afterPublication(id), [3, 4]),
      ("before publication", history().beforePublication(id), [0, 1]),
      ("until publication", history().untilPublication(id), [0, 1, 2]),
      ("from time", history().fromTime(at), [2, 3, 4]),
      ("after time", history().afterTime(at), [3, 4]),
      ("before time", history().beforeTime(at), [0, 1]),
      ("until time", history().untilTime(at), [0, 1, 2]),
      ("local time", history().fromTime(at.toLocal()), [2, 3, 4]),
      ("within millisecond", history().fromTime(at.add(const Duration(microseconds: 1))), [3, 4]),
      ("combined", history().afterTime(at).untilPublication(events[3].publication), [3]),
      ("no match", history().afterPublication(last.publication), <int>[]),
      ("no events", session.history("app.unused"), <int>[]),
    ]) {
      expect((await request).map((event) => event.argInt(0)), expected, reason: name);
    }
  }, skip: skip);

  test("errors keep the router's URI", () async {
    final (websocket, rawsocket) = await _startRouter(binary!);
    final session = await connectAnonymous(websocket, "realm");
    addTearDown(session.close);
    await expectLater(session.history("secret"), _throwsURI("wamp.error.not_authorized"));
    await expectLater(session.history(topic).limit(0), _throwsURI("wamp.error.invalid_argument"));
    await expectLater(session.history(topic).fromPublication(-1), _throwsURI("wamp.error.invalid_argument"));
    final plain = await connectAnonymous(websocket, "plain");
    addTearDown(plain.close);
    await expectLater(plain.history(topic), _throwsURI("wamp.error.no_such_procedure"));

    // Together, these events exceed the 1 MiB that a RawSocket client accepts in one message.
    final raw = await connectAnonymous(rawsocket, "realm");
    addTearDown(raw.close);
    for (var i = 0; i < 2; i++) {
      await raw.publish("app.large").arg("x" * (600 << 10)).acknowledge(true).send();
    }
    await expectLater(raw.history("app.large"), _throwsURI("io.xconn.error.history_too_large"));
    expect(await raw.history("app.large").limit(1), hasLength(1));
  }, skip: skip);
}
