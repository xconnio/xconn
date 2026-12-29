import "dart:async";

import "package:test/test.dart";
import "package:xconn/messages.dart";
import "package:xconn/xconn.dart";

class _RecordingSerializer extends JSONSerializer {
  int messages = 0;

  @override
  String serialize(Message message) {
    messages++;
    return super.serialize(message);
  }
}

Future<Result> _echo(Invocation invocation) async => Result(args: invocation.args);

Matcher _fails(String uri) => throwsA(isA<ApplicationError>().having((error) => error.message, "message", uri));

void main() {
  late Router router;

  setUp(() async {
    router = Router();
    await router.addRealm("realm1", meta: true, discloseCaller: true, disclosePublisher: true);
  });
  tearDown(() => router.close());

  test("local sessions exchange calls and events", () async {
    final serializer = _RecordingSerializer();
    final backend = await router.connect("realm1", "backend", "trusted");
    addTearDown(backend.close);
    final client = await router.connect("realm1", "alice", "anonymous", serializer: serializer);
    final published = Completer<Event>();
    await backend.register("identify", (invocation) async {
      return Result(args: [invocation.details["caller_authid"], invocation.details["caller_authrole"]]);
    }).send();
    await backend.subscribe("events", published.complete).send();

    expect((await client.call("identify").send()).args, ["alice", "anonymous"]);
    await client.publish("events").arg("hello").send();
    final event = await published.future.timeout(const Duration(seconds: 5));
    expect(event.args, ["hello"]);
    expect(event.details["publisher_authid"], "alice");
    expect(serializer.messages, greaterThan(0));

    // Closing one session leaves the other usable.
    await client.close();
    expect((await backend.call("identify").send()).args, ["backend", "trusted"]);
  });

  test("local sessions are limited to their realm and role", () async {
    await router.addRealm("realm2");
    await router.addAlias("realm1", "alias");
    final backend = await router.connect("realm1", "backend", "trusted");
    addTearDown(backend.close);
    await backend.register("echo", _echo).send();

    Future<Result> callFrom(String realm, String role) async {
      final session = await router.connect(realm, "other", role);
      addTearDown(session.close);
      return session.call("echo").arg(realm).send();
    }

    expect((await callFrom("alias", "trusted")).args, ["alias"]);
    await expectLater(callFrom("realm2", "trusted"), _fails("wamp.error.no_such_procedure"));
    await expectLater(callFrom("realm1", "unknown"), _fails("wamp.error.not_authorized"));
    await expectLater(
      router.connect("unknown", "other", "trusted"),
      throwsA(isA<ProtocolError>().having((error) => error.message, "message", contains("no such realm"))),
    );
  });

  test("a local session and a network client share a realm", () async {
    final backend = await router.connect("realm1", "backend", "trusted");
    addTearDown(backend.close);
    await backend.register("echo", _echo).send();
    final listener = await router.listen("127.0.0.1:0");
    final client = await connectAnonymous("ws://${listener.address}", "realm1");
    addTearDown(client.close);
    expect((await client.call("echo").arg("hello").send()).args, ["hello"]);
  });

  for (final (name, end) in [
    ("the router", (Router router) => router.close()),
    ("the realm", (Router router) => router.removeRealm("realm1")),
  ]) {
    test("closing $name ends sessions and pending calls", () async {
      final backend = await router.connect("realm1", "backend", "trusted");
      addTearDown(backend.close);
      final client = await router.connect("realm1", "client", "trusted");
      addTearDown(client.close);
      final started = Completer<void>();
      final release = Completer<Result>();
      addTearDown(() => release.complete(Result()));
      await backend.register("wait", (_) {
        started.complete();
        return release.future;
      }).send();

      final pending = expectLater(client.call("wait").send(), throwsA(isNot(isA<TimeoutException>())));
      await started.future;
      await end(router);
      await pending.timeout(const Duration(seconds: 5));
      await expectLater(client.call("wait").send(), throwsA(anything));
      await expectLater(router.connect("realm1", "client", "trusted"), throwsA(anything));
    });
  }

  test("a connect that times out leaves no session", () async {
    final observer = await router.connect("realm1", "observer", "trusted");
    addTearDown(observer.close);
    var timeouts = 0;
    for (var attempt = 0; attempt < 100; attempt++) {
      try {
        final session = await router
            .connect("realm1", "client", "trusted")
            .timeout(Duration(microseconds: attempt % 10 * 50));
        await session.close();
      } on TimeoutException {
        timeouts++;
      }
    }
    expect(timeouts, greaterThan(0));

    Future<Object?> sessions() async => (await observer.call("wamp.session.count").send()).args.single;
    final deadline = DateTime.now().add(const Duration(seconds: 5));
    while (await sessions() != 1 && DateTime.now().isBefore(deadline)) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    expect(await sessions(), 1);
  });
}
