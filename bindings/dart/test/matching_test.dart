import "dart:async";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

void main() {
  late Session session;
  late Session other;

  setUp(() async {
    final router = Router();
    addTearDown(router.close);
    await router.addRealm("realm");
    session = await router.connect("realm", "session", "trusted");
    addTearDown(session.close);
    other = await router.connect("realm", "other", "trusted");
    addTearDown(other.close);
  });

  for (final (name, uri, register, subscribe, matching, others)
      in <
        (
          String,
          String,
          RegisterRequest Function(RegisterRequest),
          SubscribeRequest Function(SubscribeRequest),
          List<String>,
          List<String>,
        )
      >[
        ("exact", "app.lamp", (r) => r, (r) => r, ["app.lamp"], ["app.lamp.on", "app.lamps", "app"]),
        (
          "prefix",
          "app.lamp.",
          (r) => r.prefix(),
          (r) => r.prefix(),
          ["app.lamp.on", "app.lamp.on.now"],
          ["app.lamp", "app.fan.on"],
        ),
        (
          "wildcard",
          "app..on",
          (r) => r.wildcard(),
          (r) => r.wildcard(),
          ["app.lamp.on", "app.fan.on"],
          ["app.lamp.off", "app.on", "app.lamp.on.now"],
        ),
      ]) {
    test("$name matching", () async {
      await register(session.register(uri, (_) async => Result(args: ["done"]))).send();
      final events = StreamController<Event>();
      addTearDown(events.close);
      await subscribe(session.subscribe(uri, events.add)).send();

      for (final uri in others) {
        await expectLater(
          other.call(uri).send(),
          throwsA(isA<ApplicationError>().having((error) => error.message, "URI", "wamp.error.no_such_procedure")),
        );
        await other.publish(uri).arg(uri).acknowledge(true).send();
      }
      for (final uri in matching) {
        expect((await other.call(uri).send()).args, ["done"]);
        await other.publish(uri).arg(uri).acknowledge(true).send();
      }
      // Events arrive in order, so the others were not delivered.
      final received = await events.stream.take(matching.length).toList().timeout(const Duration(seconds: 5));
      expect(received.map((event) => event.args.single), matching);
    });
  }

  for (final (policy, expected) in [
    (InvocationPolicy.first, equals(["a", "a", "a", "a"])),
    (InvocationPolicy.last, equals(["b", "b", "b", "b"])),
    (InvocationPolicy.roundrobin, equals(["a", "b", "a", "b"])),
    (InvocationPolicy.random, everyElement(isIn(["a", "b"]))),
  ]) {
    test("${policy.name} chooses between sessions", () async {
      await session.register("work", (_) async => Result(args: ["a"])).invoke(policy).send();
      await other.register("work", (_) async => Result(args: ["b"])).invoke(policy).send();
      final callees = [for (var i = 0; i < 4; i++) (await session.call("work").send()).args.single];
      expect(callees, expected);
    });
  }

  test("single allows one session", () async {
    const policy = InvocationPolicy.single;
    await session.register("work", (_) async => Result()).invoke(policy).send();
    await expectLater(
      other.register("work", (_) async => Result()).invoke(policy).send(),
      throwsA(isA<ApplicationError>().having((error) => error.message, "URI", "wamp.error.procedure_already_exists")),
    );
  });
}
