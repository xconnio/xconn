import "dart:async";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

void main() {
  late Router router;

  setUp(() async {
    router = Router();
    addTearDown(router.close);
    await router.addRealm("realm");
  });

  Future<Session> connect([String role = "trusted"]) async {
    final session = await router.connect("realm", "client", role);
    addTearDown(session.close);
    return session;
  }

  test("a call timeout is in whole milliseconds", () async {
    for (final (limit, milliseconds) in const [
      (Duration(seconds: 5), 5000),
      (Duration.zero, 0),
      // The router takes 0 as no limit, so a shorter limit must not become 0.
      (Duration(microseconds: 1), 1),
      (Duration(microseconds: 1001), 2),
    ]) {
      expect(CallRequest("echo").callTimeout(limit).requestOptions, {"timeout": milliseconds});
    }
    expect(() => CallRequest("echo").callTimeout(const Duration(microseconds: -1)), throwsArgumentError);
  });

  test("publish helpers keep explicit false values", () async {
    expect(PublishRequest("events").requestOptions, isNull);
    expect(PublishRequest("events").acknowledge(false).excludeMe(false).discloseMe(false).requestOptions, {
      "acknowledge": false,
      "exclude_me": false,
      "disclose_me": false,
    });
  });

  test("setters merge, and the last value of a repeated key wins", () async {
    const shared = {"a": 1, "b": 1};
    const expected = {"a": 1, "b": 2, "c": false};
    Future<Result?> handler(Invocation _) async => null;

    for (final options in [
      CallRequest("test").option("a", 0).options(shared).option("b", 2).options({"c": false}).requestOptions,
      PublishRequest("test").option("a", 0).options(shared).option("b", 2).options({"c": false}).requestOptions,
      RegisterRequest(
        "test",
        handler,
      ).option("a", 0).options(shared).option("b", 2).options({"c": false}).requestOptions,
      SubscribeRequest(
        "test",
        (_) {},
      ).option("a", 0).options(shared).option("b", 2).options({"c": false}).requestOptions,
    ]) {
      expect(options, expected);
    }

    // Helpers and options follow the same rule.
    expect(
      PublishRequest("test")
          .acknowledge(true)
          .discloseMe(false)
          .options({"exclude_me": true, "disclose_me": true})
          .excludeMe(false)
          .requestOptions,
      {"acknowledge": true, "exclude_me": false, "disclose_me": true},
    );
    expect(RegisterRequest("test", handler).prefix().options({"match": "wildcard"}).requestOptions, {
      "match": "wildcard",
    });
  });

  test("arguments keep their order", () async {
    final session = await connect();
    final event = Completer<Event>();
    await session.register("echo", (inv) async => Result(args: inv.args, kwargs: inv.kwargs)).send();
    await session.subscribe("events", event.complete).send();

    final result = await session
        .call("echo")
        .arg("a")
        .args(["b", "c"])
        .args([])
        .arg("d")
        .kwarg("x", "0")
        .kwargs({"x": "1", "y": "1"})
        .kwarg("y", "2")
        .kwargs({"z": false})
        .send();
    expect(result.args, ["a", "b", "c", "d"]);
    expect(result.kwargs, {"x": "1", "y": "2", "z": false});

    await session
        .publish("events")
        .arg("a")
        .args(["b", "c"])
        .args([])
        .arg("d")
        .kwarg("x", "0")
        .kwargs({"x": "1", "y": "1"})
        .kwarg("y", "2")
        .kwargs({"z": false})
        .excludeMe(false)
        .send();
    final received = await event.future.timeout(const Duration(seconds: 5));
    expect(received.args, ["a", "b", "c", "d"]);
    expect(received.kwargs, {"x": "1", "y": "2", "z": false});
  });

  test("a publisher controls self-delivery and disclosure", () async {
    final session = await connect();
    final other = await connect();
    final own = StreamController<Event>();
    addTearDown(own.close);
    final others = StreamController<Event>();
    addTearDown(others.close);
    await session.subscribe("events", own.add).send();
    await other.subscribe("events", others.add).send();

    await session.publish("events").arg(1).acknowledge(true).send();
    await session.publish("events").arg(2).acknowledge(true).excludeMe(true).discloseMe(false).send();
    await session.publish("events").arg(3).acknowledge(true).excludeMe(false).discloseMe(true).send();

    final events = await others.stream.take(3).toList().timeout(const Duration(seconds: 5));
    expect(events.map((event) => event.args.single), [1, 2, 3]);
    expect(events.map((event) => event.details["publisher"]), [null, null, session.id]);
    // Events arrive in order, so the first two were not delivered to their publisher.
    expect((await own.stream.first.timeout(const Duration(seconds: 5))).args, [3]);
  });

  test("only an acknowledged publish reports a refusal", () async {
    final session = await connect("guest");
    await expectLater(
      session.publish("events").acknowledge(true).send(),
      throwsA(isA<ApplicationError>().having((error) => error.message, "URI", "wamp.error.not_authorized")),
    );
    await session.publish("events").acknowledge(false).send();
    await session.publish("events").send();
  });

  test("the router ends a call after its timeout", () async {
    final callee = await connect();
    final caller = await connect();
    await callee.register("slow", (invocation) async {
      await Future<void>.delayed(const Duration(milliseconds: 200));
      return Result(args: ["done"]);
    }).send();

    final timedOut = throwsA(isA<ApplicationError>().having((error) => error.message, "URI", "wamp.error.timeout"));
    for (final limit in const [Duration(microseconds: 1), Duration(milliseconds: 20)]) {
      await expectLater(caller.call("slow").callTimeout(limit).send(), timedOut);
    }
    for (final limit in const [Duration.zero, Duration(seconds: 10)]) {
      expect((await caller.call("slow").callTimeout(limit).send()).args, ["done"]);
    }

    final streaming = await caller.call("slow").callTimeout(const Duration(milliseconds: 20)).stream();
    addTearDown(streaming.close);
    await expectLater(streaming.results().toList(), timedOut);

    // Dart's own timeout applies separately.
    await expectLater(
      caller.call("slow").callTimeout(const Duration(seconds: 10)).timeout(const Duration(milliseconds: 20)),
      throwsA(isA<TimeoutException>()),
    );
  });
}
