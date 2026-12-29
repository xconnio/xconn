import "dart:async";

import "package:test/test.dart";
import "package:xconn/src/client.dart" show connectNative;
import "package:xconn/src/native.dart" as native;
import "package:xconn/xconn.dart";

Matcher _fails(String message) =>
    throwsA(isA<ProtocolError>().having((error) => error.message, "message", contains(message)));

// There is no public in-memory connection yet, so use the native operation.
Future<Session> _connect(Router router, String realm) =>
    connectNative<Session>(Client(), "connect_local", {"handle": router.handle, "realm": realm});

void main() {
  test("adds, inspects, aliases and removes realms", () async {
    final router = Router();
    addTearDown(router.close);
    expect(await router.hasRealm("realm1"), isFalse);
    await router.addRealm("realm1");
    await router.addAlias("realm1", "alias");
    expect(await router.hasRealm("realm1"), isTrue);
    expect(await router.hasRealm("alias"), isTrue);

    await expectLater(router.addRealm("realm1"), _fails("realm already exists"));
    await expectLater(router.addAlias("realm1", "alias"), _fails("realm already exists"));

    // An alias outlives the name it was created from.
    await router.removeRealm("realm1");
    expect(await router.hasRealm("realm1"), isFalse);
    expect(await router.hasRealm("alias"), isTrue);

    await expectLater(router.removeRealm("realm1"), _fails("no such realm"));
    await expectLater(router.addAlias("realm1", "other"), _fails("no such realm"));
  });

  test("routers in one process are isolated", () async {
    final first = Router();
    addTearDown(first.close);
    final second = Router();
    addTearDown(second.close);
    await first.addRealm("realm1");
    expect(await second.hasRealm("realm1"), isFalse);
    await second.addRealm("realm1");
    await first.close();
    expect(await second.hasRealm("realm1"), isTrue);
  });

  test("close releases the native router and rejects later operations", () async {
    for (var attempt = 0; attempt < 50; attempt++) {
      final router = Router();
      await router.addRealm("realm1");
      await router.close();
      await router.close();

      expect(
        () => native.execute("realm_has", {"handle": router.handle, "realm": "realm1"}),
        _fails("closed or invalid resource"),
      );
      await expectLater(router.addRealm("realm2"), throwsStateError);
      await expectLater(router.hasRealm("realm1"), throwsStateError);
      await expectLater(router.removeRealm("realm1"), throwsStateError);
      await expectLater(router.addAlias("realm1", "alias"), throwsStateError);
    }
  });

  for (final option in [null, "meta", "discloseCaller", "disclosePublisher"]) {
    test("realm option: ${option ?? "defaults"}", () async {
      final router = Router();
      addTearDown(router.close);
      await router.addRealm(
        "realm1",
        meta: option == "meta",
        discloseCaller: option == "discloseCaller",
        disclosePublisher: option == "disclosePublisher",
      );
      final first = await _connect(router, "realm1");
      addTearDown(first.close);
      final joined = Completer<void>();
      final published = Completer<Event>();
      final invoked = Completer<Invocation>();
      await first.subscribe("wamp.session.on_join", (_) => joined.complete()).send();
      await first.subscribe("events", published.complete).send();
      await first.register("echo", (invocation) async {
        invoked.complete(invocation);
        return Result();
      }).send();

      final second = await _connect(router, "realm1");
      addTearDown(second.close);
      await second.call("echo").send();
      final invocation = await invoked.future;
      expect(invocation.details["caller"], option == "discloseCaller" ? second.id : isNull);

      await second.publish("events").option("acknowledge", true).send();
      final event = await published.future.timeout(const Duration(seconds: 5));
      expect(event.details["publisher"], option == "disclosePublisher" ? second.id : isNull);

      if (option == "meta") {
        await joined.future.timeout(const Duration(seconds: 5));
      } else {
        // The later publication has already arrived, so a join event would have too.
        expect(joined.isCompleted, isFalse);
      }
    });
  }
}
