import "dart:async";
import "dart:convert";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

const _uri = "app.lamp";

/// Answers every call with the same arguments, and the goodbye.
class AnsweringPeer implements Peer {
  AnsweringPeer(this.args);

  final List<Object> args;
  final _replies = StreamController<Object>();
  late final _reader = StreamIterator(_replies.stream);

  @override
  Future<Object> read() async => await _reader.moveNext() ? _reader.current : throw StateError("closed");

  @override
  Future<void> write(Object data) async {
    final message = jsonDecode(data is String ? data : utf8.decode(data as List<int>)) as List;
    _replies.add(
      jsonEncode(switch (message) {
        [48, final int id, ...] => [50, id, <String, Object>{}, args],
        _ => [6, <String, Object>{}, "wamp.close.goodbye_and_out"],
      }),
    );
  }

  @override
  Future<void> close() async => unawaited(_replies.close());
}

void main() {
  late Router router;
  late Session session;
  late Session other;

  setUp(() async {
    router = Router();
    addTearDown(router.close);
    await router.addRealm("realm");
    session = await router.connect("realm", "session", "trusted");
    addTearDown(session.close);
    other = await router.connect("realm", "other", "trusted");
    addTearDown(other.close);
  });

  Future<Subscription> subscribe(Session session) => session.subscribe(_uri, (_) {}).send();

  /// Collects the updates of a watch.
  (StreamIterator<bool>, Future<bool> Function()) watch(ProbeRequest request) {
    final updates = StreamIterator(request.watch());
    addTearDown(updates.cancel);
    return (
      updates,
      () async {
        expect(await updates.moveNext().timeout(const Duration(seconds: 5)), isTrue);
        return updates.current;
      },
    );
  }

  test("checks once", () async {
    // Every await asks again, so a request can be reused.
    final callees = session.probe(_uri).callees();
    final subscribers = session.probe(_uri).subscribers();
    expect(await callees, isFalse);
    expect(await subscribers, isFalse);

    // The session's own registrations count, but its own subscriptions do not.
    final registration = await session.register(_uri, (_) async => Result());
    expect(await callees, isTrue);
    await registration.unregister();
    expect(await callees, isFalse);
    await subscribe(session);
    expect(await subscribers, isFalse);

    await other.register("app.", (_) async => Result()).prefix();
    expect(await callees, isTrue);
    await other.subscribe("app.", (_) {}).prefix();
    expect(await subscribers, isTrue);
    expect(await session.probe("other").callees(), isFalse);
  });

  test("waits for a match, a timeout or a disconnect", () async {
    final request = session.probe(_uri).subscribers();
    await expectLater(request.wait(timeout: const Duration(milliseconds: 50)), throwsA(isA<TimeoutException>()));

    final found = request.wait(timeout: const Duration(seconds: 5));
    await Future<void>.delayed(const Duration(milliseconds: 20));
    final subscription = await subscribe(other);
    await found;
    await request.wait(timeout: const Duration(seconds: 5));

    await subscription.unsubscribe();
    final lost = expectLater(
      request.wait().timeout(const Duration(seconds: 5)),
      throwsA(isA<ProtocolError>().having((error) => error.message, "message", "session disconnected")),
    );
    await Future<void>.delayed(const Duration(milliseconds: 20));
    await session.close();
    await lost;
    await expectLater(request.wait(), throwsA(isA<ProtocolError>()));
  });

  test("watches the current state, then changes", () async {
    final another = await router.connect("realm", "another", "trusted");
    addTearDown(another.close);
    final (_, next) = watch(session.probe(_uri).subscribers());
    expect(await next(), isFalse);
    final exact = await subscribe(other);
    expect(await next(), isTrue);
    // Another match keeps it available, so nothing is reported until both are gone.
    final pattern = await another.subscribe("app.", (_) {}).prefix();
    await exact.unsubscribe();
    final change = next();
    await Future<void>.delayed(const Duration(milliseconds: 50));
    await pattern.unsubscribe();
    expect(await change, isFalse);

    final (callees, nextCallee) = watch(session.probe(_uri).callees());
    expect(await nextCallee(), isFalse);
    await other.register(_uri, (_) async => Result());
    expect(await nextCallee(), isTrue);
    await other.close();
    expect(await nextCallee(), isFalse);
    await session.close();
    expect(await callees.moveNext().timeout(const Duration(seconds: 5)), isFalse);
  });

  test("a canceled watch reports nothing more", () async {
    final updates = <bool>[];
    final first = Completer<void>();
    final canceled = session.probe(_uri).subscribers().watch().listen((available) {
      updates.add(available);
      first.complete();
    });
    await first.future;
    await canceled.cancel();
    // Canceling at once also closes a watch that is still opening.
    await session.probe(_uri).subscribers().watch().listen(updates.add).cancel();

    final (_, next) = watch(session.probe(_uri).subscribers());
    expect(await next(), isFalse);
    await subscribe(other);
    expect(await next(), isTrue);
    expect(updates, [false]);
  });

  test("a slow listener skips changes that were undone", () async {
    final updates = <bool>[];
    final first = Completer<void>();
    final resume = Completer<void>();
    unawaited(() async {
      await for (final available in session.probe(_uri).subscribers().watch()) {
        updates.add(available);
        if (!first.isCompleted) {
          first.complete();
        }
        await resume.future;
      }
    }());
    await first.future;
    for (var i = 0; i < 100; i++) {
      await (await subscribe(other)).unsubscribe();
    }
    expect(updates, [false]);
    await subscribe(other);
    await Future<void>.delayed(const Duration(milliseconds: 50));
    resume.complete();
    await Future<void>.delayed(const Duration(milliseconds: 50));
    expect(updates, [false, true]);
  });

  for (final args in <List<Object>>[
    [],
    [true, true],
    [1],
  ]) {
    test("rejects the malformed result $args", () async {
      final details = SessionDetails(1, "realm", "probe", "trusted");
      final malformed = Session(PeerBaseSession(AnsweringPeer(args), details, JSONSerializer()));
      addTearDown(malformed.close);
      await expectLater(
        malformed.probe(_uri).callees(),
        throwsA(isA<ProtocolError>().having((error) => error.message, "message", "invalid probe result")),
      );
    });
  }

  test("needs its own permission", () async {
    await router.addRole("realm", "limited", const [Permission("", match: "prefix", call: true, subscribe: true)]);
    final limited = await router.connect("realm", "limited", "limited");
    addTearDown(limited.close);
    final denied = throwsA(
      isA<ApplicationError>().having((error) => error.message, "URI", "wamp.error.not_authorized"),
    );
    final request = limited.probe(_uri).callees();
    await expectLater(request, denied);
    await expectLater(request.wait(), denied);
    await expectLater(request.watch().first, denied);
  });
}
