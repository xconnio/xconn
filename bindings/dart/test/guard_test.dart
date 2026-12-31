import "dart:async";
import "dart:io";

import "package:test/test.dart";
import "package:xconn/xconn.dart";

import "cli_router.dart";

const _config = """
version: '1'
listen:
  websocket: 127.0.0.1:0
  rawsocket: 127.0.0.1:0
realms:
  realm:
    roles:
      backend:
        - uri: orders.
          match: prefix
          allow: [publish, guard]
      customer:
        - uri: orders.
          match: prefix
          allow: [subscribe]
        - uri: news
          allow: [subscribe]
    users:
      - {authid: backend, role: backend, ticket: backend-ticket}
      - {authid: alice, role: customer, ticket: alice-ticket}
      - {authid: bob, role: customer, ticket: bob-ticket}
""";

void main() {
  final binary = Platform.environment["XCONN_BIN"];
  final skip = binary == null ? "Set XCONN_BIN to the xconn CLI to test subscription guards" : false;
  late String address;
  late Session backend;
  late Session alice;

  Future<Session> connect(String authid) async {
    final session = await connectTicket(address, "realm", authid, "$authid-ticket");
    addTearDown(session.close);
    return session;
  }

  setUp(() async {
    if (binary == null) {
      return;
    }
    (address, _) = await startRouter(binary, _config);
    backend = await connect("backend");
    alice = await connect("alice");
  });

  Future<void> subscribe(Session session, String topic) => session.subscribe(topic, (_) {});
  final denied = throwsA(predicate((error) => "$error".contains("wamp.error.not_authorized"), "is not authorized"));
  Matcher throwsURI(String uri) => throwsA(isA<ApplicationError>().having((error) => error.message, "URI", uri));

  test("decides who subscribes", () async {
    final bob = await connect("bob");
    await expectLater(subscribe(alice, "orders.42"), denied);

    final requests = <SubscriptionGuardRequest>[];
    final guard = await backend.guardSubscription("orders.", (request) async {
      requests.add(request);
      return request.authid == "alice";
    }).prefix();
    final events = StreamController<String>();
    addTearDown(() => unawaited(events.close()));
    await alice.subscribe("orders.42", (_) => events.add("alice"));
    await expectLater(bob.subscribe("orders.42", (_) => events.add("bob")), denied);
    expect(requests.map((request) => request.authid), ["alice", "bob"]);
    expect(requests.first.topic, "orders.42");
    expect(requests.first.sessionID, alice.id);
    expect(requests.first.authrole, "customer");

    // Removing the guard denies new subscriptions and keeps approved ones.
    await guard.remove();
    await expectLater(subscribe(alice, "orders.43"), denied);
    expect(requests, hasLength(2));
    await backend.publish("orders.42").acknowledge(true);
    await backend.publish("orders.42").acknowledge(true);
    expect(await events.stream.take(2).toList().timeout(const Duration(seconds: 5)), ["alice", "alice"]);
  }, skip: skip);

  test("matches exact topics unless a pattern is set", () async {
    await backend.guardSubscription("orders.1", (_) => true);
    await backend.guardSubscription("orders..status", (_) => true).wildcard();
    await subscribe(alice, "orders.1");
    await subscribe(alice, "orders.2.status");
    await expectLater(subscribe(alice, "orders.1.total"), denied);
    await expectLater(subscribe(alice, "orders.2"), denied);

    await expectLater(
      backend.guardSubscription("orders.", (_) => true).prefix(),
      throwsURI("io.xconn.error.guard_overlap"),
    );
    await expectLater(alice.guardSubscription("orders.3", (_) => true), throwsURI("wamp.error.not_authorized"));
    await expectLater(backend.guardSubscription("news", (_) => true), throwsURI("wamp.error.not_authorized"));
  }, skip: skip);

  test("a handler that fails or does not answer denies", () async {
    await backend.guardSubscription("orders.", (request) {
      return switch (request.topic) {
        "orders.throws" => throw StateError("lookup failed"),
        "orders.rejects" => Future<bool>.error(StateError("lookup failed")),
        "orders.hangs" => Completer<bool>().future,
        _ => true,
      };
    }).prefix();
    await expectLater(subscribe(alice, "orders.throws"), denied);
    await expectLater(subscribe(alice, "orders.rejects"), denied);
    await expectLater(subscribe(alice, "orders.hangs"), denied);
    await subscribe(alice, "orders.1");
  }, skip: skip);

  test("denies once its session disconnects", () async {
    final deciding = Completer<void>();
    await backend.guardSubscription("orders.", (request) {
      if (request.topic != "orders.slow") {
        return true;
      }
      deciding.complete();
      return Completer<bool>().future;
    }).prefix();
    final events = StreamController<Event>();
    addTearDown(() => unawaited(events.close()));
    await alice.subscribe("orders.1", events.add);

    final pending = expectLater(subscribe(alice, "orders.slow"), denied);
    await deciding.future;
    await backend.close();
    await pending;
    await expectLater(subscribe(alice, "orders.2"), denied);

    final replacement = await connect("backend");
    await replacement.publish("orders.1").acknowledge(true);
    await events.stream.first.timeout(const Duration(seconds: 5));
    await replacement.guardSubscription("orders.", (_) => true).prefix();
    await subscribe(alice, "orders.2");
  }, skip: skip);
}
