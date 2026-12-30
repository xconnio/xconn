import "dart:async";
import "dart:io";

import "package:test/test.dart";
import "package:xconn/auth.dart";
import "package:xconn/xconn.dart";

const _schemes = {"websocket": "ws", "rawsocket": "rs", "yamux": "yamux"};
const _actions = ["call", "register", "publish", "subscribe"];
const _all = Permission("", match: "prefix", call: true, register: true, publish: true, subscribe: true);

final _key = "11" * 32;
final _publicKey = CryptoSignAuthenticator("", _key).authExtra!["pubkey"] as String;
final _users = {
  "ticket": const Credentials("reader", ticket: "sécret"),
  "cra": const Credentials("reader", secret: "secret"),
  "salted": Credentials(
    "reader",
    secret: deriveCRAKey("secret", "salt", iterations: 500, keyLength: 24),
    salt: "salt",
    iterations: 500,
    keyLength: 24,
  ),
  "key": Credentials("reader", publicKey: _publicKey.toUpperCase()),
  "empty": const Credentials("reader", ticket: "", secret: "", publicKey: ""),
};

Matcher _fails(String message) => throwsA(predicate((error) => "$error".contains(message), "fails with $message"));

Future<Session> _join(RouterListener listener, [IClientAuthenticator? authenticator]) async {
  final config = ClientConfig(authenticator: authenticator);
  final session = await Client(config: config).connect("ws://${listener.address}", "realm");
  addTearDown(session.close);
  return session;
}

Future<Session> _local(Router router, String role, [String realm = "realm"]) async {
  final session = await router.connect(realm, "local", role);
  addTearDown(session.close);
  return session;
}

/// The authid and authrole that the router gave [session], whose role must allow the call.
Future<(Object?, Object?)> _identity(Session session) async {
  final details = (await session.call("wamp.session.get").arg(session.id).send()).args.single as Map;
  return (details["authid"], details["authrole"]);
}

Future<bool> _allowed(Session session, String action, String uri) async {
  try {
    switch (action) {
      case "call":
        await session.call(uri).send();
      case "register":
        await session.unregister(await session.register(uri, (_) async => Result()).send());
      case "publish":
        await session.publish(uri).option("acknowledge", true).send();
      case "subscribe":
        await session.unsubscribe(await session.subscribe(uri, (_) {}).send());
    }
  } on Exception catch (error) {
    // An allowed call has no callee here.
    if ("$error" == "wamp.error.no_such_procedure") {
      return true;
    }
    expect("$error", "wamp.error.not_authorized");
    return false;
  }
  return true;
}

void main() {
  late Router router;

  void start({FutureOr<Credentials?> Function(AuthRequest)? authenticator, List<String>? methods}) {
    router = Router(authenticator: authenticator, methods: methods);
    addTearDown(router.close);
  }

  for (final MapEntry(key: transport, value: scheme) in _schemes.entries) {
    test("a $transport listener authenticates clients", () async {
      start(authenticator: (request) async => _users[request.authid]);
      await router.addRealm(
        "realm",
        meta: true,
        roles: const {
          "reader": [_all],
        },
      );
      final uri = "$scheme://${(await router.listen("127.0.0.1:0", transport)).address}";

      for (final authenticator in [
        TicketAuthenticator("ticket", "sécret"),
        WAMPCRAAuthenticator("cra", "secret"),
        WAMPCRAAuthenticator("salted", "secret"),
        CryptoSignAuthenticator("key", _key),
      ]) {
        final session = await Client(config: ClientConfig(authenticator: authenticator)).connect(uri, "realm");
        expect(await _identity(session), (authenticator.authID, "reader"));
        await session.close();
      }

      for (final authenticator in [
        TicketAuthenticator("ticket", "wrong"),
        TicketAuthenticator("unknown", "sécret"),
        TicketAuthenticator("cra", "secret"),
        TicketAuthenticator("empty", ""),
        WAMPCRAAuthenticator("cra", "wrong"),
        WAMPCRAAuthenticator("salted", "wrong"),
        WAMPCRAAuthenticator("unknown", "secret"),
        WAMPCRAAuthenticator("ticket", "sécret"),
        WAMPCRAAuthenticator("empty", ""),
        CryptoSignAuthenticator("key", "22" * 32),
        CryptoSignAuthenticator("unknown", _key),
        CryptoSignAuthenticator("ticket", _key),
        AnonymousAuthenticator("ticket"),
        null,
      ]) {
        await expectLater(
          Client(config: ClientConfig(authenticator: authenticator)).connect(uri, "realm"),
          _fails("wamp.error.authentication_failed"),
        );
      }
    });
  }

  test("anonymous clients cannot choose their authid", () async {
    start(authenticator: (_) => const Credentials("guest", anonymous: true));
    await router.addRealm(
      "realm",
      meta: true,
      roles: const {
        "guest": [_all],
      },
    );
    final session = await _join(await router.listen("127.0.0.1:0"), AnonymousAuthenticator("admin"));
    expect(await _identity(session), ("anonymous", "guest"));
  });

  test("an authenticator that throws rejects the client without leaking the error", () async {
    for (final authenticator in <FutureOr<Credentials?> Function(AuthRequest)>[
      (request) => throw StateError(request.ticket!),
      (request) async => throw StateError(request.ticket!),
    ]) {
      start(authenticator: authenticator);
      await router.addRealm("realm");
      final listener = await router.listen("127.0.0.1:0");
      await expectLater(
        _join(listener, TicketAuthenticator("user", "hunter2")),
        throwsA(predicate((error) => "$error".contains("authentication_failed") && !"$error".contains("hunter2"))),
      );
    }
  });

  test("only selected methods are offered", () async {
    final methods = ["wampcra", "ticket"];
    start(
      authenticator: (_) => const Credentials("reader", ticket: "secret", anonymous: true),
      methods: methods,
    );
    methods.add("anonymous");
    await router.addRealm("realm");
    final listener = await router.listen("127.0.0.1:0");
    await _join(listener, TicketAuthenticator("user", "secret"));
    await expectLater(_join(listener), throwsA(anything));

    expect(() => Router(authenticator: (_) => null, methods: ["tickets"]), throwsArgumentError);
    expect(() => Router(authenticator: (_) => null, methods: []), throwsArgumentError);
    expect(() => Router(methods: ["ticket"]), throwsArgumentError);
  });

  for (final (name, roles, authorizer) in [
    ("no roles", <String, List<Permission>>{}, null),
    (
      "other roles",
      {
        "reader": const [_all],
      },
      null,
    ),
    ("only an authorizer", null, (AuthorizationRequest _) => false),
  ]) {
    test("a realm with $name drops the default roles", () async {
      start();
      await router.addRealm("realm", roles: roles, authorizer: authorizer);
      final sessions = [await _join(await router.listen("127.0.0.1:0"))];
      for (final role in ["anonymous", "trusted", "", "unknown"]) {
        expect(await router.hasRole("realm", role), isFalse);
        sessions.add(await _local(router, role));
      }
      for (final session in sessions) {
        for (final action in _actions) {
          expect(await _allowed(session, action, "com.example"), isFalse);
        }
      }
    });
  }

  test("permissions match URIs and operations", () async {
    start();
    for (final (match, uri, granted, refused) in [
      ("exact", "com.example.a", ["com.example.a"], ["com.example.ab", "com.example"]),
      ("prefix", "com.example.", ["com.example.a", "com.example.a.b"], ["com.other"]),
      ("wildcard", "com..a", ["com.example.a"], ["com.example.b", "com.example.a.b"]),
    ]) {
      for (final action in _actions) {
        final realm = "$match.$action";
        final permission = Permission(
          uri,
          match: match,
          call: action == "call",
          register: action == "register",
          publish: action == "publish",
          subscribe: action == "subscribe",
        );
        await router.addRealm(
          realm,
          roles: {
            "member": [permission],
            "other": const [],
          },
        );
        final member = await _local(router, "member", realm);
        final other = await _local(router, "other", realm);
        for (final name in granted) {
          for (final operation in _actions) {
            expect(await _allowed(member, operation, name), operation == action);
          }
          expect(await _allowed(other, action, name), isFalse);
        }
        for (final name in refused) {
          expect(await _allowed(member, action, name), isFalse);
        }
      }
    }

    // An exact permission does not cover a wider subscription.
    final reader = await _local(router, "member", "exact.subscribe");
    await expectLater(
      reader.subscribe("com.example.a", (_) {}).match("prefix").send(),
      _fails("wamp.error.not_authorized"),
    );

    await expectLater(
      router.addRealm(
        "realm",
        roles: {
          "member": const [Permission("news", match: "nonsense")],
        },
      ),
      _fails("invalid match policy"),
    );
    expect(await router.hasRealm("realm"), isFalse);
  });

  test("authenticated roles are isolated", () async {
    const users = {"writer": Credentials("writer", ticket: "w"), "reader": Credentials("reader", ticket: "r")};
    start(authenticator: (request) => users[request.authid]);
    await router.addRealm(
      "realm",
      roles: const {
        "writer": [Permission("news", publish: true), Permission("add", register: true)],
        "reader": [Permission("news", subscribe: true), Permission("add", call: true)],
      },
    );
    final listener = await router.listen("127.0.0.1:0");
    final writer = await _join(listener, TicketAuthenticator("writer", "w"));
    final reader = await _join(listener, TicketAuthenticator("reader", "r"));
    final published = Completer<Event>();
    await writer.register("add", (invocation) async {
      return Result(args: [invocation.argInt(0) + invocation.argInt(1)]);
    }).send();
    await reader.subscribe("news", published.complete).send();

    expect((await reader.call("add").args([1, 2]).send()).args, [3]);
    expect(await _allowed(reader, "publish", "news"), isFalse);
    expect(await _allowed(writer, "subscribe", "news"), isFalse);
    expect(await _allowed(writer, "call", "add"), isFalse);
    await writer.publish("news").arg("hello").option("acknowledge", true).send();
    expect((await published.future.timeout(const Duration(seconds: 5))).args, ["hello"]);
  });

  test("roles change at runtime", () async {
    start();
    await router.addRealm("realm", roles: {});
    final session = await _local(router, "member");
    expect(await _allowed(session, "publish", "news"), isFalse);
    await router.addRole("realm", "member", const [Permission("news", publish: true)]);
    expect(await router.hasRole("realm", "member"), isTrue);
    expect(await _allowed(session, "publish", "news"), isTrue);
    await expectLater(router.addRole("realm", "member", const []), _fails("role already exists"));
    await router.removeRole("realm", "member");
    expect(await router.hasRole("realm", "member"), isFalse);
    expect(await _allowed(session, "publish", "news"), isFalse);
    await expectLater(router.removeRole("realm", "member"), _fails("no such role"));
  });

  test("an authorizer decides what roles do not permit", () async {
    start();
    final requests = <AuthorizationRequest>[];
    await router.addRealm(
      "realm",
      roles: const {
        "member": [Permission("role", publish: true)],
      },
      authorizer: (request) {
        requests.add(request);
        return switch (request.uri) {
          "allow" => true,
          "later" => Future.delayed(const Duration(milliseconds: 10), () => true),
          "throw" => throw StateError("policy failed"),
          _ => false,
        };
      },
    );
    for (final (session, role) in [
      (await _local(router, "member"), "member"),
      (await _join(await router.listen("127.0.0.1:0")), "anonymous"),
    ]) {
      for (final action in _actions) {
        requests.clear();
        expect(await _allowed(session, action, "allow"), isTrue);
        final request = requests.first;
        expect((request.action, request.uri, request.match), (action, "allow", "exact"));
        expect(
          (request.session.sessionID, request.session.realm, request.session.authrole),
          (session.id, "realm", role),
        );
        expect(await _allowed(session, action, "later"), isTrue);
        expect(await _allowed(session, action, "deny"), isFalse);
        expect(await _allowed(session, action, "throw"), isFalse);
      }
    }

    requests.clear();
    final member = await _local(router, "member");
    expect(await _allowed(member, "publish", "role"), isTrue);
    expect(requests, isEmpty);
    await member.subscribe("allow", (_) {}).match("prefix").send();
    expect(requests.single.match, "prefix");
  });

  test("callbacks can use the router", () async {
    late final Session helper;
    String? role;
    start(authenticator: (_) async => Credentials((await helper.call("role").send()).argString(0), ticket: "secret"));
    await router.addRealm(
      "realm",
      roles: const {
        "helper": [_all],
      },
      authorizer: (request) async {
        role = request.session.authrole;
        return (await helper.call("policy").arg(request.uri).send()).argBool(0);
      },
    );
    helper = await _local(router, "helper");
    await helper.register("role", (_) async => Result(args: ["member"])).send();
    await helper.register("policy", (invocation) async => Result(args: [invocation.args.single == "good"])).send();
    final session = await _join(await router.listen("127.0.0.1:0"), TicketAuthenticator("user", "secret"));
    expect(await _allowed(session, "publish", "good"), isTrue);
    expect(role, "member");
    expect(await _allowed(session, "publish", "bad"), isFalse);
  });

  test("aliases share the authorizer until the last name is removed", () async {
    start();
    bool allow(AuthorizationRequest request) => true;
    await router.addRealm("realm", authorizer: allow);
    await router.addRealm("other", authorizer: allow);
    await router.addRealm("open");
    for (final taken in ["realm", "other", "open"]) {
      await expectLater(router.addAlias("realm", taken), _fails("realm already exists"));
    }
    await expectLater(router.addRealm("realm", authorizer: (_) => false), _fails("realm already exists"));
    await router.removeRealm("open");
    for (final realm in ["realm", "other"]) {
      expect(await _allowed(await _local(router, "member", realm), "publish", "news"), isTrue);
    }

    // Removing the realm while its alias is added must not close the shared authorizer.
    await Future.wait([router.addAlias("other", "alias"), router.addAlias("realm", "second")]);
    await router.removeRealm("other");
    expect(await _allowed(await _local(router, "member", "alias"), "publish", "news"), isTrue);
    await router.removeRealm("alias");
    await router.addRealm("alias", authorizer: (_) => false);
    expect(await _allowed(await _local(router, "member", "alias"), "publish", "news"), isFalse);
  });

  test("an alias added while its realm is created shares the authorizer", () async {
    start();
    final adding = router.addRealm("realm", authorizer: (_) => true);
    // Hold the isolate so that Rust has created the realm before Dart learns about it.
    sleep(const Duration(milliseconds: 100));
    await Future.wait([adding, router.addAlias("realm", "alias")]);
    await router.removeRealm("realm");
    expect(await _allowed(await _local(router, "member", "alias"), "publish", "news"), isTrue);
  });

  test("a realm change starts without waiting for other realms", () async {
    start();
    final adding = [router.addRealm("realm"), router.addRealm("other")];
    // Hold the isolate, so that only requests already sent can finish before the next ones.
    sleep(const Duration(milliseconds: 100));
    expect(await Future.wait([router.hasRealm("realm"), router.hasRealm("other")]), [true, true]);
    await Future.wait(adding);
  });

  test("unanswered callbacks deny access after a timeout", () async {
    start(authenticator: (_) => Completer<Credentials?>().future);
    await router.addRealm("realm", authorizer: (request) => request.uri == "fast" ? true : Completer<bool>().future);
    final listener = await router.listen("127.0.0.1:0");
    final session = await _local(router, "member");
    final denied = [
      // Other requests give up on the client after the same 10 seconds, but calls wait for the answer.
      expectLater(_allowed(session, "call", "slow"), completion(isFalse)),
      expectLater(_join(listener, TicketAuthenticator("user", "secret")), throwsA(anything)),
    ];
    // Other sessions carry on meanwhile.
    expect(
      await _allowed(await _local(router, "member"), "publish", "fast").timeout(const Duration(seconds: 5)),
      isTrue,
    );
    await Future.wait(denied).timeout(const Duration(seconds: 15));
  });

  test("closing the router ends waiting callbacks", () async {
    final entered = Completer<void>();
    start(
      authenticator: (_) {
        entered.complete();
        return Completer<Credentials?>().future;
      },
    );
    await router.addRealm("realm", authorizer: (_) => true);
    final joining = expectLater(
      _join(await router.listen("127.0.0.1:0"), TicketAuthenticator("user", "secret")),
      throwsA(anything),
    );
    await entered.future;
    await router.close().timeout(const Duration(seconds: 5));
    await joining.timeout(const Duration(seconds: 5));
    await expectLater(router.addRealm("other", authorizer: (_) => true), throwsStateError);
    await expectLater(router.addRole("realm", "member", const []), throwsStateError);
  });

  final binary = Platform.environment["XCONN_REFERENCE_GO_BIN"];
  for (final scheme in ["ws", "rs"]) {
    test("the original Go client authenticates over $scheme", () async {
      final users = {
        "interop": Credentials("member", ticket: "secret", secret: "secret", publicKey: _publicKey),
        "salted": Credentials("member", secret: deriveCRAKey("secret", "interop-salt"), salt: "interop-salt"),
      };
      start(
        authenticator: (request) =>
            request.method == "anonymous" ? const Credentials("member", anonymous: true) : users[request.authid],
      );
      await router.addRealm(
        "realm",
        roles: const {
          "member": [Permission("binary.echo", call: true, register: true)],
        },
      );
      final listener = await router.listen("127.0.0.1:0", scheme == "ws" ? "websocket" : "rawsocket");
      final result = await Process.run(binary!, ["router-client", "$scheme://${listener.address}"]);
      expect(result.exitCode, 0, reason: result.stderr as String);
      expect((result.stdout as String).trim(), "router-ok");
    }, skip: binary == null ? "Set XCONN_REFERENCE_GO_BIN" : false);
  }
}
