import "dart:async";
import "dart:convert";
import "dart:io";
import "dart:isolate";
import "dart:typed_data";

import "package:test/test.dart";
import "package:xconn/auth.dart";
import "package:xconn/xconn.dart";

void main() {
  test("clients default to MessagePack", () {
    expect(ClientConfig().serializer, isA<MsgPackSerializer>());
  });

  final binary = Platform.environment["XCONN_REFERENCE_GO_BIN"];
  group(
    "original Go router",
    skip: binary == null ? "Set XCONN_REFERENCE_GO_BIN to the original Go fixture" : false,
    () {
      late Process router;
      late Map<String, dynamic> addresses;
      setUpAll(() async {
        router = await Process.start(binary!, const []);
        final line = await router.stdout.transform(utf8.decoder).transform(const LineSplitter()).first;
        addresses = Map<String, dynamic>.from(jsonDecode(line) as Map);
      });
      tearDownAll(() async {
        router.kill();
        await router.exitCode;
      });

      for (final serializer in [JSONSerializer(), CBORSerializer(), MsgPackSerializer()]) {
        for (final transport in ["ws", "rs"]) {
          test("${serializer.runtimeType} $transport RPC, PubSub, errors and lifecycle", () async {
            final session = await Client(
              config: ClientConfig(serializer: serializer),
            ).connect(addresses[transport] as String, "realm");
            addTearDown(session.close);
            var disconnected = 0;
            session.onDisconnect(() {
              disconnected++;
            });
            expect((await session.call("echo").args(["Dart"]).send()).args, ["Dart"]);
            final registration = await session
                .register("dart.echo", (inv) async => Result(args: inv.args, kwargs: inv.kwargs))
                .send();
            expect((await session.call("dart.echo").args([42]).kwargs({"answer": true}).send()).kwargs, {
              "answer": true,
            });
            if (serializer is! JSONSerializer) {
              final payload = [
                Uint8List.fromList([0, 255]),
                int.parse("9007199254740993"),
              ];
              expect((await session.call("dart.echo").args(payload).send()).args, payload);
            }
            await registration.unregister();
            await expectLater(
              session.call("dart.echo").send(),
              throwsA(isA<ApplicationError>().having((error) => error.message, "URI", "wamp.error.no_such_procedure")),
            );
            final first = Completer<Event>();
            final second = Completer<Event>();
            final a = await session.subscribe("dart.events", first.complete).send();
            final b = await session.subscribe("dart.events", second.complete).send();
            expect(a.subscriptionID, b.subscriptionID);
            await a.unsubscribe();
            await session.publish("dart.events").args(["hello"]).options({
              "acknowledge": true,
              "exclude_me": false,
            }).send();
            expect((await second.future.timeout(const Duration(seconds: 2))).args, ["hello"]);
            expect(first.isCompleted, isFalse);
            await b.unsubscribe();
            await session.close();
            await session.close();
            expect(session.isConnected, isFalse);
            expect(disconnected, 1);
          });

          test("${serializer.runtimeType} $transport progressive input and results", () async {
            final session = await Client(
              config: ClientConfig(serializer: serializer),
            ).connect(addresses[transport] as String, "realm");
            addTearDown(session.close);
            await session.register("dart.progress", (inv) async {
              for (var n = 1; n <= 3; n++) {
                await inv.sendProgress([n], null);
              }
              return Result(args: ["done"]);
            }).send();
            final progress = await session.call("dart.progress").stream();
            addTearDown(progress.close);
            final frames = await progress.results().toList();
            expect(frames.where((frame) => frame.progress).map((frame) => frame.args.single), [1, 2, 3]);
            expect(frames.last.args, ["done"]);

            final inputs = <int>[];
            await session.register("dart.input", (inv) async {
              inputs.add(inv.args.first as int);
              return inv.details["progress"] == true ? null : Result(args: ["complete"]);
            }).send();
            final input = await session.call("dart.input").arg(1).stream(progressiveInput: true);
            addTearDown(input.close);
            await input.write([2]);
            await input.end([3]);
            expect((await input.results().single).args, ["complete"]);
            expect(inputs, [1, 2, 3]);

            await session.register("dart.duplex", (inv) async {
              await inv.sendProgress(inv.args, null);
              return inv.details["progress"] == true ? null : Result(args: ["complete"]);
            }).send();
            final duplex = await session.call("dart.duplex").arg(1).stream(progressiveInput: true);
            addTearDown(duplex.close);
            expect((await duplex.receive())?.args, [1]);
            await duplex.write([2]);
            expect((await duplex.receive())?.args, [2]);
            await duplex.end([3]);
            expect((await duplex.receive())?.args, [3]);
            expect((await duplex.receive())?.args, ["complete"]);
            expect(await duplex.receive(), isNull);
          });
        }
      }

      test("fluent requests share execution across Future listeners", () async {
        final session = await connectAnonymous(addresses["ws"] as String, "realm");
        addTearDown(session.close);
        var calls = 0;
        final register = session.register("dart.fluent", (inv) async {
          calls++;
          return Result.create(inv.args);
        });
        final registrations = await Future.wait([register.send(), register.then((value) => value)]);
        expect(identical(registrations[0], registrations[1]), isTrue);
        final call = session.call("dart.fluent").arg("hello");
        final results = await Future.wait([call.send(), call.asStream().single, call.then((value) => value)]);
        expect(results.map((result) => result.args), everyElement(["hello"]));
        expect(calls, 1);
        final received = Completer<Event>();
        var events = 0;
        final subscribe = session.subscribe("dart.fluent.events", (event) {
          events++;
          received.complete(event);
        });
        final subscriptions = await Future.wait([subscribe.send(), subscribe.then((value) => value)]);
        expect(identical(subscriptions[0], subscriptions[1]), isTrue);
        final publish = session
            .publish("dart.fluent.events")
            .arg("event")
            .option("acknowledge", true)
            .option("exclude_me", false);
        await Future.wait([publish.send(), publish.whenComplete(() {})]);
        expect((await received.future.timeout(const Duration(seconds: 2))).args, ["event"]);
        expect(events, 1);
        await subscriptions.first.unsubscribe();
        await registrations.first.unregister();
      });

      test("fluent progressive calls await asynchronous result handlers", () async {
        final session = await connectAnonymous(addresses["ws"] as String, "realm");
        addTearDown(session.close);
        await session.register("dart.fluent.progress", (inv) async {
          await inv.sendProgress([1], null);
          return Result(args: ["done"]);
        }).send();
        final started = Completer<void>();
        final release = Completer<void>();
        var completed = false;
        final call = await session.call("dart.fluent.progress").stream();
        addTearDown(call.close);

        Future<Result?> consume() async {
          await for (final result in call.results()) {
            if (!result.progress) {
              completed = true;
              return result;
            }
            started.complete();
            await release.future;
          }
          return null;
        }

        final completion = consume();
        await started.future;
        expect(completed, isFalse);
        release.complete();
        expect((await completion)?.args, ["done"]);
        expect((await session.call("echo").args(["still connected"]).send()).args, ["still connected"]);
      });

      test("existing authentication interfaces across every Rust codec", () async {
        for (final serializer in [JSONSerializer(), CBORSerializer(), MsgPackSerializer()]) {
          for (final transport in ["ws", "rs"]) {
            for (final auth in <IClientAuthenticator>[
              AnonymousAuthenticator(""),
              TicketAuthenticator("interop", "secret"),
              WAMPCRAAuthenticator("interop", "secret"),
              WAMPCRAAuthenticator("salted", "secret"),
              CryptoSignAuthenticator("interop", List.filled(32, "11").join()),
            ]) {
              final session = await Client(
                config: ClientConfig(serializer: serializer, authenticator: auth),
              ).connect(addresses[transport] as String, "realm");
              try {
                expect((await session.call("echo").args([auth.authMethod]).send()).args, [auth.authMethod]);
              } finally {
                await session.close();
              }
            }
          }
        }
      });

      test("concurrent isolates receive only their own native completions", () async {
        final uri = addresses["ws"] as String;
        expect(await Future.wait(List.generate(8, (_) => isolatedEcho(uri))), List.filled(8, "isolated"));
      });

      test("waiting for Rust does not block the Dart event loop", () async {
        final session = await connectAnonymous(addresses["ws"] as String, "realm");
        addTearDown(session.close);
        final started = Completer<void>();
        final release = Completer<void>();
        await session.register("dart.wait", (inv) async {
          started.complete();
          await release.future;
          return Result(args: ["ready"]);
        }).send();
        final call = session.call("dart.wait").send();
        await started.future;
        var ticks = 0;
        final timer = Timer.periodic(const Duration(milliseconds: 1), (_) {
          ticks++;
        });
        await Future<void>.delayed(const Duration(milliseconds: 25));
        timer.cancel();
        expect(ticks, greaterThan(0));
        release.complete();
        expect((await call).args, ["ready"]);
      });
    },
  );
}

Future<String> isolatedEcho(String uri) => Isolate.run(() async {
  final session = await connectAnonymous(uri, "realm");
  try {
    return (await session.call("echo").args(["isolated"]).send()).args.first as String;
  } finally {
    await session.close();
  }
});
