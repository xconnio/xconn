import "dart:async";
import "dart:convert";
import "dart:developer";
import "dart:io";
import "dart:typed_data";

import "package:xconn/src/native.dart" as native;
import "package:xconn/xconn.dart";

class TrackingPeer implements Peer {
  TrackingPeer(this.handle);

  final int handle;
  final closed = Completer<void>();

  /// Holds back WAMP errors until completed.
  final errors = Completer<void>();

  @override
  Future<Object> read() async {
    final data = (await native.executeAsync("base_read", {"handle": handle}))! as Uint8List;
    // The message type follows the CBOR array header.
    if (data[1] == 8) {
      await errors.future;
    }
    return data;
  }

  @override
  Future<void> write(Object data) async {
    await native.executeAsync("base_write", {"handle": handle, "bytes": data});
  }

  @override
  Future<void> close() async {
    await native.executeAsync("base_close", {"handle": handle});
    native.execute("close", {"handle": handle});
    closed.complete();
  }
}

(TrackingPeer, Session) open(int router, String role) {
  final base =
      native.execute("connect_base", {
            "handle": router,
            "realm": "local",
            "authid": "",
            "authrole": role,
            "serializer": "cbor",
            "out_queue_size": 2,
          })!
          as Map;
  final peer = TrackingPeer(base["handle"] as int);
  final details = SessionDetails(base["session_id"] as int, "local", "", role);
  return (peer, Session(PeerBaseSession(peer, details, CBORSerializer())));
}

(TrackingPeer, WeakReference<Session>) abandon(int router) {
  final (peer, session) = open(router, "anonymous");
  return (peer, WeakReference(session));
}

/// Remove the last handler while another request is pending, and only then let that request fail.
Future<WeakReference<Session>> abandonFailed(int router, {required bool subscribe}) async {
  final (peer, session) = open(router, "member");
  Future<Result?> handler(Invocation invocation) async => null;
  final registration = await session.register("allowed", handler).send();
  final removed = session.unregister(registration);
  final pending = subscribe ? session.subscribe("denied", (_) {}).send() : session.register("denied", handler).send();
  final failed = pending.then((_) => false, onError: (_) => true);
  await removed;
  peer.errors.complete();
  if (!await failed) {
    throw StateError("The pending request did not fail");
  }
  return WeakReference(session);
}

/// Keep only the registration ID, because a [Registration] refers to its session.
Future<(WeakReference<Session>, int)> abandonCallee(Router router) async {
  final session = await router.connect("realm", "callee", "trusted");
  final registration = await session.register("echo", (invocation) async => Result(args: invocation.args)).send();
  return (WeakReference(session), registration.registrationID);
}

Future<WeakReference<Session>> abandonSubscriber(Router router, void Function(Event) handler) async {
  final session = await router.connect("realm", "subscriber", "trusted");
  await session.subscribe("events", handler).send();
  return WeakReference(session);
}

/// Keep the session, and refer weakly to an object that only its handler uses.
Future<(Session, WeakReference<Object>)> serve(Router router) async {
  final session = await router.connect("realm", "server", "trusted");
  final used = Object();
  await session.register("used", (invocation) async => Result(args: [used.hashCode])).send();
  return (session, WeakReference(used));
}

Future<void> unregister(WeakReference<Session> reference, int id) async {
  final session = reference.target!;
  await session.unregister(Registration(id, session));
}

bool retained(WeakReference<Object> reference) => reference.target != null;

Future<void> main() async {
  final router = (native.execute("router_new", {"realm": "local"})! as Map)["handle"] as int;
  final client = HttpClient();
  try {
    final (peer, reference) = abandon(router);
    final service = (await Service.getInfo()).serverUri!;
    Future<Map> rpc(String method, [Map<String, String>? parameters]) async {
      final request = await client.getUrl(service.resolve(method).replace(queryParameters: parameters));
      final response = await request.close();
      final result = jsonDecode(await response.transform(utf8.decoder).join()) as Map;
      if (result["error"] != null) {
        throw StateError("VM service: ${result['error']}");
      }
      return result["result"] as Map;
    }

    final vm = await rpc("getVM");
    final isolate = (vm["isolates"] as List).singleWhere((value) => (value as Map)["name"] == "main") as Map;
    Future<void> collect() async {
      await rpc("getAllocationProfile", {"isolateId": isolate["id"] as String, "gc": "true"});
      await Future<void>.delayed(const Duration(milliseconds: 50));
    }

    Future<bool> collected(WeakReference<Object> reference) async {
      for (var attempt = 0; attempt < 20 && retained(reference); attempt++) {
        await collect();
      }
      return !retained(reference);
    }

    if (!await collected(reference)) {
      throw StateError("Idle session is still strongly retained by its reader");
    }
    await peer.closed.future.timeout(const Duration(seconds: 3));
    print("Idle session collected and transport closed");

    native.execute("role_add", {
      "handle": router,
      "realm": "local",
      "name": "member",
      "permissions": [
        {"uri": "allowed", "register": true},
      ],
    });
    for (final subscribe in [false, true]) {
      if (!await collected(await abandonFailed(router, subscribe: subscribe))) {
        throw StateError("Session is still retained after a failed ${subscribe ? "subscription" : "registration"}");
      }
    }
    print("Sessions with failed requests collected");

    final local = Router();
    await local.addRealm("realm");
    final received = StreamController<Object?>();
    final (callee, registration) = await abandonCallee(local);
    final subscriber = await abandonSubscriber(local, (event) => received.add(event.args.single));
    for (var attempt = 0; attempt < 5; attempt++) {
      await collect();
    }
    final caller = await local.connect("realm", "caller", "trusted");
    final result = await caller.call("echo").arg("hello").send();
    await caller.publish("events").arg("hello").send();
    if (result.args.single != "hello" || await received.stream.first.timeout(const Duration(seconds: 3)) != "hello") {
      throw StateError("Session with handlers did not serve them");
    }
    await received.close();
    await caller.close();
    print("Sessions with handlers kept serving");

    await unregister(callee, registration);
    if (!await collected(callee)) {
      throw StateError("Session is still retained after its last handler was removed");
    }
    final (server, handler) = await serve(local);
    await collect();
    if (!retained(handler)) {
      throw StateError("Handler of a connected session was released");
    }
    await local.close();
    if (!await collected(handler)) {
      throw StateError("Handler is still retained after its session was disconnected");
    }
    await server.close();
    if (!await collected(subscriber)) {
      throw StateError("Session is still retained after it was disconnected");
    }
    print("Sessions without handlers or a connection collected");
  } finally {
    client.close(force: true);
    native.execute("close", {"handle": router});
  }
}
