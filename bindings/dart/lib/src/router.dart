import "dart:async";

import "package:xconn/serializers.dart";
import "package:xconn/src/callbacks.dart" show fields;
import "package:xconn/src/client.dart";
import "package:xconn/src/native.dart" as native;
import "package:xconn/src/native_transport.dart";
import "package:xconn/src/session.dart";
import "package:xconn/src/types.dart";

// A listener serves until it is closed, so the garbage collector must not finalize it or its router.
final _openListeners = <RouterListener>{};

// Collecting a router closes it, so each local session keeps its router alive.
final _sessionRouters = Expando<Router>();

/// Accepts clients for a [Router] until it or the router is closed.
class RouterListener extends NativeTransportResource {
  RouterListener._(Map<String, dynamic> response, this._router)
    : address = response["address"] as String,
      super(response["handle"] as int) {
    _openListeners.add(this);
  }

  final Router _router;

  /// The bound address, with the actual port if port 0 was requested.
  final String address;
  Future<void>? _closing;

  /// Disconnects this listener's clients and completes once its port is free.
  @override
  Future<void> close() => _closing ??= () async {
    try {
      await request("close");
    } finally {
      await super.close();
      _openListeners.remove(this);
    }
  }();
}

/// An embedded router and its realms, backed by the shared Rust runtime.
class Router extends NativeTransportResource {
  factory Router() => Router._(fields(native.execute("router_new"))["handle"] as int);

  Router._(super.handle);

  /// Calls to [listen] that may have bound a port without a [RouterListener] to close yet.
  final _starting = <Future<void>>{};
  Future<void>? _closing;

  /// Adds a realm. [meta] enables its session meta procedures and events.
  Future<void> addRealm(
    String name, {
    bool meta = false,
    bool discloseCaller = false,
    bool disclosePublisher = false,
  }) async {
    await request("realm_add", {
      "realm": name,
      "config": {"meta": meta, "disclose_caller": discloseCaller, "disclose_publisher": disclosePublisher},
    });
  }

  Future<bool> hasRealm(String name) async => (await request("realm_has", {"realm": name}))! as bool;

  /// Removes one name of a realm and disconnects the realm's sessions.
  Future<void> removeRealm(String name) async {
    await request("realm_remove", {"realm": name});
  }

  /// Makes [alias] another name for [realm].
  Future<void> addAlias(String realm, String alias) async {
    await request("realm_alias", {"realm": realm, "alias": alias});
  }

  /// Connects a session in this process, without opening a port.
  /// The router trusts [authid] and [authrole] without authentication.
  /// Timing out this returned Future also releases the session.
  Future<Session> connect(String realm, String authid, String authrole, {Serializer? serializer}) {
    if (_closing != null) {
      return Future.error(StateError("Router closed"));
    }
    return connectNative(
      Client(config: ClientConfig(serializer: serializer)),
      "connect_internal",
      {"handle": handle, "realm": realm, "authid": authid, "authrole": authrole},
      sessionFactory: (response, callbacks) {
        final session = Session.fromNative(response, callbacks: callbacks);
        _sessionRouters[session] = this;
        return session;
      },
    );
  }

  /// Accepts clients on [address], such as `127.0.0.1:8080`. Port 0 picks a free port.
  /// The [transport] is `websocket`, `rawsocket` or `yamux`.
  Future<RouterListener> listen(String address, [String transport = "websocket"]) async {
    final started = Completer<void>();
    _starting.add(started.future);
    try {
      final response = fields(await request("listen", {"address": address, "transport": transport}));
      final listener = RouterListener._(response, this);
      if (_closing != null) {
        await listener.close();
        throw StateError("Router closed while starting a listener");
      }
      return listener;
    } finally {
      _starting.remove(started.future);
      started.complete();
    }
  }

  /// Removes the router's realms and closes its listeners. Completes once their ports are free.
  @override
  Future<void> close() => _closing ??= () async {
    await super.close();
    await Future.wait([
      ..._starting,
      for (final listener in _openListeners)
        if (listener._router == this) listener.close(),
    ]);
  }();
}
