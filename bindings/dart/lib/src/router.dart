import "dart:async";
import "dart:convert";
import "dart:typed_data";

import "package:xconn/serializers.dart";
import "package:xconn/src/callbacks.dart";
import "package:xconn/src/client.dart";
import "package:xconn/src/native.dart" as native;
import "package:xconn/src/native_transport.dart";
import "package:xconn/src/router_auth.dart";
import "package:xconn/src/session.dart";
import "package:xconn/src/types.dart";

// A listener serves until it is closed, so the garbage collector must not finalize it or its router.
final _openListeners = <RouterListener>{};

// Collecting a router closes it, so each local session keeps its router alive.
final _sessionRouters = Expando<Router>();

/// Decodes each PEM block with this [label] to DER.
List<Uint8List> _decodePem(String name, String pem, String label) {
  final blocks = RegExp("-----BEGIN ($label)-----(.*?)-----END \\1-----", dotAll: true).allMatches(pem);
  try {
    final der = [for (final block in blocks) base64.decode(block[2]!.replaceAll(RegExp(r"\s"), ""))];
    // A block without an end is a truncated file.
    if (der.isNotEmpty && der.length == RegExp("-----BEGIN $label-----").allMatches(pem).length) {
      return der;
    }
  } on FormatException {
    // Its message quotes the input, which may be a private key.
  }
  throw ArgumentError("$name must be complete PEM data, and a private key must not be encrypted");
}

Map<String, Object?> _identity(String certificate, String privateKey) => {
  "certificates": _decodePem("certificate", certificate, "CERTIFICATE"),
  "private_key": _decodePem("privateKey", privateKey, "(?:RSA |EC )?PRIVATE KEY").first,
};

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
  /// The [authenticator] returns what a client of a listener must prove, or null to reject it.
  /// Without one, every client joins as `anonymous`. The [methods] are those to offer clients:
  /// `ticket`, `wampcra`, `cryptosign` and `anonymous` by default.
  factory Router({FutureOr<Credentials?> Function(AuthRequest)? authenticator, List<String>? methods}) {
    if (methods != null) {
      if (authenticator == null) {
        throw ArgumentError("methods require an authenticator");
      }
      if (methods.isEmpty || !methods.every(authMethods.contains)) {
        throw ArgumentError.value(methods, "methods", "must be some of ${authMethods.join(", ")}");
      }
    }
    return Router._(
      fields(native.execute("router_new"))["handle"] as int,
      authenticator == null ? null : authenticatorCallbacks(authenticator),
      methods == null ? authMethods : List.unmodifiable(methods),
    );
  }

  Router._(super.handle, this._authenticator, this._methods);

  final HostCallbacks? _authenticator;
  final List<String> _methods;

  /// The authorizer of each realm name. Aliases share it.
  final _authorizers = <String, HostCallbacks>{};

  /// The latest unfinished change to each realm name.
  final _changes = <String, Future<void>>{};

  /// Runs [change] after earlier changes to [names], so that [_authorizers] matches the native realms.
  Future<void> _change(List<String> names, Future<void> Function() change) {
    final earlier = [for (final name in names) ?_changes[name]];
    final result = earlier.isEmpty ? change() : Future.wait(earlier).then((_) => change());
    late final Future<void> finished;
    void finish() => _changes.removeWhere((_, latest) => identical(latest, finished));
    finished = result.then((_) => finish(), onError: (_) => finish());
    for (final name in names) {
      _changes[name] = finished;
    }
    return result;
  }

  /// Calls to [listen] that may have bound a port without a [RouterListener] to close yet.
  final _starting = <Future<void>>{};
  Future<void>? _closing;

  /// Adds a realm. [meta] enables its session meta procedures and events.
  ///
  /// The roles `trusted` and `anonymous` may do everything unless you pass [roles] or an
  /// [authorizer]. The authorizer decides about operations that the roles do not permit.
  Future<void> addRealm(
    String name, {
    bool meta = false,
    bool discloseCaller = false,
    bool disclosePublisher = false,
    Map<String, List<Permission>>? roles,
    FutureOr<bool> Function(AuthorizationRequest)? authorizer,
  }) => _change([name], () async {
    final callbacks = authorizer == null ? null : authorizerCallbacks(authorizer);
    try {
      await request("realm_add", {
        "realm": name,
        "config": {
          "meta": meta,
          "disclose_caller": discloseCaller,
          "disclose_publisher": disclosePublisher,
          if (roles != null || callbacks != null) "default_roles": false,
          if (roles != null)
            "roles": [
              for (final MapEntry(key: role, value: permissions) in roles.entries)
                {"name": role, "permissions": permissionFields(permissions)},
            ],
          if (callbacks != null) ...{"callback": callbacks.handle, "message": false},
        },
      });
    } on Object {
      await callbacks?.close();
      rethrow;
    }
    if (callbacks != null) {
      _authorizers[name] = callbacks;
      if (_closing != null) {
        await callbacks.close();
      }
    }
  });

  Future<bool> hasRealm(String name) async => (await request("realm_has", {"realm": name}))! as bool;

  /// Removes one name of a realm and disconnects the realm's sessions.
  Future<void> removeRealm(String name) => _change([name], () async {
    await request("realm_remove", {"realm": name});
    final authorizer = _authorizers.remove(name);
    // An alias may still use it.
    if (authorizer != null && !_authorizers.containsValue(authorizer)) {
      await authorizer.close();
    }
  });

  /// Makes [alias] another name for [realm].
  Future<void> addAlias(String realm, String alias) => _change([realm, alias], () async {
    await request("realm_alias", {"realm": realm, "alias": alias});
    if (_authorizers[realm] case final authorizer?) {
      _authorizers[alias] = authorizer;
    }
  });

  /// Adds a role to [realm] that may do only what [permissions] list.
  Future<void> addRole(String realm, String name, List<Permission> permissions) async {
    await request("role_add", {"realm": realm, "name": name, "permissions": permissionFields(permissions)});
  }

  Future<bool> hasRole(String realm, String name) async =>
      (await request("role_has", {"realm": realm, "name": name}))! as bool;

  /// Removes a role. Its sessions keep the subscriptions and registrations they already have.
  Future<void> removeRole(String realm, String name) async {
    await request("role_remove", {"realm": realm, "name": name});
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
  Future<RouterListener> listen(String address, [String transport = "websocket"]) =>
      _listen("listen", {"address": address, "transport": transport});

  /// Accepts QUIC clients on [address], such as `127.0.0.1:8080`, over UDP.
  ///
  /// The PEM [certificate] may hold a whole chain, with the router's own certificate first.
  /// The PEM [privateKey] belongs to that first certificate.
  Future<RouterListener> listenQuic(String address, {required String certificate, required String privateKey}) async =>
      _listen("quic_listen", {"address": address, ..._identity(certificate, privateKey)});

  /// Accepts WebTransport clients on [address] that request [path]. Other paths are refused.
  /// See [listenQuic] for the other parameters.
  Future<RouterListener> listenWebTransport(
    String address, {
    required String certificate,
    required String privateKey,
    String path = "/",
  }) async => _listen("webtransport_listen", {"address": address, "path": path, ..._identity(certificate, privateKey)});

  Future<RouterListener> _listen(String method, Map<String, Object?> options) async {
    final started = Completer<void>();
    _starting.add(started.future);
    try {
      final response = fields(
        await request(method, {
          ...options,
          if (_authenticator != null) "server_auth": {"methods": _methods, "callback": _authenticator.handle},
        }),
      );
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
      if (_authenticator != null) _authenticator.close(),
      for (final authorizer in _authorizers.values) authorizer.close(),
      ..._starting,
      for (final listener in _openListeners)
        if (listener._router == this) listener.close(),
    ]);
  }();
}
