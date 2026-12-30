import "dart:async";
import "dart:convert";
import "dart:typed_data";

import "package:xconn/auth.dart";
import "package:xconn/messages.dart";
import "package:xconn/serializers.dart";
import "package:xconn/src/callbacks.dart";
import "package:xconn/src/native.dart" as native;
import "package:xconn/src/native_transport.dart";
import "package:xconn/src/session.dart";
import "package:xconn/src/types.dart";

String serializerName(Serializer serializer) => switch (serializer) {
  JSONSerializer() => "json",
  CBORSerializer() => "cbor",
  MsgPackSerializer() => "msgpack",
  _ => throw UnsupportedError("Custom serializers must extend a built-in codec"),
};

bool customSerializer(Serializer serializer) =>
    serializer.runtimeType != JSONSerializer &&
    serializer.runtimeType != CBORSerializer &&
    serializer.runtimeType != MsgPackSerializer;

Object? serializerCallback(Serializer serializer, String method, Object? value) {
  switch (method) {
    case "serialize":
      return serializer.serialize(toMessage((value! as List).cast<Object?>()));
    case "deserialize":
      final bytes = value! as Uint8List;
      return serializer.deserialize(serializer is JSONSerializer ? utf8.decode(bytes) : bytes).marshal();
    default:
      throw StateError("Unexpected serializer callback $method");
  }
}

/// Shares secure multiplexed connections across clients on one network.
class TransportPool extends NativeTransportResource {
  factory TransportPool({Uint8List? certificateFingerprint, List<Uint8List>? rootCertificates}) {
    final response = native.execute("transport_pool_new", {
      "certificate_fingerprint": ?certificateFingerprint,
      "root_certificates": ?rootCertificates,
    });
    return TransportPool._(fields(response)["handle"] as int);
  }

  TransportPool._(super.handle);
}

class Client {
  Client({ClientConfig? config, this.transportPool}) : _config = config ?? ClientConfig();

  final ClientConfig _config;
  final TransportPool? transportPool;

  /// Timing out this returned Future also releases the underlying connection attempt.
  Future<Session> connect(String url, String realm) {
    final explicitTrust = _config.certificateFingerprint != null || _config.rootCertificates != null;
    return connectNative(this, explicitTrust ? "connect_tls" : "connect", {
      "uri": url,
      "transport_pool": ?transportPool?.handle,
      "realm": realm,
      "certificate_fingerprint": ?_config.certificateFingerprint,
      "root_certificates": ?_config.rootCertificates,
    });
  }

  static HostCallbacks _callbacks(IClientAuthenticator authenticator, Serializer serializer) => HostCallbacks((
    method,
    value,
  ) {
    if (method == "authenticate") {
      final challenge = fields(value);
      final response = authenticator.authenticate(Challenge(challenge["method"] as String, fields(challenge["extra"])));
      return {"signature": response.signature, "extra": response.extra};
    }

    return serializerCallback(serializer, method, value);
  });

  static Map<String, Object?> _identity(
    IClientAuthenticator authenticator,
    Serializer serializer,
    HostCallbacks callbacks,
  ) => {
    "auth": {
      "method": authenticator.authMethod,
      "authid": authenticator.authID,
      "extra": authenticator.authExtra ?? <String, Object?>{},
      "callback": callbacks.handle,
    },
    "serializer": customSerializer(serializer)
        ? {"name": serializerName(serializer), "callback": callbacks.handle, "static": true}
        : serializerName(serializer),
  };

  Future<void> _startDirect(Session session, DirectConfig direct) async {
    final authenticator = direct.authenticator ?? _config.authenticator;
    final serializer = direct.serializer ?? _config.serializer;
    final callbacks = _callbacks(authenticator, serializer);
    try {
      final response = await native.executeAsync("webrtc_peer_start", {
        "session": nativeSessionHandle(session),
        ..._identity(authenticator, serializer, callbacks),
        if (direct.connectTimeout != null)
          "connect_timeout": direct.connectTimeout!.inMicroseconds / Duration.microsecondsPerSecond,
        if (direct.retryInterval != null)
          "retry_interval": direct.retryInterval!.inMicroseconds / Duration.microsecondsPerSecond,
        if (direct.iceServers != null) "ice_servers": direct.iceServers,
      });
      final handle = response == null ? null : fields(response)["handle"];
      if (handle is! int) {
        throw UnsupportedError("direct paths are not supported by this runtime");
      }
      await attachDirect(session, handle, callbacks);
    } on Object catch (error) {
      await callbacks.close();
      directFailed(session, error);
      rethrow;
    }
  }

  Future<Session> _connect(
    String method,
    Map<String, Object?> request,
    _ConnectionAttempt attempt,
    Session Function(Map<String, dynamic>, HostCallbacks?)? sessionFactory,
  ) async {
    final serializer = _config.serializer;
    final callbacks = _callbacks(_config.authenticator, serializer);
    var retained = false;

    try {
      final operation = native.NativeOperation(method, {
        ...request,
        ..._identity(_config.authenticator, serializer, callbacks),
        if (_config.direct case final direct?) "direct": {"ice_servers": ?direct.iceServers},
        if (_config.keepAliveInterval != null)
          "ping_interval": _config.keepAliveInterval!.inMicroseconds / Duration.microsecondsPerSecond,
      });
      attempt.operation = operation;
      final response = fields(await operation.future);
      attempt.connectionHandle = response["connection"] as int?;
      if (attempt.cancelled) {
        native.execute("close", {"handle": response["handle"]});
        if (attempt.connectionHandle != null) {
          native.execute("close", {"handle": attempt.connectionHandle});
        }
        throw StateError("Connection attempt cancelled");
      }

      retained = customSerializer(serializer);
      final session =
          sessionFactory?.call(response, retained ? callbacks : null) ??
          Session.fromNative(response, callbacks: retained ? callbacks : null);
      attempt.session = session;
      if (method == "connect" || method == "connect_tls") {
        configureDirect(session, _startDirect);
        if (_config.direct != null) {
          session.enableDirect(_config.direct!).ignore();
        }
      } else if (_config.direct != null) {
        directFailed(session, "direct paths are not supported for this transport");
      }
      return session;
    } on Object {
      if (callbacks.failure != null) {
        Error.throwWithStackTrace(callbacks.failure!, callbacks.failureStack!);
      }

      rethrow;
    } finally {
      if (!retained) {
        await callbacks.close();
      }
    }
  }
}

Future<Session> connectAnonymous(String uri, String realm) => Client().connect(uri, realm);

Future<Session> connectTicket(String uri, String realm, String authid, String ticket) =>
    Client(config: ClientConfig(authenticator: TicketAuthenticator(authid, ticket))).connect(uri, realm);

Future<Session> connectCRA(String uri, String realm, String authid, String secret) =>
    Client(config: ClientConfig(authenticator: WAMPCRAAuthenticator(authid, secret))).connect(uri, realm);

Future<Session> connectCryptosign(String uri, String realm, String authid, String privateKey) =>
    Client(config: ClientConfig(authenticator: CryptoSignAuthenticator(authid, privateKey))).connect(uri, realm);

/// Internal adapter entry point; public callers use transport connection methods.
Future<T> connectNative<T extends Session>(
  Client client,
  String method,
  Map<String, Object?> request, {
  Session Function(Map<String, dynamic>, HostCallbacks?)? sessionFactory,
}) {
  final attempt = _ConnectionAttempt();
  return CancellableFuture<T>(
    client._connect(method, request, attempt, sessionFactory).then((session) => session as T),
    attempt.cancel,
  );
}

class _ConnectionAttempt {
  native.NativeOperation? operation;
  int? connectionHandle;
  Session? session;
  bool cancelled = false;

  void cancel() {
    cancelled = true;
    operation?.cancel();
    if (connectionHandle != null) {
      native.execute("close", {"handle": connectionHandle});
    }
    session?.close().ignore();
  }
}
