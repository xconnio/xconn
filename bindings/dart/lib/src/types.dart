import "dart:async";
import "dart:typed_data";

import "package:xconn/auth.dart";
import "package:xconn/messages.dart";
import "package:xconn/serializers.dart";
import "package:xconn/src/payload.dart";
import "package:xconn/src/rpc_streams.dart";
import "package:xconn/src/session.dart";

abstract class BaseSession {
  int get id;

  String get realm;

  String get authid;

  String get authrole;

  Serializer get serializer;

  Future<Object> read();

  Future<void> write(Object payload);

  Future<Message> readMessage();

  Future<void> writeMessage(Message msg);

  Future<void> close();
}

class PeerBaseSession implements BaseSession {
  PeerBaseSession(this._peer, this._details, this._serializer);

  final Peer _peer;
  final SessionDetails _details;
  final Serializer _serializer;

  @override
  int get id => _details.sessionID;

  @override
  String get realm => _details.realm;

  @override
  String get authid => _details.authid;

  @override
  String get authrole => _details.authrole;

  @override
  Serializer get serializer => _serializer;

  @override
  Future<Object> read() => _peer.read();

  @override
  Future<void> write(Object payload) => _peer.write(payload);

  @override
  Future<Message> readMessage() async {
    final payload = await read();
    return _serializer.deserialize(payload);
  }

  @override
  Future<void> writeMessage(Message msg) async {
    final payload = _serializer.serialize(msg);
    await write(payload);
  }

  @override
  Future<void> close() => _peer.close();
}

abstract class Peer {
  Future<Object> read();

  Future<void> write(Object data);

  Future<void> close();
}

class Result with PayloadAccess {
  Result({
    List<dynamic>? args,
    Map<String, dynamic>? kwargs,
    Map<String, dynamic>? details,
    Future<RPCStream> Function(Object?)? openStream,
  }) : args = args ?? [],
       kwargs = kwargs ?? {},
       details = details ?? {},
       _openStream = openStream;

  factory Result.create(List<dynamic> args, [Map<String, dynamic>? kwargs]) => Result(args: args, kwargs: kwargs);

  final Future<RPCStream> Function(Object?)? _openStream;

  Future<RPCStream> argStream(int index) {
    final open = _openStream;
    if (open == null) {
      throw StateError("Result has no stream transport");
    }
    RangeError.checkValidIndex(index, args);
    return open(args[index]);
  }

  bool get progress => details["progress"] == true;

  @override
  final List<dynamic> args;

  @override
  final Map<String, dynamic> kwargs;
  final Map<String, dynamic> details;
}

class Registration {
  Registration(this.registrationID, this._session);

  final int registrationID;
  final Session _session;

  Future<void> unregister() {
    return _session.unregister(this);
  }
}

/// A subscription that a guard decides on. The router supplies the identity, so the subscriber cannot forge it.
class SubscriptionGuardRequest {
  const SubscriptionGuardRequest({
    required this.topic,
    required this.sessionID,
    required this.authid,
    required this.authrole,
  });

  /// The exact topic.
  final String topic;
  final int sessionID;
  final String authid;
  final String authrole;
}

/// A declared subscription guard. It stays active if this object is dropped.
class SubscriptionGuard {
  SubscriptionGuard(this._registration);

  final Registration _registration;

  /// Stops guarding. The router rejects new subscriptions to the topics until another guard is
  /// available, and keeps approved ones.
  Future<void> remove() => _registration.unregister();
}

class Invocation with PayloadAccess {
  Invocation({
    List<dynamic>? args,
    Map<String, dynamic>? kwargs,
    Map<String, dynamic>? details,
    Future<RPCStream> Function(Object?)? openStream,
  }) : args = args ?? [],
       kwargs = kwargs ?? {},
       details = details ?? {},
       _openStream = openStream;

  final Future<RPCStream> Function(Object?)? _openStream;

  Future<RPCStream> argStream(int index) {
    final open = _openStream;
    if (open == null) {
      throw StateError("Invocation has no stream transport");
    }
    RangeError.checkValidIndex(index, args);
    return open(args[index]);
  }

  @override
  final List<dynamic> args;

  @override
  final Map<String, dynamic> kwargs;
  final Map<String, dynamic> details;

  late Function(List<dynamic>? args, Map<String, dynamic>? kwargs) sendProgress;

  final _cancellation = Completer<void>();

  /// Whether the caller cancelled this invocation or its session disconnected.
  bool get cancelled => _cancellation.isCompleted;

  /// Completes when cancellation is requested. Handlers stop their own work cooperatively.
  Future<void> get onCancel => _cancellation.future;

  /// Called by the session when an interrupt or disconnect arrives.
  void markCancelled() {
    if (!cancelled) {
      _cancellation.complete();
    }
  }
}

class Subscription {
  Subscription(this.subscriptionID, this._eventHandler, this._session);

  final int subscriptionID;
  final void Function(Event) _eventHandler;
  final Session _session;

  void Function(Event) get eventHandler => _eventHandler;

  Future<void> unsubscribe() {
    return _session.unsubscribe(this);
  }
}

class Event with PayloadAccess {
  Event({List<dynamic>? args, Map<String, dynamic>? kwargs, Map<String, dynamic>? details})
    : args = args ?? [],
      kwargs = kwargs ?? {},
      details = details ?? {};

  @override
  final List<dynamic> args;

  @override
  final Map<String, dynamic> kwargs;
  final Map<String, dynamic> details;
}

class ClientConfig {
  ClientConfig({
    IClientAuthenticator? authenticator,
    Serializer? serializer,
    this.keepAliveInterval,
    this.direct,
    this.certificateFingerprint,
    this.rootCertificates,
  }) : authenticator = authenticator ?? AnonymousAuthenticator(""),
       serializer = serializer ?? MsgPackSerializer();

  final IClientAuthenticator authenticator;
  final Serializer serializer;
  final Duration? keepAliveInterval;

  /// Raw 32-byte SHA-256 digest of the server leaf certificate.
  /// Replaces CA, hostname and validity checks. Requires TLS.
  final Uint8List? certificateFingerprint;

  /// DER certificates to trust instead of system roots. Requires TLS.
  /// Cannot be combined with [certificateFingerprint].
  final List<Uint8List>? rootCertificates;

  /// Negotiates a direct WebRTC path to the realm's edge in the background.
  /// New calls use the hub until that path is up, and again whenever it drops.
  final DirectConfig? direct;
}

/// Direct connections perform their own WAMP handshake with the edge.
/// Null [iceServers] use Google STUN; an empty list disables external servers.
class DirectConfig {
  const DirectConfig({this.authenticator, this.serializer, this.iceServers, this.connectTimeout, this.retryInterval});

  final IClientAuthenticator? authenticator;
  final Serializer? serializer;
  final List<Map<String, Object?>>? iceServers;
  final Duration? connectTimeout;
  final Duration? retryInterval;
}

enum ConnectionPath { routed, direct, closed }

/// How the router chooses between the sessions that share a procedure.
/// The default, [single], allows only one session to register it.
enum InvocationPolicy { single, first, last, roundrobin, random }

class SessionDetails {
  SessionDetails(this.sessionID, this.realm, this.authid, this.authrole);
  final int sessionID;
  final String realm;
  final String authid;
  final String authrole;
}
