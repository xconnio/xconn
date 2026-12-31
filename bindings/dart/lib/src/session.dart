import "dart:async";
import "dart:convert";
import "dart:typed_data";

import "package:xconn/serializers.dart";
import "package:xconn/src/call.dart";
import "package:xconn/src/callbacks.dart";
import "package:xconn/src/client.dart";
import "package:xconn/src/discovery.dart";
import "package:xconn/src/exception.dart";
import "package:xconn/src/history.dart";
import "package:xconn/src/native.dart" as native;
import "package:xconn/src/rpc_streams.dart";
import "package:xconn/src/types.dart";

part "requests.dart";

Result resultFromNative(Object? value, {Session? session, int? path}) {
  final response = fields(value);
  final args = (response["args"] as List?)?.cast<Object?>();
  final kwargs = (response["kwargs"] as Map?)?.cast<String, Object?>();
  if (session != null && path != null && path != session._handle) {
    session._receivedOn([...?args, ...?kwargs?.values], path, 0);
  }
  return Result(
    args: args,
    kwargs: kwargs,
    details: (response["details"] as Map?)?.cast<String, Object?>(),
    openStream: session == null ? null : (reference) => session._accept(path ?? session._handle, reference),
  );
}

class Session {
  factory Session(BaseSession base) {
    var closedBase = false;
    Future<void> closeBase() async {
      if (!closedBase) {
        closedBase = true;
        await base.close();
      }
    }

    final callbacks = HostCallbacks((method, value) async {
      switch (method) {
        case "peer_read":
          final payload = await base.read();
          return payload is String ? utf8.encode(payload) : payload;
        case "peer_write":
          await base.write(base.serializer is JSONSerializer ? utf8.decode(value! as List<int>) : value!);
          return null;
        case "peer_close":
          await closeBase();
          return null;
        default:
          return serializerCallback(base.serializer, method, value);
      }
    });

    try {
      final name = serializerName(base.serializer);
      final response = fields(
        native.execute("session_from_peer", {
          "session_id": base.id,
          "realm": base.realm,
          "authid": base.authid,
          "authrole": base.authrole,
          "authmethod": "",
          "authextra": <String, Object?>{},
          "callback": callbacks.handle,
          "serializer": customSerializer(base.serializer)
              ? {"name": name, "callback": callbacks.handle, "static": true}
              : name,
        }),
      );
      return Session.fromNative(response, callbacks: callbacks, closeBase: closeBase);
    } on Object {
      unawaited(callbacks.close());
      rethrow;
    }
  }

  Session.fromNative(Map<String, dynamic> response, {HostCallbacks? callbacks, Future<void> Function()? closeBase})
    : transport = response["transport"] as String?,
      _handle = response["handle"] as int,
      _id = response["session_id"] as int {
    _cleanup = _SessionCleanup(_handle, callbacks, closeBase);
    _finalizer.attach(this, _cleanup, detach: this);
    _reader = _readEvents(WeakReference(this), _handle);
  }

  static final _finalizer = Finalizer<_SessionCleanup>((cleanup) {
    cleanup.close().ignore();
  });

  // The reader holds its session weakly, so keep connected sessions with handlers from being collected.
  static final _serving = <Session>{};

  void _updateServing() {
    if (_connected && (_registrations.isNotEmpty || _eventsByToken.isNotEmpty)) {
      _serving.add(this);
    } else {
      _serving.remove(this);
    }
  }

  late final _SessionCleanup _cleanup;
  final int _handle;
  final int _id;
  final String? transport;
  late final Future<void> _reader;
  final _invocations = <int, Invocation>{};
  final _offered = Expando<int>();
  final _received = Expando<int>();
  bool _offeredDirect = false;
  bool _connected = true;
  Future<void>? _closing;

  void Function()? _onDisconnect;
  int _token = 0;
  final _registrations = <int, Future<Result?> Function(Invocation)>{};
  final _registrationTokens = <int, int>{};
  final _eventsByToken = <int, void Function(Event)>{};
  final _subscriptions = <Subscription, int>{};

  Discovery discovery(String prefix) => Discovery(_handle, prefix);

  int get id => _id;

  bool get isConnected => _connected;

  // Preserve the established onDisconnect(callback) method.
  // ignore: use_setters_to_change_properties
  void onDisconnect(void Function() callback) {
    _onDisconnect = callback;
  }

  Future<Object?> _request(String method, [Map<String, Object?> value = const {}]) =>
      native.executeAsync(method, {"handle": _handle, ...value});

  Future<Object?> _requestOn(int path, String method, Map<String, Object?> value) =>
      native.executeAsync(method, {"handle": path, ...value});

  Future<int> _select(String procedure) async {
    final direct = _cleanup.direct;
    if (direct == null) {
      return _handle;
    }
    try {
      return fields(
            await native.executeAsync("webrtc_peer_select", {"handle": direct, "procedure": procedure}),
          )["handle"]
          as int;
    } on ProtocolError {
      return _handle;
    }
  }

  // Stream references must travel on the session that offered them.
  // Synchronous without a direct manager, so routed calls keep their submission order.
  FutureOr<int> _pathFor(String procedure, List<dynamic>? args, Map<String, dynamic>? kwargs) {
    if (_cleanup.direct == null && !_offeredDirect) {
      return _handle;
    }
    return _offeredIn([...?args, ...?kwargs?.values], 0) ?? _select(procedure);
  }

  void _receivedOn(Iterable<Object?> values, int path, int depth) {
    if (depth > 4) {
      return;
    }
    for (final value in values) {
      if (value is Map) {
        if (value.length == 1 && value[r"$s"] is int) {
          _received[value] = path;
        } else {
          _receivedOn(value.values, path, depth + 1);
        }
      } else if (value is List && value is! TypedData) {
        _receivedOn(value, path, depth + 1);
      }
    }
  }

  int? _offeredIn(Iterable<Object?> values, int depth) {
    if (depth > 4) {
      return null;
    }
    for (final value in values) {
      final path = switch (value) {
        Map() => _offered[value] ?? _offeredIn(value.values, depth + 1),
        TypedData() => null,
        List() => _offeredIn(value, depth + 1),
        _ => null,
      };
      if (path != null) {
        return path;
      }
    }
    return null;
  }

  Future<void> Function(Session, DirectConfig)? _startDirect;
  Future<void>? _startingDirect;
  final _managerReady = StreamController<void>.broadcast();

  void _finishDirectSetup() {
    unawaited(_managerReady.close());
  }

  /// Start direct negotiation using this session's client credentials by default.
  /// Concurrent requests share one manager. Calls remain routed until it connects.
  Future<void> enableDirect([DirectConfig config = const DirectConfig()]) {
    if (!_connected || _closing != null) {
      throw StateError("Session is closed");
    }
    final start = _startDirect;
    if (start == null) {
      throw UnsupportedError("Direct paths are not supported for this transport");
    }
    if (_cleanup.direct != null) {
      return Future.value();
    }
    return _startingDirect ??= start(this, config).whenComplete(() => _startingDirect = null);
  }

  /// Emit the current path, subsequent changes, and finally [ConnectionPath.closed].
  Stream<ConnectionPath> get pathChanges => Stream<ConnectionPath>.multi((controller) {
    native.NativeOperation? pending;
    StreamSubscription<void>? waiting;
    Future<void> watch() async {
      final direct = _cleanup.direct;
      ConnectionPath? previous;
      try {
        while (_connected && direct != null && controller.hasListener) {
          pending = native.NativeOperation(previous == null ? "webrtc_peer_status" : "webrtc_peer_path_change", {
            "handle": direct,
            if (previous != null) "after": previous.name,
          });
          final status = fields(await pending!.future);
          previous = ConnectionPath.values.byName(status["path"] as String);
          if (previous == ConnectionPath.closed) {
            break;
          }
          controller.add(previous);
        }
      } on Object catch (error, stack) {
        if (_connected && _closing == null && controller.hasListener) {
          controller.addError(error, stack);
        }
      } finally {
        if (controller.hasListener) {
          controller.add(ConnectionPath.closed);
          unawaited(controller.close());
        }
      }
    }

    controller.onCancel = () async {
      pending?.cancel();
      await waiting?.cancel();
    };
    if (_connected && _cleanup.direct == null) {
      controller.add(ConnectionPath.routed);
      waiting = _managerReady.stream.listen(null, onDone: watch);
    } else {
      unawaited(watch());
    }
  }).distinct();

  /// The path that new calls use.
  Future<ConnectionPath> path() async {
    final direct = _cleanup.direct;
    if (direct == null) {
      return _connected ? ConnectionPath.routed : ConnectionPath.closed;
    }
    try {
      final status = fields(await native.executeAsync("webrtc_peer_status", {"handle": direct}));
      return ConnectionPath.values.byName(status["path"] as String);
    } on ProtocolError {
      return ConnectionPath.closed;
    }
  }

  /// The last failed direct negotiation, cleared once one succeeds.
  Future<String?> directError() async {
    final direct = _cleanup.direct;
    if (direct == null || _cleanup.closing) {
      return _cleanup.directFailure;
    }
    try {
      return await native.executeAsync("webrtc_peer_error", {"handle": direct}) as String?;
    } on ProtocolError catch (error) {
      return error.message;
    }
  }

  // Only the weak owner crosses the queue await. An idle reader must not keep an
  // abandoned Session alive and prevent its finalizer from releasing the handle.
  static Future<void> _readEvents(WeakReference<Session> owner, int handle) async {
    try {
      while (_isReading(owner)) {
        final value = await native.executeAsync("next_event", {"handle": handle});
        if (value == null) {
          break;
        }
        _dispatch(owner, fields(value));
      }
    } on Exception {
      // Rust closes this queue when a transport is lost or the session closes.
    } finally {
      _disconnected(owner);
    }
  }

  static bool _isReading(WeakReference<Session> owner) => owner.target?._connected ?? false;

  static void _dispatch(WeakReference<Session> owner, Map<String, dynamic> event) {
    final session = owner.target;
    if (session == null) {
      return;
    }
    if (event["kind"] == "invocation") {
      unawaited(session._invoke(event));
    } else if (event["kind"] == "interrupt") {
      session._invocations.remove(event["id"])?.markCancelled();
    } else if (event["kind"] == "event") {
      session._deliverEvent(event);
    }
  }

  void _deliverEvent(Map<String, dynamic> event) {
    final result = resultFromNative(event);
    try {
      _eventsByToken[event["token"]]?.call(Event(args: result.args, kwargs: result.kwargs, details: result.details));
    } on Object catch (error, stack) {
      Zone.current.handleUncaughtError(error, stack);
    }
  }

  static void _disconnected(WeakReference<Session> owner) {
    final session = owner.target;
    if (session == null) {
      return;
    }
    session
      .._connected = false
      .._finishDirectSetup()
      .._registrations.clear()
      .._updateServing();
    for (final invocation in session._invocations.values) {
      invocation.markCancelled();
    }
    session._invocations.clear();
    session._cleanup.close().ignore();
    session._onDisconnect?.call();
  }

  Future<void> _invoke(Map<String, dynamic> event) async {
    final reply = <String, Object?>{"id": event["id"]};

    try {
      final handler = _registrations[event["token"]];

      if (handler == null) {
        throw ApplicationError("wamp.error.canceled");
      }

      final payload = resultFromNative(event);
      var progress = Future<void>.value();
      final invocation =
          Invocation(
              args: payload.args,
              kwargs: payload.kwargs,
              details: payload.details,
              openStream: openStreamArgument,
            )
            ..sendProgress = (List<dynamic>? args, Map<String, dynamic>? kwargs) {
              final sent = progress.then((_) async {
                await _request("invocation_progress", {"id": event["id"], "args": args, "kwargs": kwargs});
              });
              progress = sent;
              // The handler may use the original fire-and-forget calling convention.
              sent.ignore();
              return sent;
            };
      final id = event["id"] as int;
      _invocations[id] = invocation;
      Result? result;

      try {
        result = await handler(invocation);
      } finally {
        try {
          await progress;
        } finally {
          _invocations.remove(id);
        }
      }

      if (invocation.cancelled) {
        return;
      }

      reply.addAll(await _invocationReply(invocation, result));
    } on ApplicationError catch (error) {
      reply["error"] = {"uri": error.message, "args": error.args, "kwargs": error.kwargs};
    } on Object catch (error) {
      reply["error"] = {
        "uri": "wamp.error.runtime_error",
        "args": [error.toString()],
      };
    }

    try {
      await _request("reply", reply);
    } on Exception {
      // Cancellation can remove an invocation before its Dart handler returns.
    }
  }

  Future<Map<String, Object?>> _invocationReply(Invocation invocation, Result? result) async {
    final intermediateInput = result == null && invocation.details["progress"] == true;
    final progressiveResult = result?.details["progress"] == true;

    if (intermediateInput || progressiveResult) {
      if (result != null) {
        await invocation.sendProgress(result.args, result.kwargs);
      }
      return {
        "error": {"uri": "io.xconn.no_result"},
      };
    }

    return {"args": result?.args ?? const [], "kwargs": result?.kwargs ?? const <String, Object?>{}};
  }

  /// Offer a byte stream before passing its reference as an RPC argument.
  /// With [procedure], the stream is offered on the path that call will use.
  /// Calls carrying the returned reference stay on that path; a copy of it does not.
  Future<({Object reference, RPCStream stream})> offerStream({String? procedure}) async {
    final path = procedure == null ? _handle : await _select(procedure);
    final response = fields(await _requestOn(path, "rpc_stream_offer", const {}));
    final reference = response["reference"]! as Object;
    if (reference is Map) {
      _offered[reference] = path;
      _offeredDirect |= path != _handle;
    }
    return (reference: reference, stream: RPCStream.fromNative(response["handle"] as int));
  }

  /// Open an RPC stream reference received in a result or invocation.
  /// Pass the received object itself; a copy of a direct-path reference opens on the hub.
  /// `Result.openStream` always uses the path its result arrived on.
  Future<RPCStream> openStreamArgument(Object? reference) =>
      _accept(reference is Map ? _received[reference] ?? _handle : _handle, reference);

  Future<RPCStream> _accept(int path, Object? reference) async {
    final response = fields(await _requestOn(path, "rpc_stream_accept", {"reference": reference}));
    return RPCStream.fromNative(response["handle"] as int);
  }

  CallRequest call(String procedure) => CallRequest(procedure, session: this);

  RegisterRequest register(String procedure, Future<Result?> Function(Invocation) invocationHandler) =>
      RegisterRequest(procedure, invocationHandler, session: this);

  PublishRequest publish(String topic) => PublishRequest(topic, session: this);

  SubscribeRequest subscribe(String topic, void Function(Event) eventHandler) =>
      SubscribeRequest(topic, eventHandler, session: this);

  /// Prepares a read of a topic's event history. It needs no subscription.
  HistoryRequest history(String topic) => HistoryRequest(topic, session: this);

  /// Prepares a check for callees or subscribers. It needs the probe permission on the URI.
  ProbeBuilder probe(String uri) => ProbeBuilder._(this, uri);

  /// Prepares a guard that decides who may subscribe to a topic. The session's role needs the guard
  /// permission on it. Only a [handler] that returns true allows the subscription.
  /// The guard lasts until it is removed or the session disconnects.
  GuardRequest guardSubscription(String topic, FutureOr<bool> Function(SubscriptionGuardRequest) handler) =>
      GuardRequest._(this, topic, handler);

  Future<Call> _openStream(
    CallRequest request, {
    bool progressiveInput = false,
    bool progressiveResults = true,
    int bufferSize = 32,
    Duration? timeout,
  }) async {
    final selected = _pathFor(request.procedure, request.arguments, request.keywordArguments);
    final path = selected is int ? selected : await selected;
    final response = fields(
      await _requestOn(path, "stream_open", {
        "uri": request.procedure,
        "args": request.arguments,
        "kwargs": request.keywordArguments,
        "options": request.requestOptions,
        "progressive_input": progressiveInput,
        "progressive_results": progressiveResults,
        "buffer_size": bufferSize,
        "timeout": timeout == null ? null : timeout.inMicroseconds / Duration.microsecondsPerSecond,
      }),
    );
    return Call.fromNative(response["handle"] as int, session: this, path: path);
  }

  Future<Registration> _executeRegister(RegisterRequest req) =>
      _register(req.procedure, req.handler, options: req.requestOptions);

  Future<void> _executePublish(PublishRequest req) =>
      _publish(req.topic, args: req.arguments, kwargs: req.keywordArguments, options: req.requestOptions);

  Future<Subscription> _executeSubscribe(SubscribeRequest req) =>
      _subscribe(req.topic, req.handler, options: req.requestOptions);

  Future<Result> _executeCall(CallRequest request) async {
    final selected = _pathFor(request.procedure, request.arguments, request.keywordArguments);
    final path = selected is int ? selected : await selected;
    return resultFromNative(
      await _requestOn(path, "call", {
        "uri": request.procedure,
        "args": request.arguments,
        "kwargs": request.keywordArguments,
        "options": request.requestOptions,
      }),
      session: this,
      path: path,
    );
  }

  Future<List<HistoricalEvent>> _executeHistory(HistoryRequest request) async {
    // Publications stay on the hub, so its router has the history even while a direct path is active.
    final result = resultFromNative(
      await _request("call", {
        "uri": "io.xconn.history",
        "args": [request.topic],
        "kwargs": request._filters,
      }),
    );
    if (result.args case [final List<Object?> events]) {
      return events.map(HistoricalEvent.fromNative).toList();
    }
    throw ProtocolError("invalid event history result");
  }

  Future<Registration> _register(
    String procedure,
    Future<Result?> Function(Invocation) invocationHandler, {
    Map<String, dynamic>? options,
  }) async {
    final token = ++_token;
    _registrations[token] = invocationHandler;

    try {
      final response = fields(await _request("register", {"uri": procedure, "options": options, "token": token}));
      final id = response["id"] as int;
      _registrationTokens[id] = token;
      _updateServing();
      return Registration(id, this);
    } on Object {
      _registrations.remove(token);
      _updateServing();
      rethrow;
    }
  }

  Future<void> unregister(Registration registration) async {
    await _request("unregister", {"id": registration.registrationID});
    _registrations.remove(_registrationTokens.remove(registration.registrationID));
    _updateServing();
  }

  Future<Subscription> _subscribe(
    String topic,
    void Function(Event) eventHandler, {
    Map<String, dynamic>? options,
  }) async {
    final token = ++_token;
    _eventsByToken[token] = eventHandler;

    try {
      final response = fields(await _request("subscribe", {"uri": topic, "options": options, "token": token}));
      final subscription = Subscription(response["id"] as int, eventHandler, this);
      _subscriptions[subscription] = token;
      _updateServing();
      return subscription;
    } on Object {
      _eventsByToken.remove(token);
      _updateServing();
      rethrow;
    }
  }

  Future<void> unsubscribe(Subscription subscription) async {
    final tokens = _subscriptions[subscription];

    if (tokens == null) {
      return;
    }

    await _request("unsubscribe", {"id": subscription.subscriptionID, "token": tokens});
    _subscriptions.remove(subscription);
    _eventsByToken.remove(tokens);
    _updateServing();
  }

  Future<void> _publish(
    String topic, {
    List<dynamic>? args,
    Map<String, dynamic>? kwargs,
    Map<String, dynamic>? options,
  }) async {
    await _request("publish", {"uri": topic, "args": args, "kwargs": kwargs, "options": options});
  }

  Future<void> close() => _closing ??= _close();

  Future<void> _close() async {
    try {
      if (_connected) {
        await _request("leave").timeout(const Duration(seconds: 10));
      }
    } finally {
      _finalizer.detach(this);
      await _cleanup.close();
      await _reader;
      _registrations.clear();
      _registrationTokens.clear();
      _eventsByToken.clear();
      _subscriptions.clear();
    }
  }
}

// This token must never retain its Session: it is held by the GC finalizer.
class _SessionCleanup {
  _SessionCleanup(this.handle, this.callbacks, this.closeBase);

  final int handle;
  final HostCallbacks? callbacks;
  final Future<void> Function()? closeBase;
  int? direct;
  HostCallbacks? directCallbacks;
  String? directFailure;
  Future<void>? _closing;

  bool get closing => _closing != null;

  Future<void> close() => _closing ??= _close();

  static Future<void> closeDirect(int direct, HostCallbacks? callbacks) async {
    try {
      native.execute("close", {"handle": direct});
    } finally {
      await callbacks?.close();
    }
  }

  Future<void> _close() async {
    try {
      if (direct != null) {
        await closeDirect(direct!, directCallbacks);
      }
    } finally {
      try {
        native.execute("close", {"handle": handle});
      } finally {
        try {
          await closeBase?.call();
        } finally {
          await callbacks?.close();
        }
      }
    }
  }
}

/// Internal bridge access for transport adapters; not exported by the public barrel.
int nativeSessionHandle(Session session) => session._handle;

/// Internal: allow an existing routed session to start its own direct manager.
void configureDirect(Session session, Future<void> Function(Session, DirectConfig) start) {
  session._startDirect = start;
}

/// Internal: the session owns the direct path manager and closes it before the hub.
/// Returns false, after releasing the manager, when the session is already closing.
Future<bool> attachDirect(Session session, int direct, HostCallbacks callbacks) async {
  final cleanup = session._cleanup;
  if (cleanup.closing || session._closing != null || !session._connected) {
    await _SessionCleanup.closeDirect(direct, callbacks);
    return false;
  }
  cleanup
    ..direct = direct
    ..directCallbacks = callbacks
    ..directFailure = null;
  session._finishDirectSetup();
  return true;
}

/// Internal: direct negotiation could not start; the session stays routed.
void directFailed(Session session, Object error) {
  session._cleanup.directFailure = error is ProtocolError ? error.message : error.toString();
}
