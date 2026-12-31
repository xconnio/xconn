// Fluent builders retain the established request chaining API.
// ignore_for_file: avoid_positional_boolean_parameters, avoid_returning_this

part of "session.dart";

/// A request is one operation, even when its Future has multiple listeners.
abstract class _Request<T> implements Future<T> {
  Future<T>? _completion;
  bool _streaming = false;

  Future<T> _run();

  Future<T> send() {
    if (_streaming) {
      return Future<T>.error(StateError("Request already started with stream()"));
    }
    return _completion ??= Future<T>.sync(_run);
  }

  void _startStream() {
    if (_streaming || _completion != null) {
      throw StateError("Request already started");
    }
    _streaming = true;
  }

  @override
  Stream<T> asStream() => send().asStream();

  @override
  Future<T> catchError(Function onError, {bool Function(Object error)? test}) => send().catchError(onError, test: test);

  @override
  Future<R> then<R>(FutureOr<R> Function(T value) onValue, {Function? onError}) =>
      send().then(onValue, onError: onError);

  @override
  Future<T> timeout(Duration timeLimit, {FutureOr<T> Function()? onTimeout}) =>
      send().timeout(timeLimit, onTimeout: onTimeout);

  @override
  Future<T> whenComplete(FutureOr<void> Function() action) => send().whenComplete(action);
}

class CallRequest extends _Request<Result> {
  CallRequest(this.procedure, {this.session});

  final String procedure;
  Session? session;

  List<dynamic>? _args;
  Map<String, dynamic>? _kwargs;
  Map<String, dynamic>? _options;

  List<dynamic>? get arguments => _args;
  Map<String, dynamic>? get keywordArguments => _kwargs;
  Map<String, dynamic>? get requestOptions => _options;

  CallRequest arg(Object? value) {
    (_args ??= []).add(value);
    return this;
  }

  CallRequest args(List<dynamic> values) {
    (_args ??= []).addAll(values);
    return this;
  }

  CallRequest kwarg(String key, Object? value) {
    (_kwargs ??= {})[key] = value;
    return this;
  }

  CallRequest kwargs(Map<String, dynamic> values) {
    (_kwargs ??= {}).addAll(values);
    return this;
  }

  CallRequest option(String key, Object? value) {
    (_options ??= {})[key] = value;
    return this;
  }

  CallRequest options(Map<String, dynamic> values) {
    (_options ??= {}).addAll(values);
    return this;
  }

  /// Asks the router to end the call with `wamp.error.timeout` after [limit], rounded up to a millisecond.
  /// Zero sets no limit. This is separate from [timeout], which limits how long this Future waits.
  CallRequest callTimeout(Duration limit) {
    if (limit.isNegative) {
      throw ArgumentError.value(limit, "limit", "must not be negative");
    }

    return option("timeout", (limit.inMicroseconds / Duration.microsecondsPerMillisecond).ceil());
  }

  Future<Call> stream({
    bool progressiveInput = false,
    bool progressiveResults = true,
    int bufferSize = 32,
    Duration? timeout,
  }) {
    final sess = session;

    if (sess == null) {
      throw StateError("CallRequest is not attached to a session");
    }

    if (bufferSize < 1 || bufferSize > 65536) {
      throw RangeError.range(bufferSize, 1, 65536, "bufferSize");
    }

    if (timeout != null && timeout.isNegative) {
      throw ArgumentError.value(timeout, "timeout", "must not be negative");
    }

    _startStream();
    return sess._openStream(
      this,
      progressiveInput: progressiveInput,
      progressiveResults: progressiveResults,
      bufferSize: bufferSize,
      timeout: timeout,
    );
  }

  @override
  Future<Result> _run() {
    final sess = session;

    if (sess == null) {
      throw StateError("CallRequest is not attached to a session");
    }

    return sess._executeCall(this);
  }
}

class RegisterRequest extends _Request<Registration> {
  RegisterRequest(this.procedure, this.handler, {this.session});

  final String procedure;
  final Future<Result?> Function(Invocation) handler;
  Session? session;

  Map<String, dynamic>? _options;

  Map<String, dynamic>? get requestOptions => _options;

  RegisterRequest option(String key, Object? value) {
    (_options ??= {})[key] = value;
    return this;
  }

  RegisterRequest options(Map<String, dynamic> values) {
    (_options ??= {}).addAll(values);
    return this;
  }

  /// Registers for every procedure that starts with the URI.
  RegisterRequest prefix() {
    return option("match", "prefix");
  }

  /// Registers for every procedure that matches the URI, in which an empty component matches any.
  RegisterRequest wildcard() {
    return option("match", "wildcard");
  }

  /// Lets several sessions register the procedure and chooses which one gets each call.
  /// Every session must use the same [policy].
  RegisterRequest invoke(InvocationPolicy policy) {
    return option("invoke", policy.name);
  }

  @override
  Future<Registration> _run() {
    final sess = session;

    if (sess == null) {
      throw StateError("RegisterRequest is not attached to a session");
    }

    return sess._executeRegister(this);
  }
}

class PublishRequest extends _Request<void> {
  PublishRequest(this.topic, {this.session});

  final String topic;
  Session? session;

  List<dynamic>? _args;
  Map<String, dynamic>? _kwargs;
  Map<String, dynamic>? _options;

  List<dynamic>? get arguments => _args;
  Map<String, dynamic>? get keywordArguments => _kwargs;
  Map<String, dynamic>? get requestOptions => _options;

  PublishRequest arg(Object? value) {
    (_args ??= []).add(value);
    return this;
  }

  PublishRequest args(List<dynamic> values) {
    (_args ??= []).addAll(values);
    return this;
  }

  PublishRequest kwarg(String key, Object? value) {
    (_kwargs ??= {})[key] = value;
    return this;
  }

  PublishRequest kwargs(Map<String, dynamic> values) {
    (_kwargs ??= {}).addAll(values);
    return this;
  }

  PublishRequest option(String key, Object? value) {
    (_options ??= {})[key] = value;
    return this;
  }

  PublishRequest options(Map<String, dynamic> values) {
    (_options ??= {}).addAll(values);
    return this;
  }

  /// Asks the router to confirm the event, so that a refused publish throws an error.
  PublishRequest acknowledge(bool value) {
    return option("acknowledge", value);
  }

  /// Whether to leave out this session if it subscribes to the topic, which is the default.
  PublishRequest excludeMe(bool value) {
    return option("exclude_me", value);
  }

  /// Asks the router to tell subscribers who published the event.
  PublishRequest discloseMe(bool value) {
    return option("disclose_me", value);
  }

  @override
  Future<void> _run() {
    final sess = session;

    if (sess == null) {
      throw StateError("PublishRequest is not attached to a session");
    }

    return sess._executePublish(this);
  }
}

class SubscribeRequest extends _Request<Subscription> {
  SubscribeRequest(this.topic, this.handler, {this.session});

  final String topic;
  final void Function(Event) handler;
  Session? session;

  Map<String, dynamic>? _options;

  Map<String, dynamic>? get requestOptions => _options;

  SubscribeRequest option(String key, Object? value) {
    (_options ??= {})[key] = value;
    return this;
  }

  SubscribeRequest options(Map<String, dynamic> values) {
    (_options ??= {}).addAll(values);
    return this;
  }

  /// Subscribes to every topic that starts with the URI.
  SubscribeRequest prefix() {
    return option("match", "prefix");
  }

  /// Subscribes to every topic that matches the URI, in which an empty component matches any.
  SubscribeRequest wildcard() {
    return option("match", "wildcard");
  }

  @override
  Future<Subscription> _run() {
    final sess = session;

    if (sess == null) {
      throw StateError("SubscribeRequest is not attached to a session");
    }

    return sess._executeSubscribe(this);
  }
}

/// Reads the events the router kept for a topic. An event must match every filter set.
class HistoryRequest extends _Request<List<HistoricalEvent>> {
  HistoryRequest(this.topic, {this.session});

  final String topic;
  Session? session;

  final _filters = <String, Object>{};

  HistoryRequest _filter(String key, Object value) {
    _filters[key] = value;
    return this;
  }

  HistoryRequest _timeFilter(String key, DateTime value) => _filter(key, value.toUtc().toIso8601String());

  /// Returns at most this many events.
  HistoryRequest limit(int value) => _filter("limit", value);

  /// Whether to return the newest events first.
  HistoryRequest reverse(bool value) => _filter("reverse", value);

  /// Returns events published at or after [time].
  HistoryRequest fromTime(DateTime time) => _timeFilter("from_time", time);

  /// Returns events published after [time].
  HistoryRequest afterTime(DateTime time) => _timeFilter("after_time", time);

  /// Returns events published before [time].
  HistoryRequest beforeTime(DateTime time) => _timeFilter("before_time", time);

  /// Returns events published at or before [time].
  HistoryRequest untilTime(DateTime time) => _timeFilter("until_time", time);

  /// Returns the event with this publication ID and later ones.
  HistoryRequest fromPublication(int id) => _filter("from_publication", id);

  /// Returns events later than this publication ID.
  HistoryRequest afterPublication(int id) => _filter("after_publication", id);

  /// Returns events earlier than this publication ID.
  HistoryRequest beforePublication(int id) => _filter("before_publication", id);

  /// Returns the event with this publication ID and earlier ones.
  HistoryRequest untilPublication(int id) => _filter("until_publication", id);

  @override
  Future<List<HistoricalEvent>> _run() {
    final sess = session;

    if (sess == null) {
      throw StateError("HistoryRequest is not attached to a session");
    }

    return sess._executeHistory(this);
  }
}

/// Chooses what to probe a URI for.
class ProbeBuilder {
  ProbeBuilder._(this._session, this._uri);

  final Session _session;
  final String _uri;

  /// Looks for a callee that a call to this procedure can reach, including this session.
  ProbeRequest callees() => ProbeRequest._(_session, _uri, "callees");

  /// Looks for another session subscribed to this topic, directly or by a pattern.
  ProbeRequest subscribers() => ProbeRequest._(_session, _uri, "subscribers");
}

/// Asks the router whether a procedure has a callee or a topic has another subscriber.
/// Awaiting it checks the current state. Sessions can come and go at any time, so treat the answer as a hint.
class ProbeRequest extends _Request<bool> {
  ProbeRequest._(this._session, this._uri, this._kind);

  // How many updates of a watch can wait to be read. The call fails if there are more.
  static const _bufferSize = 65536;

  final Session _session;
  final String _uri;
  final String _kind;

  CallRequest _call() => _session.call("io.xconn.probe").args([_uri, _kind]);

  static bool _available(Result result) {
    if (result.args case [final bool available]) {
      return available;
    }
    throw ProtocolError("invalid probe result");
  }

  /// Unlike other requests, asks again each time it is awaited, because the answer changes.
  @override
  Future<bool> send() => _run();

  @override
  Future<bool> _run() async => _available(await _call().send());

  /// Completes once there is a callee or subscriber, immediately if there already is.
  /// Throws a [TimeoutException] after [timeout], or a [ProtocolError] if the session disconnects first.
  Future<void> wait({Duration? timeout}) async {
    final updates = StreamIterator(watch());
    Future<void> found() async {
      while (await updates.moveNext()) {
        if (updates.current) {
          return;
        }
      }
      throw ProtocolError("session disconnected");
    }

    try {
      await (timeout == null ? found() : found().timeout(timeout));
    } finally {
      await updates.cancel();
    }
  }

  /// Emits whether there is a callee or subscriber, then a change whenever the first one arrives or the
  /// last one leaves. Changes that are undone while the subscription is paused are skipped, which includes
  /// the time an `await for` spends in its body.
  /// Canceling the subscription ends the watch, and the stream closes when the session disconnects.
  Stream<bool> watch() {
    late final StreamController<bool> controller;
    Call? call;
    var canceled = false;
    bool? latest;
    bool? reported;

    void report() {
      if (latest != reported) {
        reported = latest;
        controller.add(latest!);
      }
    }

    Future<Result?> receive(Call call) async {
      try {
        return await call.receive();
      } on Object {
        // Once the watch is open, only a lost session or a cancellation ends it.
        if (latest == null) {
          rethrow;
        }
        return null;
      }
    }

    Future<void> run() async {
      try {
        final opened = call = await _call().kwarg("watch", true).stream(bufferSize: _bufferSize);
        while (!canceled) {
          final result = await receive(opened);
          if (canceled || result == null) {
            break;
          }
          if (!result.progress) {
            throw ProtocolError("the router did not keep the watch open");
          }
          latest = _available(result);
          if (!controller.isPaused) {
            report();
          }
        }
        if (!canceled) {
          report();
        }
      } on Object catch (error, stack) {
        if (!canceled) {
          controller.addError(error, stack);
        }
      } finally {
        await call?.cancel();
        await controller.close();
      }
    }

    controller = StreamController<bool>(
      onListen: () => unawaited(run()),
      onResume: report,
      onCancel: () async {
        canceled = true;
        await call?.cancel();
      },
    );
    return controller.stream;
  }
}

/// Declares a subscription guard. It guards one exact topic unless [prefix] or [wildcard] is set.
/// It fails if the role may not guard the whole pattern, or an active guard overlaps it.
class GuardRequest extends _Request<SubscriptionGuard> {
  GuardRequest._(this._session, this._topic, this._handler);

  final Session _session;
  final String _topic;
  final FutureOr<bool> Function(SubscriptionGuardRequest) _handler;
  String _match = "exact";

  /// Guards every topic that starts with the URI.
  GuardRequest prefix() {
    _match = "prefix";
    return this;
  }

  /// Guards every topic that matches the URI, in which an empty component matches any.
  GuardRequest wildcard() {
    _match = "wildcard";
    return this;
  }

  Future<Result> _decide(Invocation invocation) async {
    if (invocation.kwargs case {
      "topic": final String topic,
      "session": final int sessionID,
      "authid": final String authid,
      "authrole": final String authrole,
    }) {
      final request = SubscriptionGuardRequest(topic: topic, sessionID: sessionID, authid: authid, authrole: authrole);
      return Result(args: [await _handler(request)]);
    }
    throw ApplicationError("wamp.error.invalid_argument");
  }

  @override
  Future<SubscriptionGuard> _run() async => SubscriptionGuard(
    await _session.register("io.xconn.guard.subscription.$_topic", _decide).option("match", _match),
  );
}
