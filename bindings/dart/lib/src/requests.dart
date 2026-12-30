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
