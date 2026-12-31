import "dart:async";
import "dart:convert";

import "package:xconn/xconn.dart";

/// Answers every call with the same arguments, and the goodbye.
class AnsweringPeer implements Peer {
  AnsweringPeer(this.args);

  final List<Object?> args;
  final _replies = StreamController<Object>();
  late final _reader = StreamIterator(_replies.stream);

  @override
  Future<Object> read() async => await _reader.moveNext() ? _reader.current : throw StateError("closed");

  @override
  Future<void> write(Object data) async {
    final message = jsonDecode(data is String ? data : utf8.decode(data as List<int>)) as List;
    _replies.add(
      jsonEncode(switch (message) {
        [48, final int id, ...] => [50, id, <String, Object>{}, args],
        _ => [6, <String, Object>{}, "wamp.close.goodbye_and_out"],
      }),
    );
  }

  @override
  Future<void> close() async => unawaited(_replies.close());
}
