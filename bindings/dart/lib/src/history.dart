import "package:xconn/src/exception.dart";
import "package:xconn/src/payload.dart";

/// An event kept by the router. The publisher fields are null unless the publisher was disclosed.
class HistoricalEvent with PayloadAccess {
  HistoricalEvent({
    required this.publication,
    required this.topic,
    required this.timestamp,
    this.args = const [],
    this.kwargs = const {},
    this.publisher,
    this.publisherAuthid,
    this.publisherAuthrole,
  });

  factory HistoricalEvent.fromNative(Object? value) {
    if (value case {
      "publication": final int publication,
      "topic": final String topic,
      "timestamp": final String timestamp,
    }) {
      return HistoricalEvent(
        publication: publication,
        topic: topic,
        timestamp: DateTime.parse(timestamp),
        args: (value["args"] as List?) ?? const [],
        kwargs: (value["kwargs"] as Map?)?.cast() ?? const {},
        publisher: value["publisher"] as int?,
        publisherAuthid: value["publisher_authid"] as String?,
        publisherAuthrole: value["publisher_authrole"] as String?,
      );
    }
    throw ProtocolError("invalid event history result");
  }

  final int publication;
  final String topic;

  /// When the router received the publication, in UTC with millisecond precision.
  final DateTime timestamp;

  @override
  final List<dynamic> args;

  @override
  final Map<String, dynamic> kwargs;

  /// The publisher's session ID.
  final int? publisher;
  final String? publisherAuthid;
  final String? publisherAuthrole;
}
