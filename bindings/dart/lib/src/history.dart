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
    final event = value! as Map;
    return HistoricalEvent(
      publication: event["publication"] as int,
      topic: event["topic"] as String,
      timestamp: DateTime.parse(event["timestamp"] as String),
      args: event["args"] as List? ?? const [],
      kwargs: (event["kwargs"] as Map?)?.cast() ?? const {},
      publisher: event["publisher"] as int?,
      publisherAuthid: event["publisher_authid"] as String?,
      publisherAuthrole: event["publisher_authrole"] as String?,
    );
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
