/// Whether this network allows direct (UDP hole-punched) connections.
library;

import "package:xconn/src/native.dart" as native;

class Report {
  Report._(Map fields)
    : server = fields["server"] as String,
      local = fields["local"] as String,
      public = fields["public"] as String?,
      rtt = switch (fields["rtt_ms"]) {
        final int ms => Duration(milliseconds: ms),
        _ => null,
      },
      second = fields["second"] as String?,
      secondPublic = fields["second_public"] as String?,
      nat = fields["nat"] as String,
      direct = fields["direct"] as String;

  final String server;
  final String local;

  /// Null when the server never answered, usually because UDP is blocked.
  final String? public;
  final Duration? rtt;
  final String? second;
  final String? secondPublic;

  /// none, endpoint-independent, endpoint-dependent or unknown.
  final String nat;

  /// likely, unlikely or unknown.
  final String direct;

  bool get udpBlocked => public == null;
}

/// Asks one or two STUN servers, Google's and Cloudflare's by default, and compares the answers.
Future<Report> probe([List<String> servers = const []]) async =>
    Report._((await native.executeAsync("stun_probe", {"servers": servers}))! as Map);
