import "dart:convert";
import "dart:io";

import "package:test/test.dart";

/// Runs the xconn CLI, because embedded routers in Dart cannot keep event history or require guards.
/// Returns its WebSocket and RawSocket addresses.
Future<(String, String)> startRouter(String binary, String config) async {
  final directory = await Directory.systemTemp.createTemp("xconn-router-");
  addTearDown(() => directory.delete(recursive: true));
  final file = File("${directory.path}/router.yaml");
  await file.writeAsString(config);
  final router = await Process.start(binary, ["serve", "-c", file.path]);
  addTearDown(() async {
    router.kill();
    await router.exitCode;
  });

  final output = StringBuffer();
  await router.stderr.transform(utf8.decoder).transform(const LineSplitter()).firstWhere((line) {
    output.writeln(line);
    return line.contains("Router ready");
  }, orElse: () => fail("router did not start: $output"));
  String address(String scheme) => RegExp("$scheme://[\\d.:]+").firstMatch(output.toString())![0]!;
  return (address("ws"), address("rs"));
}
