import "dart:async";
import "dart:convert";
import "dart:developer";
import "dart:typed_data";

import "package:crypto/crypto.dart";
import "package:xconn/src/callbacks.dart";
import "package:xconn/src/protocol.dart";
import "package:xconn/src/types.dart";

/// The authentication methods that a router can offer.
const authMethods = ["anonymous", "ticket", "wampcra", "cryptosign"];

// Matches how long the router waits for each handshake message.
const _policyTimeout = Duration(seconds: 10);

/// Returns the key to store as [Credentials.secret] for salted WAMP-CRA.
String deriveCRAKey(String secret, String salt, {int iterations = 1000, int keyLength = 32}) =>
    utf8.decode(callNative("cra_derive", [salt, secret, iterations, keyLength])! as Uint8List);

/// A client asking to join. Nothing in it is proven yet.
class AuthRequest {
  AuthRequest._(Map<String, dynamic> request)
    : method = request["method"] as String,
      realm = request["realm"] as String,
      authid = request["authid"] as String,
      extra = fields(request["extra"]),
      ticket = request["ticket"] as String?,
      publicKey = request["public_key"] as String?;

  final String method;
  final String realm;
  final String authid;
  final Map<String, dynamic> extra;
  final String? ticket;
  final String? publicKey;
}

/// What a client must prove to join under the authid it asked for, and the role it then gets.
/// A method whose credential is missing or empty is refused.
class Credentials {
  const Credentials(
    this.authrole, {
    this.ticket,
    this.secret,
    this.salt,
    this.iterations = 1000,
    this.keyLength = 32,
    this.publicKey,
    this.anonymous = false,
  });

  final String authrole;
  final String? ticket;

  /// The WAMP-CRA secret, or the result of [deriveCRAKey] when [salt] is set.
  final String? secret;
  final String? salt;
  final int iterations;
  final int keyLength;

  /// The cryptosign public key in hex.
  final String? publicKey;
  final bool anonymous;

  Map<String, Object?>? _grant(AuthRequest request) {
    final grant = {"authid": request.authid, "authrole": authrole};
    final ticket = this.ticket ?? "";
    final secret = this.secret ?? "";
    final salt = this.salt ?? "";
    final publicKey = this.publicKey ?? "";

    return switch (request.method) {
      // Comparing digests takes the same time wherever the tickets differ.
      "ticket" when ticket.isNotEmpty && _digest(ticket) == _digest(request.ticket!) => grant,
      // Rust makes the client prove that it holds the private key.
      "cryptosign" when publicKey.isNotEmpty && publicKey.toLowerCase() == request.publicKey => grant,
      // Rust sends the challenge and verifies the signature.
      "wampcra" when secret.isNotEmpty => {
        ...grant,
        "secret": secret,
        if (salt.isNotEmpty) ...{"salt": salt, "iterations": iterations, "keylen": keyLength},
      },
      // Anyone can claim any authid here, so do not pass it on.
      "anonymous" when anonymous => {...grant, "authid": "anonymous"},
      _ => null,
    };
  }
}

Digest _digest(String ticket) => sha256.convert(utf8.encode(ticket));

/// Operations a role may use on the URIs that match.
class Permission {
  const Permission(
    this.uri, {
    this.match = "exact",
    this.call = false,
    this.register = false,
    this.publish = false,
    this.subscribe = false,
  });

  final String uri;

  /// `exact`, `prefix` or `wildcard`.
  final String match;
  final bool call;
  final bool register;
  final bool publish;
  final bool subscribe;
}

/// An operation that the role of [session] does not permit.
class AuthorizationRequest {
  AuthorizationRequest._(Map<String, dynamic> request)
    : session = SessionDetails(
        request["session_id"] as int,
        request["realm"] as String,
        request["authid"] as String,
        request["authrole"] as String,
      ),
      action = request["action"] as String,
      uri = request["uri"] as String,
      match = request["match"] as String;

  final SessionDetails session;

  /// `call`, `register`, `publish`, `subscribe`, `probe` or `history`.
  final String action;

  /// A registration or subscription covers every URI that this matches under [match].
  final String uri;
  final String match;
}

/// Internal: encode permissions for the native router.
List<Map<String, Object?>> permissionFields(List<Permission> permissions) => [
  for (final permission in permissions)
    {
      "uri": permission.uri,
      "match": permission.match,
      "call": permission.call,
      "register": permission.register,
      "publish": permission.publish,
      "subscribe": permission.subscribe,
    },
];

/// Internal: let [authenticator] decide who may join.
HostCallbacks authenticatorCallbacks(FutureOr<Credentials?> Function(AuthRequest) authenticator) =>
    _policy((value) async {
      final request = AuthRequest._(value);
      return (await authenticator(request))?._grant(request);
    });

/// Internal: let [authorizer] decide what roles do not permit.
HostCallbacks authorizerCallbacks(FutureOr<bool> Function(AuthorizationRequest) authorizer) =>
    _policy((value) async => authorizer(AuthorizationRequest._(value)));

// Anything but a valid answer denies access.
HostCallbacks _policy(Future<Object?> Function(Map<String, dynamic>) decide) => HostCallbacks((_, value) async {
  try {
    return await decide(fields(value)).timeout(_policyTimeout);
  } on Object catch (error, stack) {
    // The message may quote a credential, so log only where the error happened.
    log("Denied access because a callback failed with ${error.runtimeType}", name: "xconn", stackTrace: stack);
    return null;
  }
}, timeout: _policyTimeout);
