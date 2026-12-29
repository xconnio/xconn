import "package:xconn/src/callbacks.dart" show fields;
import "package:xconn/src/native.dart" as native;
import "package:xconn/src/native_transport.dart";

/// An embedded router and its realms, backed by the shared Rust runtime.
class Router extends NativeTransportResource {
  factory Router() => Router._(fields(native.execute("router_new"))["handle"] as int);

  Router._(super.handle);

  /// Adds a realm. [meta] enables its session meta procedures and events.
  Future<void> addRealm(
    String name, {
    bool meta = false,
    bool discloseCaller = false,
    bool disclosePublisher = false,
  }) async {
    await request("realm_add", {
      "realm": name,
      "config": {"meta": meta, "disclose_caller": discloseCaller, "disclose_publisher": disclosePublisher},
    });
  }

  Future<bool> hasRealm(String name) async => (await request("realm_has", {"realm": name}))! as bool;

  /// Removes one name of a realm and disconnects the realm's sessions.
  Future<void> removeRealm(String name) async {
    await request("realm_remove", {"realm": name});
  }

  /// Makes [alias] another name for [realm].
  Future<void> addAlias(String realm, String alias) async {
    await request("realm_alias", {"realm": realm, "alias": alias});
  }
}
