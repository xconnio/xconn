import "package:xconn/xconn.dart";

Future<void> main() async {
  final auth = CryptoSignAuthenticator("native-assets", "11" * 32);
  if (auth.authExtra?["pubkey"] is! String) {
    throw StateError("Native cryptosign did not return a public key");
  }

  final router = Router();
  try {
    await router.addRealm("realm1");
    if (!await router.hasRealm("realm1")) {
      throw StateError("Embedded router did not add a realm");
    }
  } finally {
    await router.close();
  }
  print("Bundled Rust native asset loaded");
}
