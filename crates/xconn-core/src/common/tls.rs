//! Client TLS settings. iOS validates certificates with Apple's trust store and verifier.
use crate::Error;
use rustls::ClientConfig;
use std::sync::Arc;

/// Trusts the system's certificate authorities.
pub(crate) fn system_config() -> Result<ClientConfig, Error> {
    let builder = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|error| Error::new(error.to_string()))?;

    #[cfg(target_os = "ios")]
    {
        use rustls_platform_verifier::BuilderVerifierExt;
        builder
            .with_platform_verifier()
            .map(|builder| builder.with_no_client_auth())
            .map_err(|error| Error::new(error.to_string()))
    }
    #[cfg(not(target_os = "ios"))]
    {
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(trusted_certificates());
        Ok(builder.with_root_certificates(roots).with_no_client_auth())
    }
}

#[cfg(not(target_os = "ios"))]
fn trusted_certificates() -> Vec<rustls::pki_types::CertificateDer<'static>> {
    #[cfg(target_os = "android")]
    if std::env::var_os("SSL_CERT_FILE").is_none() && std::env::var_os("SSL_CERT_DIR").is_none() {
        // Android 14+ updates system roots through Conscrypt's APEX module.
        // Older devices keep them in the system partition. openssl-probe's
        // Android default is Termux-specific and does not discover either store.
        let certificates = android_certificates(&[
            std::path::Path::new("/apex/com.android.conscrypt/cacerts"),
            std::path::Path::new("/system/etc/security/cacerts"),
        ]);
        if !certificates.is_empty() {
            return certificates;
        }
    }

    rustls_native_certs::load_native_certs().certs
}

#[cfg(any(target_os = "android", test))]
fn android_certificates(directories: &[&std::path::Path]) -> Vec<rustls::pki_types::CertificateDer<'static>> {
    for directory in directories {
        let certificates = rustls_native_certs::load_certs_from_paths(None, Some(directory)).certs;
        if !certificates.is_empty() {
            return certificates;
        }
    }
    Vec::new()
}

#[cfg(test)]
mod android_tests {
    use super::android_certificates;
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Stores(PathBuf);

    impl Stores {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let root = std::env::temp_dir().join(format!(
                "xconn-android-roots-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&root).unwrap();
            Self(root)
        }

        fn certificate(&self, name: &str) -> (PathBuf, Vec<u8>) {
            let directory = self.0.join(name);
            std::fs::create_dir_all(&directory).unwrap();
            let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()])
                .unwrap()
                .cert;
            // Android root files use OpenSSL hash names, not a .pem extension.
            std::fs::write(directory.join("01234567.0"), certificate.pem()).unwrap();
            (directory, certificate.der().to_vec())
        }
    }

    impl Drop for Stores {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn android_prefers_the_updated_conscrypt_store() {
        let stores = Stores::new();
        let (apex, certificate) = stores.certificate("apex");
        let (system, _) = stores.certificate("system");
        let loaded = android_certificates(&[&apex, &system]);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].as_ref(), certificate);
    }

    #[test]
    fn android_falls_back_to_the_legacy_store() {
        let stores = Stores::new();
        let apex = stores.0.join("missing-apex");
        let (system, certificate) = stores.certificate("system");
        let loaded = android_certificates(&[&apex, &system]);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].as_ref(), certificate);
    }

    #[test]
    fn android_skips_empty_or_invalid_certificate_stores() {
        let stores = Stores::new();
        let apex = stores.0.join("apex");
        std::fs::create_dir_all(&apex).unwrap();
        std::fs::write(apex.join("not-a-certificate.0"), "invalid").unwrap();
        let (system, certificate) = stores.certificate("system");
        let loaded = android_certificates(&[&apex, &system]);
        assert_eq!(loaded[0].as_ref(), certificate);
        assert!(android_certificates(&[&apex]).is_empty());
    }
}

pub(crate) use verifier::certificate_config;
#[cfg(any(feature = "quic", feature = "webtransport", feature = "yamux"))]
pub(crate) use verifier::client_config;
#[cfg(all(feature = "quic", feature = "yamux"))]
pub(crate) use verifier::is_loopback;

mod verifier {
    use crate::Error;
    use rustls::{
        ClientConfig, DigitallySignedStruct, SignatureScheme,
        client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        crypto::CryptoProvider,
        pki_types::{CertificateDer, ServerName, UnixTime},
    };
    use std::sync::Arc;

    #[cfg(any(feature = "quic", feature = "webtransport", feature = "yamux"))]
    /// Trusts the system's certificate authorities, or any certificate for a loopback `host`.
    /// Loopback traffic stays on this machine, and routers there use self-signed certificates.
    pub(crate) fn client_config(host: &str) -> Result<ClientConfig, Error> {
        if !is_loopback(host) {
            return super::system_config();
        }
        certificate_config(None)
    }

    pub(crate) fn certificate_config(fingerprint: Option<[u8; 32]>) -> Result<ClientConfig, Error> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        Ok(ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|error| Error::new(error.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(CertificateVerifier { provider, fingerprint }))
            .with_no_client_auth())
    }

    #[cfg(any(feature = "quic", feature = "webtransport", feature = "yamux"))]
    /// Whether `host` names this machine: `localhost` or a loopback address. A `.localhost` name
    /// doesn't count: some resolvers send it to DNS, which may answer with any address.
    pub(crate) fn is_loopback(host: &str) -> bool {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    }

    /// Only default loopback trust omits the pin. Both paths verify possession of the key.
    #[derive(Debug)]
    struct CertificateVerifier {
        provider: Arc<CryptoProvider>,
        fingerprint: Option<[u8; 32]>,
    }

    impl ServerCertVerifier for CertificateVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            use sha2::{Digest, Sha256};
            if let Some(pin) = self.fingerprint
                && Sha256::digest(end_entity.as_ref())[..] != pin
            {
                return Err(rustls::Error::General("server certificate fingerprint mismatch".into()));
            }
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.provider.signature_verification_algorithms.supported_schemes()
        }
    }

    #[cfg(all(test, any(feature = "quic", feature = "webtransport", feature = "yamux")))]
    mod tests {
        use super::is_loopback;

        #[test]
        fn recognizes_loopback_hosts() {
            for host in ["localhost", "LocalHost", "127.0.0.1", "127.8.0.1", "::1", "[::1]"] {
                assert!(is_loopback(host), "{host}");
            }
            for host in [
                "app.localhost",
                "example.com",
                "localhost.example.com",
                "10.0.0.1",
                "::2",
                "0.0.0.0",
            ] {
                assert!(!is_loopback(host), "{host}");
            }
        }
    }
}
