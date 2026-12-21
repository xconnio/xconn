use super::{Result, certificate_check::CertificateCheck};
use base64::{Engine, engine::general_purpose::STANDARD};
use clap::Args;
use rustls::{
    CertificateError, ClientConfig, RootCertStore,
    client::WebPkiServerVerifier,
    pki_types::{CertificateDer, ServerName, pem::PemObject},
};
use std::{io::ErrorKind, path::PathBuf, sync::Arc, time::Duration};
use url::{Position, Url};
use xconn::{
    Serializer,
    wampproto::authenticators::authenticator::ClientAuthenticator,
    {
        auto,
        client::Client,
        joiner::{WebSocketJoiner, join},
        quic,
        rawsocket::{BoxStream, client_handshake},
        session::Session,
        webtransport, yamux,
    },
};

#[derive(Args)]
pub(crate) struct Trust {
    /// Trust certificates from this PEM file in addition to the system roots.
    #[arg(long, value_name = "PATH", conflicts_with = "cert_hash")]
    ca_cert: Option<PathBuf>,
    /// Verify a WebTransport certificate by its base64 SHA-256 fingerprint.
    #[arg(long, value_name = "BASE64")]
    cert_hash: Option<String>,
}

impl Trust {
    pub(crate) fn controller(ca_cert: Option<PathBuf>) -> Result<Self> {
        let trust = Self {
            ca_cert,
            cert_hash: None,
        };
        trust.checked_tls()?;
        Ok(trust)
    }

    pub(crate) async fn connect(
        &self,
        uri: &str,
        realm: &str,
        serializer: Box<dyn Serializer>,
        authenticator: Box<dyn ClientAuthenticator>,
    ) -> Result<Session> {
        // An address without a scheme, such as localhost:8080, is an xconn:// URL.
        let url = if uri.contains("://") {
            Url::parse(uri)?
        } else if !uri.starts_with('[') && uri.matches(':').count() > 1 {
            return Err(format!("Put an IPv6 address in brackets, as in [::1]:8080: {uri}").into());
        } else {
            Url::parse(&format!("xconn://{uri}"))?
        };
        let secure = matches!(url.scheme(), "xconn" | "quic" | "https" | "rss" | "wss" | "yamuxs");
        if self.cert_hash.is_some() && url.scheme() != "https" {
            return Err("--cert-hash requires an https:// WebTransport URL".into());
        }
        if self.ca_cert.is_some() && !secure {
            return Err("--ca-cert requires a TLS router URL".into());
        }

        // Like the library, trust any certificate from a loopback host unless the user names one.
        let library_trust = matches!(url.scheme(), "xconn" | "quic" | "https" | "yamuxs")
            && self.ca_cert.is_none()
            && is_loopback(&url);
        let tls = (secure && self.cert_hash.is_none() && !library_trust)
            .then(|| self.checked_tls())
            .transpose()?;
        let check = tls.as_ref().map(|(_, check)| check.clone());
        let result = tokio::time::timeout(
            Duration::from_secs(20),
            self.connect_inner(&url, realm, serializer, authenticator, tls),
        )
        .await
        .unwrap_or_else(|_| Err("connection handshake timed out".into()));

        match result {
            Ok(session) => Ok(session),
            Err(error) => {
                if let Some(scheme) = tls_scheme(url.scheme())
                    && speaks_tls(&url).await
                {
                    // The check only shows the port expects TLS, not which transport it serves.
                    let others = match scheme {
                        "wss" => "rss://, yamuxs://",
                        "rss" => "wss://, yamuxs://",
                        _ => "wss://, rss://",
                    };
                    let address = &url[Position::BeforeHost..];
                    let address = if url.path() == "/" {
                        address.trim_end_matches('/')
                    } else {
                        address
                    };
                    return Err(format!(
                        "{} uses TLS: try {scheme}://{address} (or {others})",
                        &url[Position::BeforeHost..Position::AfterPort]
                    )
                    .into());
                }
                Err(connection_error(
                    &url,
                    error,
                    check.and_then(|check| check.take_error()),
                ))
            }
        }
    }

    async fn connect_inner(
        &self,
        url: &Url,
        realm: &str,
        serializer: Box<dyn Serializer>,
        authenticator: Box<dyn ClientAuthenticator>,
        tls: Option<(ClientConfig, Arc<CertificateCheck>)>,
    ) -> Result<Session> {
        if let Some(hash) = &self.cert_hash {
            let hash: [u8; 32] = STANDARD
                .decode(hash)?
                .try_into()
                .map_err(|_| "--cert-hash must contain a base64-encoded SHA-256 fingerprint")?;
            let config = webtransport::client_config_with_certificate_hashes([hash]);
            let connection = webtransport::Connection::connect(url.as_str(), config).await?;
            return Ok(connection.open_session(realm, serializer, authenticator).await?);
        }

        let Some((tls, check)) = tls else {
            return Ok(Client::new(serializer, authenticator)
                .connect_with_timeout(url.as_str(), realm, None)
                .await?);
        };

        match url.scheme() {
            "xconn" => {
                let session = auto::connect_with_tls(url.as_str(), realm, serializer, authenticator, tls).await;
                if session.is_ok() {
                    check.take_error();
                }
                Ok(session?)
            }
            "quic" => {
                let connection = connect_quic(url, tls).await?;
                check.take_error();
                Ok(connection.open_session(realm, serializer, authenticator).await?)
            }
            "https" => {
                let result = webtransport::Connection::connect_with_tls(url.as_str(), tls).await;
                // A successful handshake or an HTTP error takes precedence over another address's certificate failure.
                // A timeout does not: the last attempt to fail may be one that timed out.
                if !matches!(&result, Err(error) if error.message.contains("invalid peer certificate")
                    || error.message.contains("timed out"))
                {
                    check.take_error();
                }
                Ok(result?
                    .connection
                    .open_session(realm, serializer, authenticator)
                    .await?)
            }
            "wss" => {
                let joiner = WebSocketJoiner::new(serializer.clone(), authenticator);
                let (peer, details) = joiner.join_with_tls(url.as_str(), realm, tls).await?;
                Ok(Session::new(details, peer, serializer.clone()))
            }
            "rss" | "yamuxs" => {
                let stream = connect_tls_stream(url, tls).await?;
                if url.scheme() == "yamuxs" {
                    return Ok(yamux::connect(stream, realm, serializer, authenticator).await?);
                }
                let peer = client_handshake(stream, serializer.codec()).await?;
                let (peer, details) = join(peer, realm, serializer.clone(), authenticator).await?;
                Ok(Session::new(details, peer, serializer.clone()))
            }
            _ => unreachable!("TLS schemes checked before connecting"),
        }
    }

    fn checked_tls(&self) -> Result<(ClientConfig, Arc<CertificateCheck>)> {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        if let Some(path) = &self.ca_cert {
            let mut certificates = CertificateDer::pem_file_iter(path)
                .map_err(|e| format!("cannot read CA certificate {}: {e}", path.display()))?
                .peekable();
            if certificates.peek().is_none() {
                return Err(format!("No PEM certificates found in {}", path.display()).into());
            }
            for certificate in certificates {
                roots.add(certificate?)?;
            }
        }
        if roots.is_empty() {
            return Err("No trusted certificates are available. Use --ca-cert to supply a trusted certificate.".into());
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone()).build()?;
        let check = Arc::new(CertificateCheck::new(verifier));
        let tls = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(check.clone())
            .with_no_client_auth();
        Ok((tls, check))
    }
}

fn is_loopback(url: &Url) -> bool {
    match url.host() {
        // Hosts of non-special schemes such as quic:// stay unparsed, IPv4 addresses included.
        Some(url::Host::Domain(host)) => {
            host.eq_ignore_ascii_case("localhost")
                || host.parse::<std::net::Ipv4Addr>().is_ok_and(|ip| ip.is_loopback())
        }
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

fn tls_scheme(scheme: &str) -> Option<&'static str> {
    match scheme {
        "ws" => Some("wss"),
        "rs" => Some("rss"),
        "yamux" => Some("yamuxs"),
        _ => None,
    }
}

/// Whether the server answers plaintext with a TLS alert record, as a TLS listener does.
async fn speaks_tls(url: &Url) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Ok((host, port)) = host_and_port(url) else {
        return false;
    };
    let probe = async {
        let mut stream = tokio::net::TcpStream::connect((host, port)).await?;
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await?;
        let mut header = [0; 2];
        stream.read_exact(&mut header).await?;
        std::io::Result::Ok(header == [0x15, 0x03])
    };
    tokio::time::timeout(Duration::from_secs(2), probe)
        .await
        .is_ok_and(|result| result.unwrap_or(false))
}

fn connection_error(
    url: &Url,
    error: Box<dyn std::error::Error + Send + Sync>,
    certificate_error: Option<rustls::Error>,
) -> Box<dyn std::error::Error + Send + Sync> {
    let address = &url[Position::BeforeHost..Position::AfterPort];
    match certificate_error {
        Some(rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)) => {
            format!("The certificate for {address} is not trusted. Use --ca-cert <PEM> to trust the issuing certificate or the self-signed server certificate.").into()
        }
        Some(error) => format!("Certificate verification failed for {address}: {error}").into(),
        None => {
            let endpoint = format!("{}://{address}{}", url.scheme(), url.path());
            let detail = error.to_string();
            let detail = detail.strip_prefix("failed to connect: ").unwrap_or(&detail);
            let detail = detail.strip_prefix("IO error: ").unwrap_or(detail);
            let refused = error.downcast_ref::<std::io::Error>().is_some_and(|error| error.kind() == ErrorKind::ConnectionRefused)
                || detail.starts_with("Connection refused (os error ")
                || detail.starts_with("No connection could be made because the target machine actively refused it.");
            let reason = if refused { "connection refused" } else { detail };
            let note = if refused && matches!(url.scheme(), "ws" | "wss" | "rs" | "rss" | "yamux" | "yamuxs") {
                "\nNote: QUIC and WebTransport listen on UDP; for those endpoints use quic:// or https://.".to_owned()
            } else if url.scheme() == "xconn" && !detail.contains("on TCP failed (Connection refused") {
                // Something answered on TCP, but not with yamux.
                format!("\nNote: for a router that serves only WebSocket, use --url ws://{address}.")
            } else {
                String::new()
            };
            format!("Could not connect to {endpoint}: {reason}{note}").into()
        }
    }
}

async fn connect_tls_stream(url: &Url, tls: ClientConfig) -> Result<BoxStream> {
    let (host, port) = host_and_port(url)?;
    let name = ServerName::try_from(host.to_owned())?;
    let connector = tokio_rustls::TlsConnector::from(Arc::new(tls));
    let stream = tokio::net::TcpStream::connect((host, port)).await?;
    stream.set_nodelay(true)?;
    Ok(Box::new(connector.connect(name, stream).await?))
}

fn host_and_port(url: &Url) -> Result<(&str, u16)> {
    if !url.username().is_empty() || url.password().is_some() || url.fragment().is_some() {
        return Err("The router URL cannot contain user information or a fragment".into());
    }
    let host = url.host_str().ok_or("The router URL requires a host")?;
    // QUIC defaults to UDP 443, the HTTP/3 port.
    let port = url
        .port()
        .or((url.scheme() == "quic").then_some(443))
        .ok_or("The router URL requires a port")?;
    Ok((host.trim_matches(['[', ']']), port))
}

async fn connect_quic(url: &Url, tls: ClientConfig) -> Result<quic::Connection> {
    let (host, port) = host_and_port(url)?;
    Ok(quic::Connection::connect_host(host, port, tls).await?)
}

#[cfg(test)]
mod tests {
    use super::host_and_port;
    use url::Url;

    #[test]
    fn quic_urls_default_to_port_443() {
        let port = |url: &str| host_and_port(&Url::parse(url).unwrap()).map(|(_, port)| port).ok();
        assert_eq!(port("quic://example.com"), Some(443));
        assert_eq!(port("quic://example.com:8081"), Some(8081));
        assert_eq!(port("rs://example.com"), None);
    }
}
