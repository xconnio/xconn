//! `xconn://host[:port]` URLs: QUIC on UDP, falling back to yamux on TCP at the same address.
//!
//! The port defaults to 443. Both transports carry byte streams, so every feature works on
//! either. TCP uses TLS. A loopback host, whose traffic stays on this machine, may also use plaintext.
use super::{quic, yamux};
use crate::{
    Error, Serializer,
    common::{tls, uri::Uri},
    session::Session,
};
use std::{sync::Arc, time::Duration};
use wampproto::{authenticators::authenticator::ClientAuthenticator, serializers::codec::Codec};

/// How long QUIC has to connect before TCP starts too. A network that drops UDP
/// gives no answer, so waiting for QUIC to fail would take its whole timeout.
const FALLBACK_DELAY: Duration = Duration::from_millis(300);

/// How much longer QUIC may take once TCP has failed. A router that is not running
/// refuses TCP at once but leaves UDP unanswered, which would otherwise wait for the
/// QUIC handshake timeout.
const QUIC_GRACE: Duration = Duration::from_secs(3);

const DEFAULT_PORT: u16 = 443;

type PendingQuic<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<quic::Connection, Error>> + Send + 'a>>;

enum Transport<'a> {
    Quic(quic::Connection),
    /// Yamux won the race. QUIC may still be connecting, or it failed with the error.
    Tcp(yamux::Handshake, Result<PendingQuic<'a>, Error>),
}

pub(crate) async fn connect_uri(
    uri: &str,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
) -> Result<Session, Error> {
    let host = Uri::parse(uri)?.host()?.to_owned();
    connect_with_tls(uri, realm, serializer, auth, tls::client_config(&host)?).await
}

/// Connect to an `xconn://host[:port]` URL and join `realm`, trusting the server certificates
/// that `tls` trusts, on UDP and on TCP.
pub async fn connect_with_tls(
    uri: &str,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
    tls: rustls::ClientConfig,
) -> Result<Session, Error> {
    let parsed = Uri::parse(uri)?;
    if parsed.scheme != "xconn" {
        return Err(Error::new(format!("expected an xconn:// URL: {uri}")));
    }
    if !matches!(parsed.path, "" | "/") {
        return Err(Error::new(format!("an xconn:// URL has no path: {uri}")));
    }
    let host = parsed.host()?;
    let port = parsed.port.unwrap_or(DEFAULT_PORT);
    match connect(host, port, tls, serializer.codec()).await? {
        Transport::Quic(connection) => connection.open_session(realm, serializer, auth).await,
        Transport::Tcp(handshake, quic) => {
            let retry = auth.clone_box();
            let failure = match handshake.join_answered(realm, serializer.clone(), auth).await {
                Ok(session) => return Ok(session),
                Err(failure) if failure.answered => return Err(failure.error),
                Err(failure) => failure.error,
            };
            // Something that isn't a WAMP router took the TCP connection. QUIC may still connect.
            match quic {
                Ok(quic) => match tokio::time::timeout(QUIC_GRACE, quic).await {
                    Ok(Ok(connection)) => connection.open_session(realm, serializer, retry).await,
                    Ok(Err(error)) => Err(failed(host, port, &error, &failure)),
                    Err(_) => Err(failed(host, port, &Error::new("no answer"), &failure)),
                },
                Err(error) => Err(failed(host, port, &error, &failure)),
            }
        }
    }
}

/// Start QUIC, then TCP if QUIC has not connected within [`FALLBACK_DELAY`] or failed.
/// The first transport to connect wins.
async fn connect<'a>(
    host: &'a str,
    port: u16,
    tls: rustls::ClientConfig,
    codec: Codec,
) -> Result<Transport<'a>, Error> {
    let mut quic: PendingQuic<'a> = Box::pin(quic::Connection::connect_host(host, port, tls.clone()));
    let quic_error = tokio::select! {
        result = &mut quic => match result {
            Ok(connection) => return Ok(Transport::Quic(connection)),
            Err(error) => Some(error),
        },
        _ = tokio::time::sleep(FALLBACK_DELAY) => None,
    };

    let tcp = tcp(host, port, Arc::new(tls), codec);
    if let Some(quic_error) = quic_error {
        return match tcp.await {
            Ok(handshake) => Ok(Transport::Tcp(handshake, Err(quic_error))),
            Err(error) => Err(failed(host, port, &quic_error, &error)),
        };
    }
    tokio::pin!(tcp);
    tokio::select! {
        result = &mut quic => match result {
            Ok(connection) => Ok(Transport::Quic(connection)),
            Err(quic_error) => match tcp.await {
                Ok(handshake) => Ok(Transport::Tcp(handshake, Err(quic_error))),
                Err(error) => Err(failed(host, port, &quic_error, &error)),
            },
        },
        result = &mut tcp => match result {
            Ok(handshake) => Ok(Transport::Tcp(handshake, Ok(quic))),
            Err(tcp_error) => match tokio::time::timeout(QUIC_GRACE, quic).await {
                Ok(result) => result.map(Transport::Quic).map_err(|error| failed(host, port, &error, &tcp_error)),
                Err(_) => Err(failed(host, port, &Error::new("no answer"), &tcp_error)),
            },
        },
    }
}

/// Yamux on TCP, with TLS. A loopback host also tries plaintext, the default for a local
/// router, when the TLS handshake fails. TLS goes first because its handshake gets an answer.
async fn tcp(host: &str, port: u16, tls: Arc<rustls::ClientConfig>, codec: Codec) -> Result<yamux::Handshake, Error> {
    let stream = tcp_stream(host, port).await?;
    let name = rustls::pki_types::ServerName::try_from(host.trim_start_matches('[').trim_end_matches(']').to_owned())
        .map_err(|e| Error::new(e.to_string()))?;
    let secure = tokio_rustls::TlsConnector::from(tls).connect(name, stream).await;
    match secure {
        Ok(stream) => yamux::handshake(Box::new(stream), codec).await,
        Err(_) if tls::is_loopback(host) => yamux::handshake(Box::new(tcp_stream(host, port).await?), codec).await,
        Err(error) => Err(Error::new(error.to_string())),
    }
}

async fn tcp_stream(host: &str, port: u16) -> Result<tokio::net::TcpStream, Error> {
    let stream = tokio::net::TcpStream::connect((host.trim_start_matches('[').trim_end_matches(']'), port))
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    stream.set_nodelay(true).map_err(|e| Error::new(e.to_string()))?;
    Ok(stream)
}

fn failed(host: &str, port: u16, quic: &Error, tcp: &Error) -> Error {
    Error::new(format!(
        "could not connect to {host}:{port}: QUIC on UDP failed ({quic}), yamux on TCP failed ({tcp})"
    ))
}
