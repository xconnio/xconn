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
    Tcp((super::reuse::Handshake, bool), Result<PendingQuic<'a>, Error>),
}

/// Connect to an `xconn://host[:port]` URL and join `realm`. `tls` decides which server
/// certificates to trust, on UDP and on TCP; without it, the default trust applies.
pub(crate) async fn connect_uri(
    uri: &str,
    realm: &str,
    serializer: Box<dyn Serializer>,
    auth: Box<dyn ClientAuthenticator + Send + Sync>,
    tls: Option<rustls::ClientConfig>,
    slot: Option<super::reuse::Dial>,
) -> Result<Session, Error> {
    let parsed = Uri::parse(uri)?;
    if !matches!(parsed.path, "" | "/") {
        return Err(Error::new(format!("an xconn:// URL has no path: {uri}")));
    }
    let host = parsed.host()?;
    let allow_plaintext = tls.is_none() && tls::is_loopback(host);
    let tls = match tls {
        Some(tls) => tls,
        None => tls::client_config(host)?,
    };
    let port = parsed.port.unwrap_or(DEFAULT_PORT);
    match connect(host, port, tls, allow_plaintext, serializer.codec()).await? {
        Transport::Quic(connection) => connection.join(slot, realm, serializer, auth).await,
        Transport::Tcp((handshake, secure), quic) => {
            // Let other callers authenticate immediately. Keep the original
            // QUIC attempt available if this peer never answers WAMP.
            let entry = slot.as_ref().map(|guard| super::reuse::Dial::mutex(guard).clone());
            if secure {
                handshake.connection.publish(slot);
            } else {
                drop(slot);
            }
            let retry = auth.clone_box();
            let failure = match handshake.join_answered(realm, serializer.clone(), auth).await {
                Err(failure) if failure.transport_error && !failure.answered => {
                    tracing::debug!(
                        "xconn: TCP peer is not a WAMP router ({}); waiting for QUIC",
                        failure.error
                    );
                    failure.error
                }
                result => return result.map_err(|failure| failure.error),
            };
            // Something that isn't a WAMP router took the TCP connection. QUIC may still connect.
            match quic {
                Ok(quic) => match tokio::time::timeout(QUIC_GRACE, quic).await {
                    Ok(Ok(connection)) => {
                        // A sibling may already be redialing or have replaced the failed TCP connection.
                        let slot = entry.map(|entry| {
                            entry
                                .try_lock_owned()
                                .ok()
                                .filter(|slot| slot.as_ref().is_none_or(|c| c.closed()))
                                .unwrap_or_else(super::reuse::unshared)
                        });
                        connection.join(slot, realm, serializer, retry).await
                    }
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
    allow_plaintext: bool,
    codec: Codec,
) -> Result<Transport<'a>, Error> {
    let mut quic: PendingQuic<'a> = Box::pin(quic::Connection::connect_host(host, port, tls.clone()));
    let quic_error = tokio::select! {
        result = &mut quic => match result {
            Ok(connection) => return Ok(Transport::Quic(connection)),
            Err(error) => {
                tracing::debug!("xconn: QUIC on UDP failed ({error}); trying yamux on TCP");
                Some(error)
            }
        },
        _ = tokio::time::sleep(FALLBACK_DELAY) => {
            tracing::debug!("xconn: QUIC has not connected after {FALLBACK_DELAY:?}; trying yamux on TCP too");
            None
        }
    };

    let tcp = tcp(host, port, Arc::new(tls), allow_plaintext, codec);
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

/// Yamux on TCP, with TLS. With default trust, a loopback host also tries plaintext, the default for a local
/// router, when the TLS handshake fails. TLS goes first because its handshake gets an answer.
async fn tcp(
    host: &str,
    port: u16,
    tls: Arc<rustls::ClientConfig>,
    allow_plaintext: bool,
    codec: Codec,
) -> Result<(super::reuse::Handshake, bool), Error> {
    let stream = super::tcp_connect_keepalive(host, port).await?;
    let name = rustls::pki_types::ServerName::try_from(host.trim_start_matches('[').trim_end_matches(']').to_owned())
        .map_err(|e| Error::new(e.to_string()))?;
    let secure = tokio_rustls::TlsConnector::from(tls).connect(name, stream).await;
    match secure {
        Ok(stream) => {
            tracing::debug!("xconn: yamux on TCP connected with TLS");
            yamux::handshake(Box::new(stream), codec).await.map(|h| (h, true))
        }
        Err(error) if allow_plaintext => {
            tracing::debug!("xconn: TLS on TCP failed ({error}); trying plaintext on the loopback host");
            yamux::handshake(Box::new(super::tcp_connect_keepalive(host, port).await?), codec)
                .await
                .map(|h| (h, false))
        }
        Err(error) => {
            tracing::debug!("xconn: TLS on TCP failed: {error}");
            Err(Error::new(error.to_string()))
        }
    }
}

fn failed(host: &str, port: u16, quic: &Error, tcp: &Error) -> Error {
    Error::new(format!(
        "could not connect to {host}:{port}: QUIC on UDP failed ({quic}), yamux on TCP failed ({tcp})"
    ))
}
