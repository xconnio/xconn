use crate::common::types::{Codec, Error, Serializer, SessionDetails};
use crate::peer::TransportPeer;
use crate::rawsocket::connect_rawsocket;
use crate::websocket::WebSocketPeer;
use futures_util::{StreamExt, TryFutureExt};
use tokio_tungstenite::client_async_tls_with_config;
use tungstenite::ClientRequestBuilder;
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use wampproto::authenticators::authenticator::ClientAuthenticator;
use wampproto::joiner;

pub struct WebSocketJoiner {
    serializer: Box<dyn Serializer>,
    authenticator: Box<dyn ClientAuthenticator + Send + Sync>,
}

impl Default for WebSocketJoiner {
    fn default() -> Self {
        Self::new(Box::new(Codec::MsgPack), Box::new(AnonymousAuthenticator::default()))
    }
}

impl WebSocketJoiner {
    pub fn new(serializer: Box<dyn Serializer>, authenticator: Box<dyn ClientAuthenticator + Send + Sync>) -> Self {
        Self {
            serializer,
            authenticator,
        }
    }

    pub async fn join(&self, uri: &str, realm: &str) -> Result<(Box<dyn TransportPeer>, SessionDetails), Error> {
        #[cfg(unix)]
        if uri.starts_with("unix+ws://") {
            let uri = crate::common::uri::Uri::parse(uri)?;
            let stream = crate::transport::unix_connect(uri.path).await?;
            let request = ClientRequestBuilder::new("ws://localhost/ws".parse().unwrap())
                .with_sub_protocol(self.serializer.codec().subprotocol());
            let (websocket, response) =
                tokio_tungstenite::client_async_with_config(request, stream, Some(crate::websocket::config()))
                    .await
                    .map_err(|error| Error::new(error.to_string()))?;
            if response
                .headers()
                .get("Sec-WebSocket-Protocol")
                .and_then(|value| value.to_str().ok())
                != Some(self.serializer.codec().subprotocol())
            {
                return Err(Error::new("server did not negotiate requested WAMP subprotocol"));
            }

            let (writer, reader) = websocket.split();
            return join(
                WebSocketPeer::new(reader, writer, self.serializer.codec().is_binary()),
                realm,
                self.serializer.clone(),
                self.authenticator.clone(),
            )
            .await;
        }

        #[cfg(target_os = "ios")]
        let connector = Some(tokio_tungstenite::Connector::Rustls(std::sync::Arc::new(
            crate::common::tls::system_config()?,
        )));
        #[cfg(not(target_os = "ios"))]
        let connector = None;

        self.join_tcp(uri, realm, connector).await
    }

    /// Join a secure WebSocket endpoint with an explicit TLS configuration.
    pub async fn join_with_tls(
        &self,
        uri: &str,
        realm: &str,
        tls: rustls::ClientConfig,
    ) -> Result<(Box<dyn TransportPeer>, SessionDetails), Error> {
        if !uri.starts_with("wss://") {
            return Err(Error::new("WebSocket TLS configuration requires a wss:// URL"));
        }
        let connector = tokio_tungstenite::Connector::Rustls(std::sync::Arc::new(tls));
        self.join_tcp(uri, realm, Some(connector)).await
    }

    async fn join_tcp(
        &self,
        uri: &str,
        realm: &str,
        connector: Option<tokio_tungstenite::Connector>,
    ) -> Result<(Box<dyn TransportPeer>, SessionDetails), Error> {
        let uri: tungstenite::http::Uri = uri.parse().map_err(|e| Error::new(format!("invalid URI: {e}")))?;
        let host = uri.host().ok_or_else(|| Error::new("missing host"))?;
        let port = uri
            .port_u16()
            .unwrap_or(if uri.scheme_str() == Some("wss") { 443 } else { 80 });
        let stream = crate::transport::tcp_connect(host, port)
            .await
            .map_err(|e| Error::new(format!("failed to connect: {e}")))?;
        let request = ClientRequestBuilder::new(uri).with_sub_protocol(self.serializer.codec().subprotocol());
        let config = Some(crate::websocket::config());
        let (ws, response) = client_async_tls_with_config(request, stream, config, connector)
            .await
            .map_err(|e| Error::new(format!("failed to connect: {e}")))?;
        if response
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok())
            != Some(self.serializer.codec().subprotocol())
        {
            return Err(Error::new("server did not negotiate requested WAMP subprotocol"));
        }

        let (writer, reader) = ws.split();
        let peer = WebSocketPeer::new(reader, writer, self.serializer.codec().is_binary());
        let auth = self.authenticator.clone();
        join(peer, realm, self.serializer.clone(), auth).await
    }
}

pub async fn join(
    peer: Box<dyn TransportPeer>,
    realm: &str,
    serializer: Box<dyn Serializer>,
    authenticator: Box<dyn ClientAuthenticator + Send + Sync>,
) -> Result<(Box<dyn TransportPeer>, SessionDetails), Error> {
    join_answered(peer, realm, serializer, authenticator)
        .await
        .map_err(|failure| failure.error)
}

/// A failed join, and whether the router answered at all before it failed.
pub(crate) struct JoinFailure {
    pub(crate) error: Error,
    #[cfg_attr(not(all(feature = "quic", feature = "yamux")), allow(dead_code))]
    pub(crate) answered: bool,
    #[cfg_attr(not(any(feature = "quic", feature = "yamux")), allow(dead_code))]
    pub(crate) transport_error: bool,
}

pub(crate) async fn join_answered(
    peer: Box<dyn TransportPeer>,
    realm: &str,
    serializer: Box<dyn Serializer>,
    authenticator: Box<dyn ClientAuthenticator + Send + Sync>,
) -> Result<(Box<dyn TransportPeer>, SessionDetails), Box<JoinFailure>> {
    let mut proto = joiner::Joiner::new(realm, serializer, authenticator);
    let mut answered = false;
    let fail = |error: Error, answered: bool, transport_error: bool| {
        Box::new(JoinFailure {
            error,
            answered,
            transport_error,
        })
    };

    let hello_raw = proto
        .send_hello()
        .map_err(|e| fail(Error::new(format!("failed to send hello: {e}")), false, false))?;

    peer.write(hello_raw).await.map_err(|e| fail(e, false, true))?;

    loop {
        let reply = peer.read().await.map_err(|e| {
            fail(
                Error {
                    message: format!("failed to read: {e}"),
                    ..e
                },
                answered,
                true,
            )
        })?;
        answered = true;

        match proto.receive(reply) {
            Ok(Some(to_send)) => peer.write(to_send).await.map_err(|e| fail(e, true, true))?,
            Ok(None) => {
                if let Ok(Some(details)) = proto.session_details() {
                    let details = SessionDetails::from_protocol(details);

                    return Ok((peer, details));
                }
            }
            Err(e) => return Err(fail(Error::new(format!("failed to join: {e}")), true, false)),
        }
    }
}

pub struct RawSocketJoiner {
    serializer: Box<dyn Serializer>,
    authenticator: Box<dyn ClientAuthenticator + Send + Sync>,
}

impl Default for RawSocketJoiner {
    fn default() -> Self {
        Self::new(Box::new(Codec::MsgPack), Box::new(AnonymousAuthenticator::default()))
    }
}

impl RawSocketJoiner {
    pub fn new(serializer: Box<dyn Serializer>, authenticator: Box<dyn ClientAuthenticator + Send + Sync>) -> Self {
        Self {
            serializer,
            authenticator,
        }
    }

    pub async fn join(&self, uri: &str, realm: &str) -> Result<(Box<dyn TransportPeer>, SessionDetails), Error> {
        let peer = connect_rawsocket(uri, self.serializer.clone())
            .map_err(|e| Error::new(format!("failed to connect: {e}")))
            .await?;

        join(peer, realm, self.serializer.clone(), self.authenticator.clone()).await
    }
}
