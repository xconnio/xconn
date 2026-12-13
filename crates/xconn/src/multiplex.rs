use super::{
    rawsocket::{BoxStream, server_handshake_header},
    router::Router,
};
use crate::Error;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    sync::{mpsc, watch},
};
use wampproto::{serializers::codec::Codec, types::SessionDetails};

// Only QUIC and WebTransport expose unassociated raw streams.
#[cfg_attr(not(any(feature = "quic", feature = "webtransport")), allow(dead_code))]
pub struct AuthenticatedStream {
    pub stream: BoxStream,
    pub session: SessionDetails,
}

// Only the first successful join needs exclusive access to the stream capability.
#[cfg(all(feature = "rpc-streams", any(feature = "quic", feature = "webtransport")))]
pub(crate) async fn reserve_primary(claimed: &tokio::sync::Mutex<bool>) -> Option<tokio::sync::MutexGuard<'_, bool>> {
    let claimed = claimed.lock().await;
    (!*claimed).then_some(claimed)
}

pub async fn serve_stream(
    router: Router,
    stream: BoxStream,
    authenticated: watch::Sender<Option<SessionDetails>>,
    raw: Option<mpsc::Sender<AuthenticatedStream>>,
    serializers: &[Codec],
) -> Result<(), Error> {
    let mut stream = BufReader::new(stream);
    let first = tokio::time::timeout(Duration::from_secs(10), stream.fill_buf())
        .await
        .map_err(|_| Error::new("stream classification timeout"))?
        .map_err(|e| Error::new(e.to_string()))?
        .first()
        .copied()
        .ok_or_else(|| Error::new("empty stream"))?;
    if first == wampproto::transports::rawsocket::MAGIC {
        let mut header = [0; 4];
        tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut header))
            .await
            .map_err(|_| Error::new("stream handshake timeout"))?
            .map_err(|e| Error::new(e.to_string()))?;
        #[cfg(feature = "rpc-streams")]
        if header == super::rpc_streams::HEADER {
            let mut auth = authenticated.subscribe();
            let details = tokio::time::timeout(Duration::from_secs(5), auth.wait_for(|v| v.is_some()))
                .await
                .map_err(|_| Error::new("stream authentication timeout"))?
                .map_err(|_| Error::new("connection closed"))?
                .clone()
                .unwrap();
            return router.relay_rpc_stream(&details, Box::new(stream)).await;
        }
        let (peer, id) = tokio::time::timeout(
            Duration::from_secs(10),
            server_handshake_header(Box::new(stream), header, serializers),
        )
        .await
        .map_err(|_| Error::new("stream handshake timeout"))??;
        router.accept_notified(peer, Box::new(id), authenticated).await
    } else {
        let raw = raw
            .filter(|sender| !sender.is_closed())
            .ok_or_else(|| Error::new("raw stream receiver closed"))?;
        let mut auth = authenticated.subscribe();
        let details = tokio::time::timeout(Duration::from_secs(5), auth.wait_for(|v| v.is_some()))
            .await
            .map_err(|_| Error::new("raw stream authentication timeout"))?
            .map_err(|_| Error::new("connection closed"))?
            .clone()
            .unwrap();
        let incoming = AuthenticatedStream {
            stream: Box::new(stream),
            session: details,
        };
        raw.send(incoming)
            .await
            .map_err(|_| Error::new("raw stream receiver closed"))
    }
}
