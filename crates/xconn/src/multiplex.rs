use super::{
    peer::Peer,
    rawsocket::{BoxStream, server_handshake_header},
    router::Router,
};
use crate::Error;
use std::{collections::HashMap, time::Duration};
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

// Only the first successful join needs exclusive access: its streams carry no session ID.
#[cfg(all(feature = "rpc-streams", any(feature = "quic", feature = "webtransport")))]
pub(crate) async fn reserve_primary(claimed: &tokio::sync::Mutex<bool>) -> Option<tokio::sync::MutexGuard<'_, bool>> {
    let claimed = claimed.lock().await;
    (!*claimed).then_some(claimed)
}

/// The sessions joined on one connection, which may open streams on it.
#[derive(Clone)]
pub struct ConnectionSessions {
    first: watch::Sender<Option<SessionDetails>>,
    live: watch::Sender<HashMap<i64, SessionDetails>>,
}

/// Forgets a session when it ends.
struct Joined<'a>(&'a ConnectionSessions, i64);

impl Drop for Joined<'_> {
    fn drop(&mut self) {
        self.0.live.send_modify(|live| {
            live.remove(&self.1);
        });
    }
}

impl ConnectionSessions {
    /// `first` receives the first session to join.
    pub fn new(first: watch::Sender<Option<SessionDetails>>) -> Self {
        let (live, _) = watch::channel(HashMap::new());
        Self { first, live }
    }

    async fn first(&self) -> Result<SessionDetails, Error> {
        let mut first = self.first.subscribe();
        let details = tokio::time::timeout(Duration::from_secs(5), first.wait_for(|v| v.is_some()))
            .await
            .map_err(|_| Error::new("stream authentication timeout"))?
            .map_err(|_| Error::new("connection closed"))?
            .clone()
            .unwrap();
        Ok(details)
    }

    /// Waits for the session to join, as its stream may arrive before the join is recorded.
    #[cfg(feature = "rpc-streams")]
    async fn joined(&self, id: i64) -> Result<SessionDetails, Error> {
        let mut live = self.live.subscribe();
        let live = tokio::time::timeout(Duration::from_secs(5), live.wait_for(|v| v.contains_key(&id)))
            .await
            .map_err(|_| Error::new("stream session is not on this connection"))?
            .map_err(|_| Error::new("connection closed"))?;
        Ok(live[&id].clone())
    }

    fn join(&self, details: SessionDetails) -> Joined<'_> {
        let id = details.id;
        self.live.send_modify(|live| {
            live.insert(id, details.clone());
        });
        self.first.send_if_modified(|first| {
            let unset = first.is_none();
            first.get_or_insert(details);
            unset
        });
        Joined(self, id)
    }

    async fn serve(&self, router: &Router, peer: Box<dyn Peer>, codec: Codec) -> Result<(), Error> {
        let (sender, mut identity) = watch::channel(None);
        let record = async {
            let details = identity.wait_for(|v| v.is_some()).await.ok().and_then(|v| v.clone());
            let _joined = details.map(|details| self.join(details));
            std::future::pending().await
        };
        tokio::select! {
            result = router.accept_notified(peer, Box::new(codec), sender) => result,
            result = record => result,
        }
    }
}

pub async fn serve_stream(
    router: Router,
    stream: BoxStream,
    sessions: ConnectionSessions,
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
            let details = sessions.first().await?;
            return router.relay_rpc_stream(&details, Box::new(stream)).await;
        }
        #[cfg(feature = "rpc-streams")]
        if header == super::rpc_streams::SESSION_HEADER {
            let mut rest = [0; 12];
            tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut rest))
                .await
                .map_err(|_| Error::new("stream header timeout"))?
                .map_err(|e| Error::new(e.to_string()))?;
            let (id, next) = rest.split_at(8);
            if next != super::rpc_streams::HEADER {
                return Err(Error::new("invalid stream header"));
            }
            let details = sessions.joined(i64::from_be_bytes(id.try_into().unwrap())).await?;
            return router.relay_rpc_stream(&details, Box::new(stream)).await;
        }
        let (peer, id) = tokio::time::timeout(
            Duration::from_secs(10),
            server_handshake_header(Box::new(stream), header, serializers),
        )
        .await
        .map_err(|_| Error::new("stream handshake timeout"))??;
        sessions.serve(&router, peer, id).await
    } else {
        let raw = raw
            .filter(|sender| !sender.is_closed())
            .ok_or_else(|| Error::new("raw stream receiver closed"))?;
        let details = sessions.first().await?;
        let incoming = AuthenticatedStream {
            stream: Box::new(stream),
            session: details,
        };
        raw.send(incoming)
            .await
            .map_err(|_| Error::new("raw stream receiver closed"))
    }
}
