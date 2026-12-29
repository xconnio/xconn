use super::rawsocket::{BoxStream, RawSocketPeer};
use crate::{
    Error,
    peer::TransportPeer,
    router::{Router, SessionTransport},
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use wampproto::{serializers::codec::Codec, transports::rawsocket::MAX_MESSAGE_LENGTH};

#[cfg(any(feature = "quic", feature = "webtransport"))]
pub struct AuthenticatedStream {
    pub stream: BoxStream,
    pub session: wampproto::types::SessionDetails,
}

fn framed(stream: BoxStream) -> Box<dyn TransportPeer> {
    RawSocketPeer::from_stream(stream, MAX_MESSAGE_LENGTH, MAX_MESSAGE_LENGTH)
}

pub(crate) async fn client_handshake(mut stream: BoxStream, codec: Codec) -> Result<Box<dyn TransportPeer>, Error> {
    stream
        .write_all(&[0, codec.id()])
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    Ok(framed(stream))
}

#[cfg(any(feature = "quic", feature = "webtransport"))]
pub(crate) async fn open_session(
    stream: BoxStream,
    transport: &'static str,
    realm: &str,
    serializer: Box<dyn crate::Serializer>,
    auth: Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>,
    #[cfg(feature = "rpc-streams")] streams: &std::sync::Arc<crate::stream_ids::Streams>,
) -> Result<crate::session::Session, Error> {
    let peer = client_handshake(stream, serializer.codec()).await?;
    let (peer, details) = crate::joiner::join(peer, realm, serializer.clone(), auth).await?;
    let session = crate::session::Session::new(details, peer, serializer).with_transport(transport);
    #[cfg(feature = "rpc-streams")]
    let session = session.with_streams(streams.clone());
    Ok(session)
}

pub(crate) enum Prefix {
    Session(Codec),
    #[cfg(feature = "rpc-streams")]
    Rpc(u64),
}

pub(crate) async fn prefix(stream: &mut BoxStream) -> Result<Prefix, Error> {
    tokio::time::timeout(Duration::from_secs(10), async {
        match stream.read_u8().await.map_err(|e| Error::new(e.to_string()))? {
            0 => {
                let id = stream.read_u8().await.map_err(|e| Error::new(e.to_string()))?;
                Codec::from_id(id)
                    .map(Prefix::Session)
                    .ok_or_else(|| Error::new("unsupported serializer"))
            }
            #[cfg(feature = "rpc-streams")]
            1 => crate::stream_ids::read_id(stream).await.map(Prefix::Rpc),
            _ => Err(Error::new("unsupported stream type")),
        }
    })
    .await
    .map_err(|_| Error::new("stream header timeout"))?
}

pub(crate) async fn serve_stream(
    router: Router,
    mut stream: BoxStream,
    transport: SessionTransport,
    serializers: &[Codec],
) -> Result<(), Error> {
    match prefix(&mut stream).await? {
        Prefix::Session(codec) => {
            if !serializers.is_empty() && !serializers.contains(&codec) {
                return Err(Error::new("serializer disabled"));
            }
            router
                .accept_transport(framed(stream), Box::new(codec), transport, None)
                .await
        }
        #[cfg(feature = "rpc-streams")]
        Prefix::Rpc(id) => {
            let streams = transport.streams.ok_or_else(|| Error::new("RPC streams disabled"))?;
            streams.arrive(id, stream);
            Ok(())
        }
    }
}
