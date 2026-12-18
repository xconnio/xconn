use super::rawsocket::{BoxStream, RawSocketPeer};
#[cfg(feature = "router")]
use crate::router::{Router, SessionTransport};
use crate::{Error, peer::Peer};
#[cfg(feature = "router")]
use std::time::Duration;
#[cfg(feature = "router")]
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use wampproto::{serializers::codec::Codec, transports::rawsocket::MAX_MESSAGE_LENGTH};

#[cfg(all(feature = "router", any(feature = "quic", feature = "webtransport")))]
pub struct AuthenticatedStream {
    pub stream: BoxStream,
    pub session: wampproto::types::SessionDetails,
}

fn framed(stream: BoxStream) -> Box<dyn Peer> {
    RawSocketPeer::from_stream(stream, MAX_MESSAGE_LENGTH, MAX_MESSAGE_LENGTH)
}

pub(crate) async fn client_handshake(mut stream: BoxStream, codec: Codec) -> Result<Box<dyn Peer>, Error> {
    stream
        .write_all(&[0, codec.id()])
        .await
        .map_err(|e| Error::new(e.to_string()))?;
    Ok(framed(stream))
}

#[cfg(feature = "router")]
pub(crate) enum Prefix {
    Session(Codec),
    #[cfg(feature = "rpc-streams")]
    Rpc(u64),
}

#[cfg(feature = "router")]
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

#[cfg(feature = "router")]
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
                .accept_transport(framed(stream), Box::new(codec), transport)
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
