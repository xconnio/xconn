//! Map WAMP serializer IDs, names and subprotocols to message and value codecs.

use alloc::{boxed::Box, format, vec::Vec};
use serde::{Serialize, de::DeserializeOwned};

use crate::messages::message::Message;
use crate::messages::types::Error;
use crate::serializers::frame::{self, Format, dispatch};
#[cfg(feature = "msgpack")]
use crate::serializers::msgpack;
use crate::serializers::serializer::Serializer;

/// Discriminants are the serializer IDs of the RawSocket handshake and of `x_payload_serializer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Codec {
    #[cfg(feature = "json")]
    Json = 1,
    #[cfg(feature = "msgpack")]
    MsgPack = 2,
    #[cfg(feature = "cbor")]
    Cbor = 3,
}

impl Codec {
    const COUNT: usize =
        cfg!(feature = "json") as usize + cfg!(feature = "cbor") as usize + cfg!(feature = "msgpack") as usize;
    pub const ALL: [Codec; Self::COUNT] = [
        #[cfg(feature = "json")]
        Codec::Json,
        #[cfg(feature = "cbor")]
        Codec::Cbor,
        #[cfg(feature = "msgpack")]
        Codec::MsgPack,
    ];

    pub fn id(self) -> u8 {
        self as u8
    }

    pub fn from_id(id: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|codec| codec.id() == id)
    }

    /// `json`, `msgpack` or `cbor`.
    pub fn name(self) -> &'static str {
        match self {
            #[cfg(feature = "json")]
            Self::Json => "json",
            #[cfg(feature = "msgpack")]
            Self::MsgPack => "msgpack",
            #[cfg(feature = "cbor")]
            Self::Cbor => "cbor",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|codec| codec.name() == name)
    }

    /// The WebSocket subprotocol, such as `wamp.2.json`.
    pub fn subprotocol(self) -> &'static str {
        match self {
            #[cfg(feature = "json")]
            Self::Json => "wamp.2.json",
            #[cfg(feature = "msgpack")]
            Self::MsgPack => "wamp.2.msgpack",
            #[cfg(feature = "cbor")]
            Self::Cbor => "wamp.2.cbor",
        }
    }

    pub fn from_subprotocol(subprotocol: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|codec| codec.subprotocol() == subprotocol)
    }

    pub fn is_binary(self) -> bool {
        self.id() != 1
    }
}

impl Serializer for Codec {
    fn codec(&self) -> Codec {
        *self
    }

    fn shared_event_codec(&self) -> Option<Codec> {
        Some(*self)
    }

    fn serialize(&self, message: &dyn Message) -> Result<Vec<u8>, Error> {
        let fields = message.wire();
        frame::write(*self, &fields)
            .map_err(|e| Error::new(format!("failed to serialize message {:?}: {e}", message.message_type())))
    }

    fn deserialize(&self, payload: Vec<u8>) -> Result<Box<dyn Message>, Error> {
        frame::read(*self, payload).map_err(|e| Error::new(format!("failed to deserialize message {e}")))
    }
}

impl Codec {
    pub fn encode<T: Serialize>(self, value: &T) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        dispatch!(self, F => F::encode(&mut out, value))?;
        Ok(out)
    }

    pub fn decode<T: DeserializeOwned>(self, payload: &[u8]) -> Result<T, Error> {
        dispatch!(self, F => F::decode(payload))
    }
}

impl Codec {
    /// Preserve host signed/unsigned integer types where MessagePack has distinct tags.
    /// Other formats retain their normal encoding. Default compact encoding is unchanged.
    pub fn encode_preserving_integers(self, value: &crate::messages::types::Value) -> Result<Vec<u8>, Error> {
        #[cfg(feature = "msgpack")]
        if self == Self::MsgPack {
            return msgpack::encode_preserving_integers(value);
        }
        self.encode(value)
    }
}
