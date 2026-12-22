use crate::messages::message::Message;
use crate::messages::types::Error;
use crate::serializers::codec::Codec;
use alloc::{boxed::Box, vec::Vec};
use core::fmt::Debug;

pub trait Serializer: XClone + Debug + Send + Sync {
    /// The wire format, which sets the handshake ID, subprotocol and frame type.
    fn codec(&self) -> Codec;

    /// Return the built-in codec whose EVENT encoding can be shared across sessions.
    /// Opt in only if EVENT serialization is interchangeable with the built-in codec,
    /// including errors. Any compatible writer may perform the encoding for all others.
    fn shared_event_codec(&self) -> Option<Codec> {
        None
    }

    fn serialize(&self, message: &dyn Message) -> Result<Vec<u8>, Error>;

    fn deserialize(&self, payload: Vec<u8>) -> Result<Box<dyn Message>, Error>;

    /// Whether this serializer encodes RPC payloads itself, so peers should get the original bytes.
    fn is_static(&self) -> bool {
        false
    }
}

pub trait XClone {
    fn clone_box(&self) -> Box<dyn Serializer>;
}

impl<T> XClone for T
where
    T: Serializer + Clone + 'static,
{
    fn clone_box(&self) -> Box<dyn Serializer> {
        Box::new(self.clone())
    }
}

impl Clone for Box<dyn Serializer> {
    fn clone(&self) -> Box<dyn Serializer> {
        self.clone_box()
    }
}
