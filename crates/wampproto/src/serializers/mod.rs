mod cbor;
pub mod codec;
pub mod frame;
pub mod helpers;
mod json;
mod msgpack;
pub mod serializer;

/// Payload serializer ID for unencoded binary data.
pub const NONE_SERIALIZER_ID: u8 = 0;
pub mod payload;
