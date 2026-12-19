#[cfg(not(any(feature = "json", feature = "msgpack", feature = "cbor")))]
compile_error!("enable at least one serializer feature: json, msgpack or cbor");

#[cfg(feature = "cbor")]
mod cbor;
pub mod codec;
pub mod frame;
pub mod helpers;
#[cfg(feature = "json")]
mod json;
#[cfg(feature = "msgpack")]
mod msgpack;
pub mod serializer;
mod short;

/// Payload serializer ID for unencoded binary data.
pub const NONE_SERIALIZER_ID: u8 = 0;
pub mod payload;
