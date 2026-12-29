#![doc = include_str!("../README.md")]
#![cfg_attr(not(feature = "std"), no_std)]

#[cfg(not(any(feature = "std", feature = "portable")))]
compile_error!("enable the std or portable feature");

#[cfg(feature = "portable")]
extern crate alloc;

#[cfg(feature = "std")]
pub use xconn_core::*;

#[cfg(all(feature = "portable", not(feature = "std")))]
pub use wampproto;

#[cfg(feature = "iam")]
pub use xconn_iam as iam;

#[cfg(feature = "webrtc")]
pub use xconn_webrtc as webrtc;

#[cfg(feature = "portable")]
pub mod portable;

#[cfg(all(feature = "webrtc", feature = "services"))]
pub use xconn_webrtc::peer::{Config as PeerConfig, Endpoint, Peer, PeerClient, connect_managed};
