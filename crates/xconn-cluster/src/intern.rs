//! String handles: each side names a realm, URI, authid, authrole or authmethod once per link with
//! `Define`, then sends its handle. Both tables live as long as the link and start empty on every
//! connect.
//!
//! Handles are defined in order, starting at 1. A table stops growing at [`MAX_TABLE_BYTES`],
//! counting [`ENTRY_COST`] bytes per entry on top of its text; strings after that, and strings
//! longer than [`MAX_INTERNED`], go inline.
use crate::wire::{self, Frame, Sid};
use foldhash::{HashMap, HashMapExt};
use std::fmt;

pub const MAX_TABLE_BYTES: usize = 1024 * 1024;
pub const ENTRY_COST: usize = 32;
pub const MAX_INTERNED: usize = 255;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// `Define` skipped a handle or bound one twice.
    OutOfOrder(u64),
    UnknownHandle(u64),
    /// The peer defined more than [`MAX_TABLE_BYTES`].
    Full,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::OutOfOrder(id) => write!(f, "string handle {id} defined out of order"),
            Error::UnknownHandle(id) => write!(f, "unknown string handle {id}"),
            Error::Full => f.write_str("string table is full"),
        }
    }
}

impl std::error::Error for Error {}

/// The handles this side sends.
#[derive(Debug, Default)]
pub struct Interner {
    handles: HashMap<Box<str>, u64>,
    bytes: usize,
}

impl Interner {
    pub fn new() -> Self {
        Interner {
            handles: HashMap::new(),
            bytes: 0,
        }
    }

    /// The field to send for `value`. A string sent for the first time is defined: its `Define`
    /// frame is appended to `out`, which must reach the peer before the frame that uses it. The
    /// handle counts as defined from then on, so every byte appended to `out` must be sent: if they
    /// are dropped, the link must be closed.
    #[inline]
    pub fn sid<'s>(&mut self, value: &'s str, out: &mut Vec<u8>) -> Sid<'s> {
        match self.handles.get(value) {
            Some(&id) => Sid::Handle(id),
            None => self.define(value, out),
        }
    }

    fn define<'s>(&mut self, value: &'s str, out: &mut Vec<u8>) -> Sid<'s> {
        let cost = value.len() + ENTRY_COST;
        if value.len() > MAX_INTERNED || self.bytes + cost > MAX_TABLE_BYTES {
            return Sid::Inline(value);
        }
        let id = self.handles.len() as u64 + 1;
        wire::encode(&Frame::Define { id, value }, out).expect("handles start at 1");
        self.handles.insert(value.into(), id);
        self.bytes += cost;
        Sid::Handle(id)
    }

    /// Forget every handle, for a new connection.
    pub fn clear(&mut self) {
        self.handles.clear();
        self.bytes = 0;
    }
}

/// The handles the peer defined.
#[derive(Debug, Default)]
pub struct Strings {
    values: Vec<Box<str>>,
    bytes: usize,
}

impl Strings {
    pub fn new() -> Self {
        Strings::default()
    }

    /// Apply the peer's `Define`.
    pub fn define(&mut self, id: u64, value: &str) -> Result<(), Error> {
        if id != self.values.len() as u64 + 1 {
            return Err(Error::OutOfOrder(id));
        }
        let cost = value.len() + ENTRY_COST;
        if value.len() > MAX_INTERNED || self.bytes + cost > MAX_TABLE_BYTES {
            return Err(Error::Full);
        }
        self.values.push(value.into());
        self.bytes += cost;
        Ok(())
    }

    /// The text of a field from a frame.
    #[inline]
    pub fn resolve<'s>(&'s self, sid: Sid<'s>) -> Result<&'s str, Error> {
        match sid {
            Sid::Inline(value) => Ok(value),
            Sid::Handle(id) => id
                .checked_sub(1)
                .and_then(|index| usize::try_from(index).ok())
                .and_then(|index| self.values.get(index))
                .map(|value| &**value)
                .ok_or(Error::UnknownHandle(id)),
        }
    }

    /// Forget every handle, for a new connection.
    pub fn clear(&mut self) {
        self.values.clear();
        self.bytes = 0;
    }
}
