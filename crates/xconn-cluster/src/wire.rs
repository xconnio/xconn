//! Frames exchanged on a cluster link.
//!
//! Each side first sends [`MAGIC`]. After that, every frame is `len:vu type:u8 body`, where `len`
//! counts the type byte and the body. Body fields come in a fixed order:
//!
//! - `vu`: unsigned LEB128 varint in its shortest form, at most 10 bytes.
//! - `str`: `vu` length, then UTF-8 bytes. `bin`: `vu` length, then bytes.
//! - `sid`: string handle bound by [`Frame::Define`]; `0` means an inline `str` follows.
//! - `list<T>`: `vu` count, then the items.
//! - `flags`: one byte. Optional fields follow in bit order, present only when their bit is set.
//!   Bits a frame does not define must be zero.
//! - payload: always last, running to the end of the frame (see [`Payload`]).
//!
//! WAMP IDs (sessions, registrations, subscriptions, publications) lie in `1..=MAX_ID`. Decoding
//! borrows strings and payload bytes from the input.
use std::{fmt, str};

/// Sent by both sides before the first frame: `XCL` and the protocol version.
pub const MAGIC: [u8; 4] = *b"XCL\x01";
/// The largest frame accepted unless both sides announce a smaller limit.
pub const DEFAULT_MAX_FRAME: usize = 16 * 1024 * 1024;
/// WAMP IDs lie in `1..=MAX_ID`.
pub const MAX_ID: u64 = 1 << 53;
/// Node IDs lie in `1..=MAX_NODE`.
pub const MAX_NODE: u16 = 1023;
pub const NONCE_LEN: usize = 16;
pub const MAC_LEN: usize = 32;

const MAX_VARINT: usize = 10;

const HELLO: u8 = 0x01;
const WELCOME: u8 = 0x02;
const AUTH: u8 = 0x03;
const PING: u8 = 0x04;
const PONG: u8 = 0x05;
const GOODBYE: u8 = 0x06;
const SYNC_START: u8 = 0x07;
const SYNC_END: u8 = 0x08;
const DEFINE: u8 = 0x09;
const SESSION_JOIN: u8 = 0x10;
const SESSION_LEAVE: u8 = 0x11;
const REGISTER: u8 = 0x12;
const UNREGISTER: u8 = 0x13;
const SUBSCRIBE: u8 = 0x14;
const UNSUBSCRIBE: u8 = 0x15;
const CLAIM: u8 = 0x16;
const GRANT: u8 = 0x17;
const DENY: u8 = 0x18;
const KILL: u8 = 0x19;
const EVENT: u8 = 0x20;
const CALL: u8 = 0x30;
const CALL_MORE: u8 = 0x31;
const RESULT: u8 = 0x32;
const ERROR: u8 = 0x33;
const CANCEL: u8 = 0x34;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The frame length is zero or above the limit.
    FrameSize(u64),
    /// A field runs past the end of its frame.
    Truncated,
    /// A varint is longer than 10 bytes, overflows `u64` or is not in its shortest form.
    Varint,
    UnknownType(u8),
    /// A flags byte has a bit set that its frame does not define.
    ReservedFlags(u8),
    /// The named field holds a value outside its range.
    Invalid(&'static str),
    Utf8,
    /// Bytes are left after the last field.
    TrailingBytes,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::FrameSize(len) => write!(f, "invalid frame length {len}"),
            Error::Truncated => f.write_str("field runs past the end of the frame"),
            Error::Varint => f.write_str("invalid varint"),
            Error::UnknownType(code) => write!(f, "unknown frame type {code:#04x}"),
            Error::ReservedFlags(flags) => write!(f, "reserved flag bits set in {flags:#04x}"),
            Error::Invalid(field) => write!(f, "invalid {field}"),
            Error::Utf8 => f.write_str("string is not valid UTF-8"),
            Error::TrailingBytes => f.write_str("bytes left after the last field"),
        }
    }
}

impl std::error::Error for Error {}

/// A string sent as a handle bound by [`Frame::Define`], or inline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sid<'a> {
    /// A non-zero handle.
    Handle(u64),
    Inline(&'a str),
}

/// A list field: built from a slice to encode, or a view of the encoded items after decoding.
/// Decoding checks every item once and never allocates; encoding a decoded list copies its bytes.
#[derive(Clone, Copy)]
pub struct List<'a, T> {
    repr: Repr<'a, T>,
}

#[derive(Clone, Copy)]
enum Repr<'a, T> {
    Slice(&'a [T]),
    Wire { len: usize, bytes: &'a [u8] },
}

impl<'a, T: Copy> List<'a, T> {
    #[inline]
    pub const fn new(items: &'a [T]) -> Self {
        List {
            repr: Repr::Slice(items),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self.repr {
            Repr::Slice(items) => items.len(),
            Repr::Wire { len, .. } => len,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn items(&self, read: fn(&mut Reader<'a>) -> Result<T, Error>) -> impl Iterator<Item = T> + 'a {
        let (items, len, bytes) = match self.repr {
            Repr::Slice(items) => (items, 0, &[][..]),
            Repr::Wire { len, bytes } => (&[][..], len, bytes),
        };
        let mut reader = Reader { buf: bytes, pos: 0 };
        items
            .iter()
            .copied()
            .chain((0..len).map(move |_| read(&mut reader).expect("checked when decoded")))
    }
}

impl<'a> List<'a, u64> {
    /// Session IDs.
    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = u64> + 'a {
        self.items(Reader::id)
    }
}

impl<'a> List<'a, Sid<'a>> {
    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = Sid<'a>> + 'a {
        self.items(Reader::sid)
    }
}

impl<'a, T: Copy> From<&'a [T]> for List<'a, T> {
    fn from(items: &'a [T]) -> Self {
        List::new(items)
    }
}

impl PartialEq for List<'_, u64> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for List<'_, u64> {}

impl<'a> PartialEq for List<'a, Sid<'a>> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl<'a> Eq for List<'a, Sid<'a>> {}

impl fmt::Debug for List<'_, u64> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<'a> fmt::Debug for List<'a, Sid<'a>> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    Json = 1,
    MsgPack = 2,
    Cbor = 3,
}

/// Arguments of a call, result, error or event, never decoded on the link.
///
/// On the wire: `kind:u8`, then
/// - kind 0: nothing;
/// - kinds 1–3 ([`Codec`]): `count:u8` (1 = args, 2 = args and kwargs), then the element bytes as
///   they appeared in the client's message, never empty;
/// - kind `0x80 | id`: opaque bytes of payload serializer `id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Payload<'a> {
    Empty,
    Encoded {
        codec: Codec,
        kwargs: bool,
        data: &'a [u8],
    },
    /// `serializer` lies in `0..=127`.
    Serialized {
        serializer: u8,
        data: &'a [u8],
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Match {
    Exact = 0,
    Prefix = 1,
    Wildcard = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invoke {
    Single = 0,
    First = 1,
    Last = 2,
    RoundRobin = 3,
    Random = 4,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelMode {
    Kill = 1,
    KillNoWait = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GoodbyeReason {
    Shutdown = 0,
    ConfigMismatch = 1,
    ProtocolError = 2,
}

/// Delivers a publish to the receiver's subscribers. Session lists name only the receiver's
/// sessions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event<'a> {
    pub realm: Sid<'a>,
    pub topic: Sid<'a>,
    pub publication: u64,
    /// Bit 0: set when the publisher asked for `disclose_me`.
    pub publisher: Option<u64>,
    /// Bits 1 to 6.
    pub filters: Filters<'a>,
    pub payload: Payload<'a>,
}

/// The subscriber filters of an event to build, each list present only when the publisher gave
/// it. Session lists name only the receiver's sessions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FilterLists<'a> {
    /// Bit 1.
    pub exclude: Option<List<'a, u64>>,
    /// Bit 2.
    pub eligible: Option<List<'a, u64>>,
    /// Bit 3.
    pub exclude_authid: Option<List<'a, Sid<'a>>>,
    /// Bit 4.
    pub eligible_authid: Option<List<'a, Sid<'a>>>,
    /// Bit 5.
    pub exclude_authrole: Option<List<'a, Sid<'a>>>,
    /// Bit 6.
    pub eligible_authrole: Option<List<'a, Sid<'a>>>,
}

/// An event's subscriber filters. Most events have none, and the six lists would make every
/// [`Frame`] large, so an event holds one small view: a decoded event points at the checked list
/// bytes and reads a list only when asked; an event to send points at [`FilterLists`].
#[derive(Clone, Copy)]
pub struct Filters<'a> {
    repr: FiltersRepr<'a>,
}

#[derive(Clone, Copy)]
enum FiltersRepr<'a> {
    Lists(&'a FilterLists<'a>),
    /// Bit `i` set when list `i` is present; `bytes` holds the present lists in order.
    Wire {
        present: u8,
        bytes: &'a [u8],
    },
}

impl<'a> Filters<'a> {
    /// No filters.
    pub const NONE: Filters<'static> = Filters {
        repr: FiltersRepr::Wire { present: 0, bytes: &[] },
    };

    #[inline]
    pub const fn new(lists: &'a FilterLists<'a>) -> Self {
        Filters {
            repr: FiltersRepr::Lists(lists),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.present() == 0
    }

    pub fn exclude(&self) -> Option<List<'a, u64>> {
        match self.repr {
            FiltersRepr::Lists(lists) => lists.exclude,
            FiltersRepr::Wire { .. } => self.wire(0),
        }
    }

    pub fn eligible(&self) -> Option<List<'a, u64>> {
        match self.repr {
            FiltersRepr::Lists(lists) => lists.eligible,
            FiltersRepr::Wire { .. } => self.wire(1),
        }
    }

    pub fn exclude_authid(&self) -> Option<List<'a, Sid<'a>>> {
        match self.repr {
            FiltersRepr::Lists(lists) => lists.exclude_authid,
            FiltersRepr::Wire { .. } => self.wire(2),
        }
    }

    pub fn eligible_authid(&self) -> Option<List<'a, Sid<'a>>> {
        match self.repr {
            FiltersRepr::Lists(lists) => lists.eligible_authid,
            FiltersRepr::Wire { .. } => self.wire(3),
        }
    }

    pub fn exclude_authrole(&self) -> Option<List<'a, Sid<'a>>> {
        match self.repr {
            FiltersRepr::Lists(lists) => lists.exclude_authrole,
            FiltersRepr::Wire { .. } => self.wire(4),
        }
    }

    pub fn eligible_authrole(&self) -> Option<List<'a, Sid<'a>>> {
        match self.repr {
            FiltersRepr::Lists(lists) => lists.eligible_authrole,
            FiltersRepr::Wire { .. } => self.wire(5),
        }
    }

    /// Bit `i` set when list `i` is present.
    fn present(&self) -> u8 {
        match self.repr {
            FiltersRepr::Lists(lists) => {
                bit(0, lists.exclude.is_some())
                    | bit(1, lists.eligible.is_some())
                    | bit(2, lists.exclude_authid.is_some())
                    | bit(3, lists.eligible_authid.is_some())
                    | bit(4, lists.exclude_authrole.is_some())
                    | bit(5, lists.eligible_authrole.is_some())
            }
            FiltersRepr::Wire { present, .. } => present,
        }
    }

    /// List `index` of a decoded event, found by skipping the lists before it. The first two hold
    /// IDs, the rest string handles.
    fn wire<T: Copy>(&self, index: u32) -> Option<List<'a, T>> {
        let FiltersRepr::Wire { present, bytes } = self.repr else {
            return None;
        };
        if present & (1 << index) == 0 {
            return None;
        }
        let mut reader = Reader { buf: bytes, pos: 0 };
        for i in 0..=index {
            if present & (1 << i) == 0 {
                continue;
            }
            let (len, start) = (reader.len().expect("checked when decoded"), reader.pos);
            for _ in 0..len {
                if i < 2 {
                    reader.id().map(drop)
                } else {
                    reader.sid().map(drop)
                }
                .expect("checked when decoded");
            }
            if i == index {
                return Some(List {
                    repr: Repr::Wire {
                        len,
                        bytes: &bytes[start..reader.pos],
                    },
                });
            }
        }
        None
    }

    fn write(&self, s: &mut Vec<u8>) -> Result<(), Error> {
        match self.repr {
            FiltersRepr::Lists(lists) => {
                for ids in [&lists.exclude, &lists.eligible].into_iter().flatten() {
                    put_list(s, ids, |s, id| put_id(s, *id))?;
                }
                let names = [
                    &lists.exclude_authid,
                    &lists.eligible_authid,
                    &lists.exclude_authrole,
                    &lists.eligible_authrole,
                ];
                for sids in names.into_iter().flatten() {
                    put_list(s, sids, put_sid)?;
                }
            }
            FiltersRepr::Wire { bytes, .. } => s.extend_from_slice(bytes),
        }
        Ok(())
    }
}

impl Default for Filters<'_> {
    fn default() -> Self {
        Filters::NONE
    }
}

impl PartialEq for Filters<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.exclude() == other.exclude()
            && self.eligible() == other.eligible()
            && self.exclude_authid() == other.exclude_authid()
            && self.eligible_authid() == other.eligible_authid()
            && self.exclude_authrole() == other.exclude_authrole()
            && self.eligible_authrole() == other.eligible_authrole()
    }
}

impl Eq for Filters<'_> {}

impl fmt::Debug for Filters<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Filters")
            .field("exclude", &self.exclude())
            .field("eligible", &self.eligible())
            .field("exclude_authid", &self.exclude_authid())
            .field("eligible_authid", &self.eligible_authid())
            .field("exclude_authrole", &self.exclude_authrole())
            .field("eligible_authrole", &self.eligible_authrole())
            .finish()
    }
}

/// Invokes a callee that lives on the receiver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call<'a> {
    pub request: u64,
    pub registration: u64,
    pub callee: u64,
    /// Bit 0: set when the caller asked for `disclose_me`.
    pub caller: Option<u64>,
    /// Bit 1.
    pub receive_progress: bool,
    /// Bit 2: more [`Frame::CallMore`] chunks follow.
    pub progress: bool,
    /// Bit 3: the called URI, for pattern-based registrations.
    pub procedure: Option<Sid<'a>>,
    pub payload: Payload<'a>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame<'a> {
    Hello {
        node: u16,
        incarnation: u64,
        cluster: &'a str,
        nonce: [u8; NONCE_LEN],
        features: u64,
        max_frame: u64,
    },
    Welcome {
        node: u16,
        incarnation: u64,
        nonce: [u8; NONCE_LEN],
        mac: [u8; MAC_LEN],
        features: u64,
        max_frame: u64,
    },
    Auth {
        mac: [u8; MAC_LEN],
    },
    Ping {
        token: u64,
    },
    Pong {
        token: u64,
    },
    Goodbye {
        reason: GoodbyeReason,
    },
    SyncStart,
    SyncEnd,
    Define {
        id: u64,
        value: &'a str,
    },
    SessionJoin {
        session: u64,
        realm: Sid<'a>,
        authid: Sid<'a>,
        authrole: Sid<'a>,
        authmethod: Sid<'a>,
        /// Bit 0.
        authprovider: Option<Sid<'a>>,
        /// Bit 1.
        pubkey: Option<&'a str>,
        /// Bit 2: MessagePack.
        authextra: Option<&'a [u8]>,
    },
    SessionLeave {
        session: u64,
    },
    Register {
        realm: Sid<'a>,
        registration: u64,
        callee: u64,
        /// The `Claim` request this register uses, so the owner releases exactly that grant. 0
        /// when there is none, such as in a sync.
        claim: u64,
        procedure: Sid<'a>,
        matching: Match,
        invoke: Invoke,
    },
    Unregister {
        registration: u64,
        callee: u64,
    },
    /// The sender has subscribers for `topic`. `subscription` is an interest ID the sender
    /// assigns across all its realms, not a broker's per-realm subscription ID.
    Subscribe {
        realm: Sid<'a>,
        subscription: u64,
        topic: Sid<'a>,
        matching: Match,
    },
    Unsubscribe {
        subscription: u64,
    },
    Claim {
        request: u64,
        realm: Sid<'a>,
        procedure: Sid<'a>,
        matching: Match,
        invoke: Invoke,
    },
    Grant {
        request: u64,
        registration: u64,
    },
    Deny {
        request: u64,
        error: Sid<'a>,
    },
    Kill {
        session: u64,
        reason: Sid<'a>,
        /// Bit 0.
        message: Option<&'a str>,
    },
    Event(Event<'a>),
    Call(Call<'a>),
    CallMore {
        request: u64,
        /// Bit 0: more chunks follow.
        progress: bool,
        payload: Payload<'a>,
    },
    Result {
        request: u64,
        /// Bit 0: more results follow.
        progress: bool,
        payload: Payload<'a>,
    },
    Error {
        request: u64,
        error: Sid<'a>,
        payload: Payload<'a>,
    },
    Cancel {
        request: u64,
        mode: CancelMode,
    },
}

/// Append `frame` to `out`. Nothing is written when the frame holds an invalid value.
#[inline]
pub fn encode(frame: &Frame<'_>, out: &mut Vec<u8>) -> Result<(), Error> {
    let data = encode_header(frame, out)?;
    out.extend_from_slice(data);
    Ok(())
}

/// Append `frame` to `out` without its payload data, and return that data. Writing the two back
/// to back, for example as two `IoSlice`s in one `writev`, sends the frame without copying the
/// payload. Nothing is written when the frame holds an invalid value.
pub fn encode_header<'p>(frame: &Frame<'p>, out: &mut Vec<u8>) -> Result<&'p [u8], Error> {
    let start = out.len();
    // One byte for the length: it covers frames under 128 bytes, the common case.
    out.push(0);
    let data = match frame.write(out) {
        Ok(data) => data,
        Err(err) => {
            out.truncate(start);
            return Err(err);
        }
    };
    let header = out.len() - start - 1;
    let mut len = [0; MAX_VARINT];
    let width = varint(&mut len, (header + data.len()) as u64);
    if width > 1 {
        // Only the header moves; the payload is not in `out` yet.
        out.resize(out.len() + width - 1, 0);
        out.copy_within(start + 1..start + 1 + header, start + width);
    }
    // Byte by byte, for the same reason as in `put_vu`.
    for (at, byte) in out[start..start + width].iter_mut().zip(len) {
        *at = byte;
    }
    Ok(data)
}

/// Decode the frame at the start of `buf`, returning it with the number of bytes it took.
/// `Ok(None)` means `buf` holds only part of a frame. A frame longer than `max_frame` is refused
/// as soon as its length is read.
pub fn decode(buf: &[u8], max_frame: usize) -> Result<Option<(Frame<'_>, usize)>, Error> {
    let Some((start, end)) = bounds(buf, max_frame)? else {
        return Ok(None);
    };
    if buf.len() < end {
        return Ok(None);
    }
    let frame = Frame::read(Reader {
        buf: &buf[start..end],
        pos: 0,
    })?;
    Ok(Some((frame, end)))
}

/// The length of the frame at the start of `buf`, its length prefix included, without decoding
/// it. `Ok(None)` means `buf` ends inside the length prefix. The frame itself may not have fully
/// arrived yet. A frame longer than `max_frame` is refused, as in [`decode`].
pub fn frame_len(buf: &[u8], max_frame: usize) -> Result<Option<usize>, Error> {
    Ok(bounds(buf, max_frame)?.map(|(_, end)| end))
}

/// Where the body of the frame at the start of `buf` starts and ends.
fn bounds(buf: &[u8], max_frame: usize) -> Result<Option<(usize, usize)>, Error> {
    let mut reader = Reader { buf, pos: 0 };
    let len = match reader.vu() {
        Ok(len) => len,
        Err(Error::Truncated) => return Ok(None),
        Err(err) => return Err(err),
    };
    if len == 0 || len > max_frame as u64 {
        return Err(Error::FrameSize(len));
    }
    Ok(Some((reader.pos, reader.pos.saturating_add(len as usize))))
}

impl<'a> Frame<'a> {
    fn read(mut r: Reader<'a>) -> Result<Self, Error> {
        let frame = match r.u8()? {
            HELLO => Frame::Hello {
                node: r.node()?,
                incarnation: r.vu()?,
                cluster: r.str()?,
                nonce: r.array()?,
                features: r.vu()?,
                max_frame: r.vu()?,
            },
            WELCOME => Frame::Welcome {
                node: r.node()?,
                incarnation: r.vu()?,
                nonce: r.array()?,
                mac: r.array()?,
                features: r.vu()?,
                max_frame: r.vu()?,
            },
            AUTH => Frame::Auth { mac: r.array()? },
            PING => Frame::Ping { token: r.vu()? },
            PONG => Frame::Pong { token: r.vu()? },
            GOODBYE => Frame::Goodbye {
                reason: match r.u8()? {
                    0 => GoodbyeReason::Shutdown,
                    1 => GoodbyeReason::ConfigMismatch,
                    2 => GoodbyeReason::ProtocolError,
                    _ => return Err(Error::Invalid("goodbye reason")),
                },
            },
            SYNC_START => Frame::SyncStart,
            SYNC_END => Frame::SyncEnd,
            DEFINE => Frame::Define {
                id: match r.vu()? {
                    0 => return Err(Error::Invalid("string handle")),
                    id => id,
                },
                value: r.str()?,
            },
            SESSION_JOIN => {
                let session = r.id()?;
                let realm = r.sid()?;
                let authid = r.sid()?;
                let authrole = r.sid()?;
                let authmethod = r.sid()?;
                let flags = r.flags(0b111)?;
                Frame::SessionJoin {
                    session,
                    realm,
                    authid,
                    authrole,
                    authmethod,
                    authprovider: r.optional(flags & 1 != 0, Reader::sid)?,
                    pubkey: r.optional(flags & 2 != 0, Reader::str)?,
                    authextra: r.optional(flags & 4 != 0, Reader::bin)?,
                }
            }
            SESSION_LEAVE => Frame::SessionLeave { session: r.id()? },
            REGISTER => Frame::Register {
                realm: r.sid()?,
                registration: r.id()?,
                callee: r.id()?,
                claim: r.vu()?,
                procedure: r.sid()?,
                matching: r.matching()?,
                invoke: r.invoke()?,
            },
            UNREGISTER => Frame::Unregister {
                registration: r.id()?,
                callee: r.id()?,
            },
            SUBSCRIBE => Frame::Subscribe {
                realm: r.sid()?,
                subscription: r.id()?,
                topic: r.sid()?,
                matching: r.matching()?,
            },
            UNSUBSCRIBE => Frame::Unsubscribe { subscription: r.id()? },
            CLAIM => Frame::Claim {
                request: r.vu()?,
                realm: r.sid()?,
                procedure: r.sid()?,
                matching: r.matching()?,
                invoke: r.invoke()?,
            },
            GRANT => Frame::Grant {
                request: r.vu()?,
                registration: r.id()?,
            },
            DENY => Frame::Deny {
                request: r.vu()?,
                error: r.sid()?,
            },
            KILL => {
                let session = r.id()?;
                let reason = r.sid()?;
                let flags = r.flags(0b1)?;
                Frame::Kill {
                    session,
                    reason,
                    message: r.optional(flags & 1 != 0, Reader::str)?,
                }
            }
            EVENT => {
                let realm = r.sid()?;
                let flags = r.flags(0b0111_1111)?;
                Frame::Event(Event {
                    realm,
                    topic: r.sid()?,
                    publication: r.id()?,
                    publisher: r.optional(flags & 0x01 != 0, Reader::id)?,
                    filters: r.filters(flags >> 1)?,
                    payload: r.payload()?,
                })
            }
            CALL => {
                let request = r.vu()?;
                let flags = r.flags(0b1111)?;
                Frame::Call(Call {
                    request,
                    registration: r.id()?,
                    callee: r.id()?,
                    caller: r.optional(flags & 1 != 0, Reader::id)?,
                    receive_progress: flags & 2 != 0,
                    progress: flags & 4 != 0,
                    procedure: r.optional(flags & 8 != 0, Reader::sid)?,
                    payload: r.payload()?,
                })
            }
            CALL_MORE => Frame::CallMore {
                request: r.vu()?,
                progress: r.flags(0b1)? != 0,
                payload: r.payload()?,
            },
            RESULT => Frame::Result {
                request: r.vu()?,
                progress: r.flags(0b1)? != 0,
                payload: r.payload()?,
            },
            ERROR => Frame::Error {
                request: r.vu()?,
                error: r.sid()?,
                payload: r.payload()?,
            },
            CANCEL => Frame::Cancel {
                request: r.vu()?,
                mode: match r.u8()? {
                    1 => CancelMode::Kill,
                    2 => CancelMode::KillNoWait,
                    _ => return Err(Error::Invalid("cancel mode")),
                },
            },
            code => return Err(Error::UnknownType(code)),
        };
        if r.pos != r.buf.len() {
            return Err(Error::TrailingBytes);
        }
        Ok(frame)
    }

    fn write(&self, s: &mut Vec<u8>) -> Result<&'a [u8], Error> {
        let mut data: &'a [u8] = &[];
        match self {
            Frame::Hello {
                node,
                incarnation,
                cluster,
                nonce,
                features,
                max_frame,
            } => {
                s.push(HELLO);
                put_node(s, *node)?;
                put_vu(s, *incarnation);
                put_str(s, cluster);
                s.extend_from_slice(nonce);
                put_vu(s, *features);
                put_vu(s, *max_frame);
            }
            Frame::Welcome {
                node,
                incarnation,
                nonce,
                mac,
                features,
                max_frame,
            } => {
                s.push(WELCOME);
                put_node(s, *node)?;
                put_vu(s, *incarnation);
                s.extend_from_slice(nonce);
                s.extend_from_slice(mac);
                put_vu(s, *features);
                put_vu(s, *max_frame);
            }
            Frame::Auth { mac } => {
                s.push(AUTH);
                s.extend_from_slice(mac);
            }
            Frame::Ping { token } => {
                s.push(PING);
                put_vu(s, *token);
            }
            Frame::Pong { token } => {
                s.push(PONG);
                put_vu(s, *token);
            }
            Frame::Goodbye { reason } => s.extend_from_slice(&[GOODBYE, *reason as u8]),
            Frame::SyncStart => s.extend_from_slice(&[SYNC_START]),
            Frame::SyncEnd => s.extend_from_slice(&[SYNC_END]),
            Frame::Define { id, value } => {
                if *id == 0 {
                    return Err(Error::Invalid("string handle"));
                }
                s.push(DEFINE);
                put_vu(s, *id);
                put_str(s, value);
            }
            Frame::SessionJoin {
                session,
                realm,
                authid,
                authrole,
                authmethod,
                authprovider,
                pubkey,
                authextra,
            } => {
                s.push(SESSION_JOIN);
                put_id(s, *session)?;
                put_sid(s, realm)?;
                put_sid(s, authid)?;
                put_sid(s, authrole)?;
                put_sid(s, authmethod)?;
                s.extend_from_slice(&[bit(0, authprovider.is_some())
                    | bit(1, pubkey.is_some())
                    | bit(2, authextra.is_some())]);
                if let Some(authprovider) = authprovider {
                    put_sid(s, authprovider)?;
                }
                if let Some(pubkey) = pubkey {
                    put_str(s, pubkey);
                }
                if let Some(authextra) = authextra {
                    put_bin(s, authextra);
                }
            }
            Frame::SessionLeave { session } => {
                s.push(SESSION_LEAVE);
                put_id(s, *session)?;
            }
            Frame::Register {
                realm,
                registration,
                callee,
                claim,
                procedure,
                matching,
                invoke,
            } => {
                s.push(REGISTER);
                put_sid(s, realm)?;
                put_id(s, *registration)?;
                put_id(s, *callee)?;
                put_vu(s, *claim);
                put_sid(s, procedure)?;
                s.extend_from_slice(&[*matching as u8, *invoke as u8]);
            }
            Frame::Unregister { registration, callee } => {
                s.push(UNREGISTER);
                put_id(s, *registration)?;
                put_id(s, *callee)?;
            }
            Frame::Subscribe {
                realm,
                subscription,
                topic,
                matching,
            } => {
                s.push(SUBSCRIBE);
                put_sid(s, realm)?;
                put_id(s, *subscription)?;
                put_sid(s, topic)?;
                s.push(*matching as u8);
            }
            Frame::Unsubscribe { subscription } => {
                s.push(UNSUBSCRIBE);
                put_id(s, *subscription)?;
            }
            Frame::Claim {
                request,
                realm,
                procedure,
                matching,
                invoke,
            } => {
                s.push(CLAIM);
                put_vu(s, *request);
                put_sid(s, realm)?;
                put_sid(s, procedure)?;
                s.extend_from_slice(&[*matching as u8, *invoke as u8]);
            }
            Frame::Grant { request, registration } => {
                s.push(GRANT);
                put_vu(s, *request);
                put_id(s, *registration)?;
            }
            Frame::Deny { request, error } => {
                s.push(DENY);
                put_vu(s, *request);
                put_sid(s, error)?;
            }
            Frame::Kill {
                session,
                reason,
                message,
            } => {
                s.push(KILL);
                put_id(s, *session)?;
                put_sid(s, reason)?;
                s.push(bit(0, message.is_some()));
                if let Some(message) = message {
                    put_str(s, message);
                }
            }
            Frame::Event(event) => {
                s.push(EVENT);
                put_sid(s, &event.realm)?;
                s.push(bit(0, event.publisher.is_some()) | event.filters.present() << 1);
                put_sid(s, &event.topic)?;
                put_id(s, event.publication)?;
                if let Some(publisher) = event.publisher {
                    put_id(s, publisher)?;
                }
                event.filters.write(s)?;
                data = put_payload(s, &event.payload)?;
            }
            Frame::Call(call) => {
                s.push(CALL);
                put_vu(s, call.request);
                s.extend_from_slice(&[bit(0, call.caller.is_some())
                    | bit(1, call.receive_progress)
                    | bit(2, call.progress)
                    | bit(3, call.procedure.is_some())]);
                put_id(s, call.registration)?;
                put_id(s, call.callee)?;
                if let Some(caller) = call.caller {
                    put_id(s, caller)?;
                }
                if let Some(procedure) = &call.procedure {
                    put_sid(s, procedure)?;
                }
                data = put_payload(s, &call.payload)?;
            }
            Frame::CallMore {
                request,
                progress,
                payload,
            } => {
                s.push(CALL_MORE);
                put_vu(s, *request);
                s.push(bit(0, *progress));
                data = put_payload(s, payload)?;
            }
            Frame::Result {
                request,
                progress,
                payload,
            } => {
                s.push(RESULT);
                put_vu(s, *request);
                s.push(bit(0, *progress));
                data = put_payload(s, payload)?;
            }
            Frame::Error {
                request,
                error,
                payload,
            } => {
                s.push(ERROR);
                put_vu(s, *request);
                put_sid(s, error)?;
                data = put_payload(s, payload)?;
            }
            Frame::Cancel { request, mode } => {
                s.push(CANCEL);
                put_vu(s, *request);
                s.push(*mode as u8);
            }
        }
        Ok(data)
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        if self.buf.len() - self.pos < len {
            return Err(Error::Truncated);
        }
        let bytes = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(bytes)
    }

    fn u8(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        Ok(self.take(N)?.try_into().expect("take returns N bytes"))
    }

    #[inline]
    fn vu(&mut self) -> Result<u64, Error> {
        match self.buf.get(self.pos) {
            Some(&byte) if byte < 0x80 => {
                self.pos += 1;
                Ok(byte.into())
            }
            _ => self.vu_long(),
        }
    }

    fn vu_long(&mut self) -> Result<u64, Error> {
        let mut value = 0;
        for i in 0..MAX_VARINT {
            let byte = self.u8()?;
            if i == MAX_VARINT - 1 && byte > 1 {
                return Err(Error::Varint);
            }
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte & 0x80 == 0 {
                if byte == 0 && i > 0 {
                    return Err(Error::Varint);
                }
                return Ok(value);
            }
        }
        unreachable!("the tenth byte has no continuation bit")
    }

    fn id(&mut self) -> Result<u64, Error> {
        match self.vu()? {
            id @ 1..=MAX_ID => Ok(id),
            _ => Err(Error::Invalid("ID")),
        }
    }

    fn node(&mut self) -> Result<u16, Error> {
        match self.vu()? {
            node @ 1.. if node <= MAX_NODE.into() => Ok(node as u16),
            _ => Err(Error::Invalid("node ID")),
        }
    }

    fn len(&mut self) -> Result<usize, Error> {
        let len = self.vu()?;
        if len > (self.buf.len() - self.pos) as u64 {
            return Err(Error::Truncated);
        }
        Ok(len as usize)
    }

    fn bin(&mut self) -> Result<&'a [u8], Error> {
        let len = self.len()?;
        self.take(len)
    }

    fn str(&mut self) -> Result<&'a str, Error> {
        str::from_utf8(self.bin()?).map_err(|_| Error::Utf8)
    }

    fn sid(&mut self) -> Result<Sid<'a>, Error> {
        match self.vu()? {
            0 => Ok(Sid::Inline(self.str()?)),
            id => Ok(Sid::Handle(id)),
        }
    }

    fn flags(&mut self, defined: u8) -> Result<u8, Error> {
        let flags = self.u8()?;
        if flags & !defined != 0 {
            return Err(Error::ReservedFlags(flags));
        }
        Ok(flags)
    }

    fn optional<T>(
        &mut self,
        present: bool,
        read: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<Option<T>, Error> {
        if present { read(self).map(Some) } else { Ok(None) }
    }

    /// Each item takes at least one byte, so a count above the bytes left is refused at once.
    /// Check the event filter lists marked in `present` and return a view of their bytes.
    #[inline]
    fn filters(&mut self, present: u8) -> Result<Filters<'a>, Error> {
        if present == 0 {
            return Ok(Filters::NONE);
        }
        self.filter_lists(present)
    }

    #[inline(never)]
    fn filter_lists(&mut self, present: u8) -> Result<Filters<'a>, Error> {
        let start = self.pos;
        for i in 0..6 {
            if present & (1 << i) != 0 {
                if i < 2 {
                    self.list(Reader::id)?;
                } else {
                    self.list(Reader::sid)?;
                }
            }
        }
        Ok(Filters {
            repr: FiltersRepr::Wire {
                present,
                bytes: &self.buf[start..self.pos],
            },
        })
    }

    fn list<T: Copy>(&mut self, read: fn(&mut Self) -> Result<T, Error>) -> Result<List<'a, T>, Error> {
        let len = self.len()?;
        let start = self.pos;
        for _ in 0..len {
            read(self)?;
        }
        Ok(List {
            repr: Repr::Wire {
                len,
                bytes: &self.buf[start..self.pos],
            },
        })
    }

    fn matching(&mut self) -> Result<Match, Error> {
        match self.u8()? {
            0 => Ok(Match::Exact),
            1 => Ok(Match::Prefix),
            2 => Ok(Match::Wildcard),
            _ => Err(Error::Invalid("match policy")),
        }
    }

    fn invoke(&mut self) -> Result<Invoke, Error> {
        match self.u8()? {
            0 => Ok(Invoke::Single),
            1 => Ok(Invoke::First),
            2 => Ok(Invoke::Last),
            3 => Ok(Invoke::RoundRobin),
            4 => Ok(Invoke::Random),
            _ => Err(Error::Invalid("invoke policy")),
        }
    }

    fn payload(&mut self) -> Result<Payload<'a>, Error> {
        let kind = self.u8()?;
        let codec = match kind {
            0 => return Ok(Payload::Empty),
            1 => Codec::Json,
            2 => Codec::MsgPack,
            3 => Codec::Cbor,
            0x80.. => {
                return Ok(Payload::Serialized {
                    serializer: kind & 0x7f,
                    data: self.take(self.buf.len() - self.pos)?,
                });
            }
            _ => return Err(Error::Invalid("payload kind")),
        };
        let kwargs = match self.u8()? {
            1 => false,
            2 => true,
            _ => return Err(Error::Invalid("payload count")),
        };
        // The count promises at least one element, so its bytes can't be empty.
        let data = self.take(self.buf.len() - self.pos)?;
        if data.is_empty() {
            return Err(Error::Invalid("payload data"));
        }
        Ok(Payload::Encoded { codec, kwargs, data })
    }
}

fn bit(n: u8, set: bool) -> u8 {
    u8::from(set) << n
}

/// Write `value` as a varint at the start of `buf`, returning its width.
fn varint(buf: &mut [u8; MAX_VARINT], mut value: u64) -> usize {
    let mut width = 0;
    while value >= 0x80 {
        buf[width] = value as u8 | 0x80;
        value >>= 7;
        width += 1;
    }
    buf[width] = value as u8;
    width + 1
}

#[inline]
fn put_vu(s: &mut Vec<u8>, mut value: u64) {
    // Byte by byte: copying a few bytes from a stack buffer becomes a `memcpy` call that costs
    // more than the whole varint.
    while value >= 0x80 {
        s.push(value as u8 | 0x80);
        value >>= 7;
    }
    s.push(value as u8);
}

fn put_id(s: &mut Vec<u8>, id: u64) -> Result<(), Error> {
    if !(1..=MAX_ID).contains(&id) {
        return Err(Error::Invalid("ID"));
    }
    put_vu(s, id);
    Ok(())
}

fn put_node(s: &mut Vec<u8>, node: u16) -> Result<(), Error> {
    if !(1..=MAX_NODE).contains(&node) {
        return Err(Error::Invalid("node ID"));
    }
    put_vu(s, node.into());
    Ok(())
}

fn put_bin(s: &mut Vec<u8>, bytes: &[u8]) {
    put_vu(s, bytes.len() as u64);
    s.extend_from_slice(bytes);
}

fn put_str(s: &mut Vec<u8>, value: &str) {
    put_bin(s, value.as_bytes());
}

fn put_sid(s: &mut Vec<u8>, sid: &Sid<'_>) -> Result<(), Error> {
    match sid {
        Sid::Handle(0) => return Err(Error::Invalid("string handle")),
        Sid::Handle(id) => put_vu(s, *id),
        Sid::Inline(value) => {
            s.push(0);
            put_str(s, value);
        }
    }
    Ok(())
}

fn put_payload<'p>(s: &mut Vec<u8>, payload: &Payload<'p>) -> Result<&'p [u8], Error> {
    match *payload {
        Payload::Empty => {
            s.push(0);
            Ok(&[])
        }
        Payload::Encoded { codec, kwargs, data } => {
            if data.is_empty() {
                return Err(Error::Invalid("payload data"));
            }
            s.extend_from_slice(&[codec as u8, if kwargs { 2 } else { 1 }]);
            Ok(data)
        }
        Payload::Serialized { serializer, data } => {
            if serializer > 0x7f {
                return Err(Error::Invalid("payload serializer"));
            }
            s.push(0x80 | serializer);
            Ok(data)
        }
    }
}

fn put_list<'a, T: Copy>(
    s: &mut Vec<u8>,
    list: &List<'a, T>,
    write: impl Fn(&mut Vec<u8>, &T) -> Result<(), Error>,
) -> Result<(), Error> {
    put_vu(s, list.len() as u64);
    match list.repr {
        Repr::Slice(items) => items.iter().try_for_each(|item| write(s, item)),
        Repr::Wire { bytes, .. } => {
            s.extend_from_slice(bytes);
            Ok(())
        }
    }
}
