//! Frames queued for one link, written with as few `writev` calls as possible.
//!
//! Headers, control frames and small payloads are copied into one reused buffer, and consecutive
//! copied bytes form one `IoSlice`. A payload of [`INLINE_MAX`] bytes or more stays where it is: the
//! batch keeps a [`Bytes`] reference to it, so it is never copied before the kernel reads it.
//!
//! Zero-copy is not always allocation-free: the first slice of a `Bytes` made from a `Vec` may
//! allocate its shared reference count, once per source buffer. A kept slice also keeps the whole
//! source buffer alive until it is written, so a payload is kept only when it is at least
//! 1/[`MAX_PINNED`] of its source; smaller ones are copied. Memory held by a batch is then at most
//! [`MAX_PINNED`] times [`Batch::len`].
use crate::wire::{self, Error, Frame};
use bytes::Bytes;
use std::collections::VecDeque;
use std::io::IoSlice;

/// Payloads shorter than this are copied; a separate `IoSlice` costs more than the copy.
pub const INLINE_MAX: usize = 256;
/// A payload is kept by reference only when its source buffer is at most this many times larger.
pub const MAX_PINNED: usize = 4;

/// Written bytes at the front of the buffer are dropped once there are this many and they are at
/// least half of it, so a link that never drains fully does not grow the buffer forever.
const COMPACT_AFTER: usize = 64 * 1024;

/// The least an empty batch keeps. Every [`SHRINK_WINDOW`] drains it shrinks to the most it needed
/// in that window, so steady traffic above this size does not grow and shrink again, while the
/// memory of a one-off burst is given back after the next window.
const KEEP_BYTES: usize = COMPACT_AFTER;
const KEEP_PARTS: usize = 1024;
const SHRINK_WINDOW: u32 = 64;

#[derive(Debug, Default)]
pub struct Batch {
    buf: Vec<u8>,
    parts: VecDeque<Part>,
    /// Bytes of the first part already written.
    offset: usize,
    /// Bytes at the front of `buf` already written.
    consumed: usize,
    /// Bytes left to write.
    len: usize,
    /// The most bytes and parts held since the last shrink, and drains since then.
    peak_bytes: usize,
    peak_parts: usize,
    drains: u32,
}

#[derive(Debug)]
enum Part {
    /// `buf[start..end]`.
    Copied {
        start: usize,
        end: usize,
    },
    Payload(Bytes),
}

impl Part {
    fn bytes<'a>(&'a self, buf: &'a [u8]) -> &'a [u8] {
        match self {
            Part::Copied { start, end } => &buf[*start..*end],
            Part::Payload(payload) => payload,
        }
    }
}

impl Batch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue `frame`, whose payload data lies in `source`. A large payload is kept as a slice of
    /// `source` instead of being copied; data outside `source` is copied. Nothing is queued when
    /// the frame holds an invalid value.
    pub fn push(&mut self, frame: &Frame<'_>, source: &Bytes) -> Result<(), Error> {
        let start = self.buf.len();
        let data = wire::encode_header(frame, &mut self.buf)?;
        if data.len() < INLINE_MAX || data.len().saturating_mul(MAX_PINNED) < source.len() || !contains(source, data) {
            self.buf.extend_from_slice(data);
            self.copied(start);
        } else {
            self.copied(start);
            self.len += data.len();
            self.parts.push_back(Part::Payload(source.slice_ref(data)));
        }
        Ok(())
    }

    /// Queue `frame` by copying all of it, for control frames and small payloads.
    pub fn push_frame(&mut self, frame: &Frame<'_>) -> Result<(), Error> {
        let start = self.buf.len();
        wire::encode(frame, &mut self.buf)?;
        self.copied(start);
        Ok(())
    }

    fn copied(&mut self, start: usize) {
        let end = self.buf.len();
        self.len += end - start;
        if let Some(Part::Copied { end: last, .. }) = self.parts.back_mut()
            && *last == start
        {
            *last = end;
            return;
        }
        self.parts.push_back(Part::Copied { start, end });
    }

    /// Fill `out` with the bytes to write next, in order, and return how many slices were filled.
    /// Pass an array of `IOV_MAX` (1024 on Linux) or fewer.
    pub fn slices<'a>(&'a self, out: &mut [IoSlice<'a>]) -> usize {
        let mut filled = 0;
        for (slot, (i, part)) in out.iter_mut().zip(self.parts.iter().enumerate()) {
            let bytes = part.bytes(&self.buf);
            *slot = IoSlice::new(if i == 0 { &bytes[self.offset..] } else { bytes });
            filled += 1;
        }
        filled
    }

    /// Mark `written` bytes as sent, as returned by `write_vectored`.
    pub fn advance(&mut self, mut written: usize) {
        assert!(written <= self.len, "advanced past the queued bytes");
        // Pushes only grow the buffers, so they are at their largest here.
        self.peak_bytes = self.peak_bytes.max(self.buf.len());
        self.peak_parts = self.peak_parts.max(self.parts.len());
        self.len -= written;
        while written > 0 {
            let Some(front) = self.parts.front() else {
                break;
            };
            let left = front.bytes(&self.buf).len() - self.offset;
            if written < left {
                self.offset += written;
                break;
            }
            written -= left;
            self.offset = 0;
            if let Some(Part::Copied { end, .. }) = self.parts.pop_front() {
                self.consumed = end;
            }
        }
        // New frames keep extending a copied range, so its written part counts as consumed too.
        if let Some(Part::Copied { start, .. }) = self.parts.front_mut() {
            *start += self.offset;
            self.offset = 0;
            self.consumed = *start;
        }
        if self.parts.is_empty() {
            self.buf.clear();
            self.consumed = 0;
            self.drains += 1;
            if self.drains >= SHRINK_WINDOW {
                self.shrink(self.peak_bytes, self.peak_parts);
            }
        } else if self.consumed >= COMPACT_AFTER && self.consumed * 2 >= self.buf.len() {
            self.buf.drain(..self.consumed);
            for part in &mut self.parts {
                if let Part::Copied { start, end } = part {
                    *start -= self.consumed;
                    *end -= self.consumed;
                }
            }
            self.consumed = 0;
        }
    }

    /// Give back the memory of past bursts now, for example when the link goes idle. Does
    /// nothing while frames are queued.
    pub fn trim(&mut self) {
        if self.parts.is_empty() {
            self.shrink(0, 0);
        }
    }

    fn shrink(&mut self, bytes: usize, parts: usize) {
        self.buf.shrink_to(bytes.max(KEEP_BYTES));
        self.parts.shrink_to(parts.max(KEEP_PARTS));
        self.peak_bytes = 0;
        self.peak_parts = 0;
        self.drains = 0;
    }

    /// Bytes left to write.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

fn contains(source: &Bytes, data: &[u8]) -> bool {
    let (start, at) = (source.as_ptr() as usize, data.as_ptr() as usize);
    at >= start && at + data.len() <= start + source.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_link_that_never_drains_keeps_a_bounded_buffer() {
        let mut batch = Batch::new();
        let payload = vec![7u8; 200];
        let frame = Frame::Result {
            request: 1,
            progress: false,
            payload: wire::Payload::Encoded {
                codec: wire::Codec::MsgPack,
                kwargs: false,
                data: &payload,
            },
        };
        for _ in 0..10_000 {
            batch.push_frame(&frame).unwrap();
            // The writer always leaves the last few bytes unwritten.
            batch.advance(batch.len() - 3);
        }
        assert_eq!(batch.len(), 3);
        assert!(
            batch.buf.len() < 3 * COMPACT_AFTER,
            "buffer grew to {}",
            batch.buf.len()
        );
    }

    #[test]
    fn a_drained_batch_gives_back_the_memory_of_a_burst() {
        let mut batch = Batch::new();
        for token in 0..200_000 {
            batch.push_frame(&Frame::Ping { token }).unwrap();
        }
        let source = Bytes::from(vec![1u8; 1000]);
        let frame = Frame::Result {
            request: 1,
            progress: false,
            payload: wire::Payload::Encoded {
                codec: wire::Codec::MsgPack,
                kwargs: false,
                data: &source,
            },
        };
        for _ in 0..5000 {
            batch.push(&frame, &source).unwrap();
        }
        assert!(batch.buf.capacity() > KEEP_BYTES);
        assert!(batch.parts.capacity() > KEEP_PARTS);
        batch.advance(batch.len());
        // Small traffic for two windows: the first still saw the burst, the second did not.
        for token in 0..2 * SHRINK_WINDOW as u64 {
            batch.push_frame(&Frame::Ping { token }).unwrap();
            batch.advance(batch.len());
        }
        assert!(batch.buf.capacity() <= KEEP_BYTES, "kept {}", batch.buf.capacity());
        assert!(batch.parts.capacity() <= KEEP_PARTS, "kept {}", batch.parts.capacity());
    }

    #[test]
    fn trim_gives_back_memory_at_once_but_not_while_queued() {
        let mut batch = Batch::new();
        for token in 0..200_000 {
            batch.push_frame(&Frame::Ping { token }).unwrap();
        }
        batch.trim();
        assert!(batch.buf.capacity() > KEEP_BYTES, "trimmed while frames were queued");
        batch.advance(batch.len());
        assert!(batch.buf.capacity() > KEEP_BYTES, "one drain is not a window");
        batch.trim();
        assert!(batch.buf.capacity() <= KEEP_BYTES, "kept {}", batch.buf.capacity());
    }
}
