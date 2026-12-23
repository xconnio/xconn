//! RawSocket framing over an application-supplied byte stream.
use alloc::{string::ToString, vec, vec::Vec};
use core::mem;
use embedded_io_async::{ErrorKind, Read, ReadExactError, Write};
use wampproto::serializers::codec::Codec;
use wampproto::transports::rawsocket::{self as rs, Handshake, Message, MessageHeader};

use super::Error;

fn io<E: embedded_io_async::Error>(error: E) -> Error {
    Error::Io(error.kind())
}

/// A frame and how much of it the socket has taken.
struct Outgoing {
    header: [u8; 4],
    payload: Vec<u8>,
    written: usize,
}

/// Keeps partly read and written frames between calls, so a dropped future loses nothing.
pub(super) struct Transport<S> {
    socket: S,
    receive_limit: usize,
    send_limit: usize,
    header: [u8; 4],
    kind: Message,
    payload: Vec<u8>,
    filled: usize,
    outgoing: Option<Outgoing>,
    /// Set after any error that ends the connection.
    broken: bool,
}

impl<S: Read + Write> Transport<S> {
    /// Negotiates the serializer and frame limits. `max_message_size` caps the frames this side receives.
    pub(super) async fn connect(mut socket: S, codec: Codec, max_message_size: usize) -> Result<Self, Error> {
        let request = rs::send_handshake(&Handshake::new(codec, max_message_size))?;
        socket.write_all(&request).await.map_err(io)?;
        socket.flush().await.map_err(io)?;
        let mut response = [0; 4];
        socket.read_exact(&mut response).await.map_err(|e| match e {
            ReadExactError::UnexpectedEof => Error::Closed,
            ReadExactError::Other(e) => io(e),
        })?;
        let accepted = rs::receive_handshake(&response)?;
        if accepted.codec() != codec {
            return Err(Error::Protocol("router selected a different serializer".to_string()));
        }
        Ok(Self {
            socket,
            receive_limit: max_message_size,
            send_limit: accepted.max_message_size(),
            header: [0; 4],
            kind: Message::Wamp,
            payload: Vec::new(),
            filled: 0,
            outgoing: None,
            broken: false,
        })
    }

    pub(super) fn close(&mut self) {
        self.broken = true;
    }

    pub(super) fn is_closed(&self) -> bool {
        self.broken
    }

    /// Closes the connection, then writes `data` if the socket takes it. The connection counts
    /// as closed from the start, even if this future is dropped.
    pub(super) async fn close_with(&mut self, data: Vec<u8>) {
        if mem::replace(&mut self.broken, true) {
            return;
        }
        let Ok(header) = rs::try_send_message_header(&MessageHeader::new(Message::Wamp, data.len())) else {
            return;
        };
        if self.write_out().await.is_ok() {
            self.outgoing = Some(Outgoing {
                header,
                payload: data,
                written: 0,
            });
            let _ = self.write_out().await;
        }
    }

    pub(super) async fn send(&mut self, data: Vec<u8>) -> Result<(), Error> {
        if data.len() > self.send_limit {
            return Err(Error::Protocol("message exceeds the router's size limit".to_string()));
        }
        self.write(Message::Wamp, data).await
    }

    /// Returns the next WAMP message and answers pings on the way.
    pub(super) async fn receive(&mut self) -> Result<Vec<u8>, Error> {
        loop {
            self.flush().await?;
            let (kind, data) = self.read_frame().await.inspect_err(|_| self.broken = true)?;
            match kind {
                Message::Wamp => return Ok(data),
                Message::Ping => self.write(Message::Pong, data).await?,
                Message::Pong => {}
            }
        }
    }

    async fn read_frame(&mut self) -> Result<(Message, Vec<u8>), Error> {
        while self.filled < 4 || self.filled - 4 < self.payload.len() {
            let buf = if self.filled < 4 {
                &mut self.header[self.filled..]
            } else {
                &mut self.payload[self.filled - 4..]
            };
            let read = self.socket.read(buf).await.map_err(io)?;
            if read == 0 {
                return Err(Error::Closed);
            }
            self.filled += read;
            if self.filled == 4 {
                let header = rs::receive_message_header(&self.header)?;
                if header.length() > self.receive_limit {
                    return Err(Error::Protocol("frame exceeds the receive limit".to_string()));
                }
                self.kind = header.kind();
                self.payload = vec![0; header.length()];
            }
        }
        self.filled = 0;
        Ok((self.kind, mem::take(&mut self.payload)))
    }

    async fn write(&mut self, kind: Message, payload: Vec<u8>) -> Result<(), Error> {
        self.flush().await?;
        let header = rs::try_send_message_header(&MessageHeader::new(kind, payload.len()))?;
        self.outgoing = Some(Outgoing {
            header,
            payload,
            written: 0,
        });
        self.flush().await
    }

    /// Writes the rest of the outgoing frame.
    async fn flush(&mut self) -> Result<(), Error> {
        if self.broken {
            return Err(Error::Closed);
        }
        self.write_out().await.inspect_err(|_| self.broken = true)
    }

    async fn write_out(&mut self) -> Result<(), Error> {
        let Some(frame) = &mut self.outgoing else {
            return Ok(());
        };
        while frame.written < 4 + frame.payload.len() {
            let buf = if frame.written < 4 {
                &frame.header[frame.written..]
            } else {
                &frame.payload[frame.written - 4..]
            };
            frame.written += match self.socket.write(buf).await {
                Ok(0) => Err(Error::Io(ErrorKind::WriteZero)),
                result => result.map_err(io),
            }?;
        }
        self.socket.flush().await.map_err(io)?;
        self.outgoing = None;
        Ok(())
    }
}
