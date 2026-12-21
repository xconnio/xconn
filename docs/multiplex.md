# Multiplexed WAMP and RPC streams

QUIC, WebTransport and Yamux use the same protocol. Each side reads the
prefix once, from the end that opened the bidirectional stream. Replies have
no prefix. Upgrade both endpoints together. There is no fallback to the older
RawSocket handshake on these transports.

| Type | Remaining prefix | Body |
| --- | --- | --- |
| `00` | One serializer byte | RawSocket frames |
| `01` | Unsigned LEB128 stream ID | Unframed application bytes |
| `02` | Reserved for raw streams | None |
| `03` through `ff` | Reserved | None |

Reject reserved types, malformed headers and unsupported serializers by closing
only that stream. Read the prefix within 10 seconds. Applications using
unassociated raw streams must migrate to RPC arguments or results.

## WAMP sessions

The client selects JSON (1), MessagePack (2) or CBOR (3) for each session.
The router enforces its serializer allowlist. HELLO follows the prefix without
waiting for a reply. Both directions use the existing four-byte RawSocket
frame header, including ping and pong, with a maximum payload of 16,777,215
bytes. Plain TCP RawSocket still negotiates its limits with a handshake.

## RPC streams

Each end of a connection assigns IDs starting at zero across all its sessions.
Use the shortest unsigned LEB128 encoding, at most eight bytes. After
9,007,199,254,740,991, open a new connection for further offers. Never reuse
an ID. The two ends have independent counters. ID 300 has prefix `01 ac 02`.

A positional argument or result consisting solely of `{"$s":5}` refers to
stream 5 opened by the sender. Reserve the single-key `$s` dictionary for
integer IDs only. Reject invalid IDs before forwarding the message.
The WAMP message and stream may arrive in
either order. Bound pending associations and expire unmatched entries after
30 seconds. Reject duplicate pending endpoints. Once paired, relay both
directions with backpressure and independent half-close.

The router authorizes the call and selects its callee before forwarding a
stream. It allocates an ID on the destination connection, replaces the
reference and opens the outgoing stream. Results follow the reverse path.
WebRTC and in-process peers use the same RPC prefix and references. WebRTC
carries the prefix inside a reliable, ordered `xconn.rpc.stream.v2` channel.
Its WAMP session handshake is unchanged.

Stream IDs identify endpoints within a connection. They are predictable and
do not authenticate a session. All sessions on one connection must trust
each other, even across realms. Use separate connections for mutually
untrusted clients. WAMP still authenticates and authorizes each session.

## Native WebRTC carrier

On native Rust and Go WebRTC sessions, each byte stream opens a reliable, ordered SCTP data channel with protocol
`xconn.rpc.stream.v2`. Its first data bytes carry the same `0x01` prefix and
variable-length stream ID as the other transports.

Binary packets contain a zero byte followed by up to 16 KiB of data. A single
`1` byte signals write-side EOF, preserving the reverse direction. Closing a
channel before receiving EOF produces an I/O error. Unordered and partially
reliable channels are rejected. Each connection allows up to 64 stream channels,
with bounded packet queues and 64 KiB duplex buffers.

SCTP has a shared receive window: a paused stream can also stall other data
channels until its consumer resumes reading.
