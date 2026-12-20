# XConn cluster

Protocol for the links between routers in one xconn cluster. It has no I/O
dependency: callers own the sockets and pass bytes in and out. It serves
`xconn-core`, and its API can change in any release. Embed a clustered router
with `xconn` instead.

`wire` encodes and decodes link frames. Each frame is `len:vu type:u8 body`,
with LEB128 varint fields in a fixed order, string handles, flag bits for
optional fields, and the client payload last, copied without being decoded.
Decoding borrows strings and payload bytes from the input and reports an
incomplete frame as `Ok(None)`.

`handshake` authenticates a new link: both sides prove they know the cluster
secret with HMAC-SHA256 over a transcript of both nonces and both sides' node
ID, incarnation, features and frame limit. `liveness` decides when an idle
link sends `Ping` and when a silent one is dead.

`intern` keeps the string handles of one link: `Interner` assigns and defines
them for what this side sends, and `Strings` resolves what the peer defined.
`peer` checks a peer's state frames and turns them into changes for the router,
keeping only IDs; a full sync after each connect reports only what changed.

`members` tracks the live nodes and picks the owner of each procedure by
rendezvous hashing, so a node joining or leaving moves only its own URIs.
`registry` keeps every registration in the cluster and lets the owner grant or
deny registers; after a split heals, the lowest registration ID wins. `claims`
tracks this node's registers until their owner answers and sends them again
when the owner changes. `calls` maps link request numbers back to the callers
of calls sent over a link.

`batch` queues the frames for one link and hands them to `write_vectored`:
headers and small payloads are copied into one reused buffer, while large
payloads stay in the client's buffer as `Bytes` references, so they are never
copied before the kernel reads them.

`examples/bench.rs` measures the hot paths on one thread:
`cargo run --release -p xconn-cluster --example bench`, or add `-- <word>` to
run only the benchmarks whose name contains it.
