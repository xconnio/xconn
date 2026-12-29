# Independent Go interoperability

This directory contains source templates for the original pure-Go reference.
It is not a standalone Go module and does not depend on migrated compatibility
repositories or standalone Wampproto bindings. The builder archives pinned
original revisions from sibling xconn-go, xconn-webrtc-go and wampproto-go Git
repositories, copies the fixture and creates an isolated module.
Working checkout contents are not used or modified.

Run from the workspace root with a destination that does not yet exist:

```sh
python3 tests/go-interop/prepare_reference.py /tmp/xconn-original-reference
ci/test-reference.sh /tmp/xconn-original-reference/xconn-go-reference
```

The builder enforces CGO_ENABLED=0 and rejects Rust binding dependencies. The
fixture's `provenance` command and adjacent manifest record source revisions and
binary SHA-256. The [reference test script](../../ci/test-reference.sh) runs
the Rust interoperability tests against that binary.

Tests cover bidirectional WebSocket/RawSocket RPC and authentication across three
codecs, PubSub, progressive inputs/results, cancellation/disconnect cleanup, QUIC,
WebTransport, WebRTC and the standalone Rust router. Python/Dart test clients
also use this fixture. The Dart package exposes no router/server APIs.

The Rust router accepts dotted wildcards such as `suite..item`. The pinned Go
router uses different wildcard rules, so tests against it use a literal topic
with the wildcard policy. Go and Rust also handle unknown realms differently
over RawSocket. Browser, TURN and non-loopback deployments require separate
validation.
