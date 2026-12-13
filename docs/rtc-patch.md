# Pinned rtc patch

The workspace pins `rtc` to [`xconnio/rtc` commit `7739ab5a`](https://github.com/xconnio/rtc/commit/7739ab5aba04610445563b3a5fd4e45c1a3bd641),
which is upstream `v0.21.3` plus one fix. Cargo applies the pin only in this workspace, so
another workspace that depends on `xconn-webrtc` needs the same `[patch.crates-io]` entry.

## Problem

`rtc` left packets it queued while delivering events unsent until a timer woke the
connection: the SCTP INIT once DTLS completes, the open of a negotiated data channel,
and the DTLS client's first flight. Since 0.21.3 that timer is the ICE keepalive, so a
data channel took over two seconds to open on loopback instead of about half a second.

The fix flushes those packets before the connection sleeps. Its test is
`tests/data_channel_open_follows_the_documented_event_loop_rtc2rtc.rs` in the fork.

## Removal

Remove the `[patch.crates-io]` entry once an `rtc` release contains the fix, then run
the xconn-webrtc tests and the Go peer tests in `bindings/go`.
