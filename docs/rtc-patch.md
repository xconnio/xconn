# Pinned rtc patch

The workspace pins `rtc` to [`xconnio/rtc` commit `7739ab5a`](https://github.com/xconnio/rtc/commit/7739ab5aba04610445563b3a5fd4e45c1a3bd641),
which is upstream `v0.21.3` plus one fix. Cargo applies the pin only in this workspace, so
another workspace that depends on `xconn-webrtc` needs the same `[patch.crates-io]` entry.

## Problem

In `rtc` 0.21.3, packets queued during event handling could wait until the
next ICE keepalive. This delayed the first DTLS handshake packets, the SCTP
INIT after DTLS setup and the request to open a negotiated data channel.
Opening a channel on loopback took over two seconds instead of about half
a second.

The fix flushes those packets before the connection sleeps. Its test is
`tests/data_channel_open_follows_the_documented_event_loop_rtc2rtc.rs` in the fork.

## Removal

Remove the `[patch.crates-io]` entry once an `rtc` release contains the fix, then run
the xconn-webrtc tests and the Go peer tests in `bindings/go`.
