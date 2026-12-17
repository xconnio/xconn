# Pinned rtc patch

The workspace pins `rtc` to [`xconnio/rtc` commit `e657301c`](https://github.com/xconnio/rtc/commit/e657301c7bd440da137b60b3abbe5617279200ad),
which is upstream `v0.21.4` plus one fix. Cargo applies the pin only in this workspace, so
another workspace that depends on `xconn-webrtc` needs the same `[patch.crates-io]` entry.

## Problem

The `webrtc` 0.21.4 driver drains writes after processing events and reads. This
lets it send SCTP and data channel setup packets without waiting for a timer.
However, `rtc` 0.21.4 leaves the first DTLS ClientHello in the endpoint until
the first retransmission.

The patch queues the ClientHello as soon as the DTLS client connects. When the
ICE nomination response is pending in the same turn, the ICE handler sends it
first. Otherwise the peer can discard the ClientHello before it selects the
candidate pair and wait a second for a retransmission.

The fork extends `a_peer_without_sped_handshakes_as_before` in
`tests/ice_sped_rtc2rtc.rs`. For both DTLS roles, the handshake should finish
without advancing the virtual clock after ICE nomination on a lossless link.

## Removal

Once an `rtc` release includes [the upstream fix](https://github.com/webrtc-rs/rtc/pull/409),
remove the `[patch.crates-io]` entry and update the lockfile. Run the
`xconn-webrtc` tests and the Go peer tests in `bindings/go`, then check
loopback channel setup time for retransmission delays.
