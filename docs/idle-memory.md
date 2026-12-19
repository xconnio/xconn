# Idle TCP connection experiment

With a 2 KiB server read buffer and the original Tokio queues, an idle
WebSocket took **9.04 KiB live** and **9.70 KiB incremental RSS**.
The initial 4–6 KiB target remains open. A separate trial reached 5.99 KiB
with a 256-byte read size and a different queue, but lost 24% of throughput
on 8 KiB WebSocket RPCs. Those changes are excluded here.

## Core router

Medians of three release runs on Linux x86-64, Intel i9-14900K, Rust 1.100.0.
The baseline is PR #266 at `ebab26d416c91074d746a9cdadaa9d6f68a46dd6`.
The results predate the handshake changes in PR #267.
Each run used separate four-worker Tokio processes for the client and router,
loopback TCP, anonymous JSON sessions, no TLS and no periodic keepalive.
The router created 100,000 default realms before the baseline sample. The
client opened 10 sessions in each of the first 1,000 realms and kept all
10,000 open. This models the target density with only 1% of realms populated.

| Transport | Live KiB before | Live KiB after | RSS KiB before | RSS KiB after |
| --- | ---: | ---: | ---: | ---: |
| WebSocket | 17.16 | 9.04 | 17.83 | 9.70 |
| RawSocket | 8.41 | 6.28 | 9.02 | 6.89 |

Subtract the router's `base` sample from `idle`, then divide by 10,000.
The counting allocator measures requested bytes. Divide those by another 1,024
for KiB. Linux `VmRSS` includes resident allocator overhead and unused pages.
Neither measurement includes the client or kernel socket memory.

Empty realms and listener setup added about 183 MiB of live allocations.
Linear extrapolation to one million WebSockets gives about 8.6 GiB live
or 9.3 GiB incremental RSS plus the base process. This is a sizing estimate.
The run did not exercise a million sockets, TLS, widespread activity,
large subscription sets, or capacity changes at a million entries.

## CLI listener

The CLI uses its own transport negotiation. Three separate runs of
`idle_router_rss` measured the release `xconn serve` child with mimalloc,
one realm, a dedicated TCP port, 10,000 anonymous JSON sessions, no TLS
and CLI defaults including keepalive. The sample was taken 500 ms after
the last join, before the first 30-second ping. These are median increments
in router RSS. The core timing figures below apply only to the core listener.

| Transport | Before (KiB/session) | After (KiB/session) |
| --- | ---: | ---: |
| WebSocket | 145.17 | 10.06 |
| RawSocket | 16.18 | 7.20 |

The original CLI used Tungstenite's default 128 KiB read setting and kept
an 8 KiB buffered reader on both transports. It now uses the core server
WebSocket configuration. Only protocol detection on shared ports needs to
peek, and it buffers one byte at each detection step. The CLI also shares
its listener configuration and boxes the negotiation future.

## Where memory went

The harness prints allocation size in bytes followed by the net number of
live allocations of that size. Attribution uses changes between builds,
Rust type layouts and source inspection. Equal sizes can have multiple owners.

| Per-connection allocation | Before (bytes) | After (bytes) |
| --- | ---: | ---: |
| WebSocket input storage after this HELLO | 8,192 | 2,048 |
| Tokio connection task | 3,328 | 1,536 |
| Tokio writer task | 640 | 640 |
| Reserved writer vector for 32 outgoing items | 768 | 768 |
| Channel storage observed at idle | 512 + 800 | 512 + 800 |
| Queue counters and notifications including Arc | 152 | 152 |
| Shared session details including Arc, excluding nested allocations | 248 | 248 |

The 2 KiB setting also caps the size of each Tungstenite read. Frame and
message limits are unchanged. Large frames can leave larger buffers behind.
After both echo phases, live memory rose by about 1.16 MiB across the
WebSocket run and 191 KiB across the RawSocket run, similar to baseline.
A shared buffer would need to preserve partially received frames and
accommodate Tungstenite's ownership of its input buffer.

The listener shares router state. Short-lived transport and WAMP handshakes
are boxed so their largest await points, including optional Yamux TLS, do
not determine the size of every parked task. The router passes session
details by Arc before entering the established loop. The realm client record
is another 96 bytes inline before map overhead. The close signal now uses a
flag and a notification in the existing ping state, eliminating a 344-byte
watch allocation and shrinking pending reads.

The existing Tokio channel, writer batch, queue accounting and deadlines
are unchanged. This leaves roughly 2 KiB of reserved storage per idle
connection for a separate queue experiment. See [slow consumers](slow-consumers.md).

Tokio already uses Mio and epoll on Linux. A separate event loop would have
to replace task state, wakeups, timer handling and cancellation to save more
memory. It would still need framing, queues and session metadata. The
measured savings do not require a new runtime. No Mio rewrite was benchmarked.

## Throughput, latency and pressure

The timing builds compile out allocation counting. Both processes shared
eight physical cores. Each of 32 callers made 10,000 sequential echo RPCs to a
separate callee in its realm. The table reports median per-run rates and
percentiles over five WebSocket and ten RawSocket pairs. Latency includes
client payload construction and serialization. The other 9,936 sessions stayed idle. The memory builds use
1,000 calls per caller per size and their timing output is excluded.

| Transport and string size | RPC/s before | RPC/s after | p50 µs before → after | p99 µs before → after |
| --- | ---: | ---: | ---: | ---: |
| WebSocket 32 B | 404,725 | 417,968 | 77 → 74 | 109 → 104 |
| WebSocket 8 KiB | 207,296 | 209,731 | 152 → 151 | 230 → 225 |
| RawSocket 32 B | 465,424 | 473,337 | 67 → 66 | 98.5 → 99 |
| RawSocket 8 KiB | 246,994 | 243,240 | 127.5 → 129.5 | 196 → 204.5 |

The 8 KiB WebSocket regression from the 256-byte trial did not recur.
At 8 KiB, RawSocket median throughput was 1.5% lower and p99 rose by
8.5 µs. The first five pairs showed a 1.9% throughput drop and the next
five showed a 0.25% drop. Seven of ten pairs favored the baseline.
Treat the 8 KiB result as a possible regression. In three diagnostic pairs,
restoring the old close signal produced mixed results. The baseline itself
ranged from 96,446 to 248,024 RPC/s in that check, so it could not identify
the cause.

The harness then added a subscriber that stopped reading. With a 1 MiB queue
limit and one-second write deadline, all 4,096 sequential 4 KiB publications
were acknowledged. The router counted exactly one slow disconnect in every
run. Times below are medians with the full range in parentheses.
WebSocket took 270 ms (244–301) before and 166 ms (92–329) after.
RawSocket took 251 ms (77–293) before and 236 ms (73–279) after.
This includes publishing after disconnection. It does not measure time to eviction.
The production defaults remain 16 MiB and ten seconds.

After closing all sessions, the harness checks every populated realm for
zero sessions. About 2.3 MiB of live allocations remained above the initial
sample in both builds. RSS remained near its high-water mark 500 ms after
close. Do not assume an immediate return of resident pages to the OS.

### RawSocket follow-up

To check the 8 KiB result, the follow-up pinned the router to CPUs
0, 4, 8 and 12 and the client to 2, 6, 10 and 14. Each set used four
distinct physical cores. One process stayed on the updated build while
the other alternated between the baseline and updated builds. Every run
opened fresh connections. The table reports medians across runs.

| Build varied | Pairs | 8 KiB RPC/s before → after | p50 µs before → after | p99 µs before → after |
| --- | ---: | ---: | ---: | ---: |
| Router | 8 | 225,473 → 241,899 | 137 → 129 | 254.5 → 210 |
| Client | 6 | 234,784 → 240,524.5 | 131.5 → 131 | 220.5 → 203.5 |

With a fixed client, the updated router was faster in five pairs.
Throughput ranged from 157,181 to 249,307 RPC/s on the baseline and
177,749 to 248,407 on the updated router. With a fixed router, the
updated client was faster in four pairs. Its throughput ranged from
136,843 to 249,462 RPC/s compared with 125,857 to 244,050 for the baseline
client. Both comparisons include all runs with verified builds. An initial
client comparison reused a cached diagnostic library and was discarded.

Neither comparison reproduced a consistent slowdown. The change in CPU
placement and the wide variation prevent attributing the original 1.5%
difference to a particular component or ruling out a small regression.
All 28 follow-up runs recorded one slow disconnect and zero remaining
sessions in the populated realms.

## Reproduction

Run from the experimental worktree. Copy only the measurement harnesses to
a clean snapshot so both variants run identical workloads. Use a Linux host
with enough free TCP ports and a file descriptor hard limit of at least 65,536.
Adapt the CPU list to the host topology.

```sh
set -e
unset IDLE_TIMING_ONLY
ulimit -n 65536
unset CARGO_TARGET_DIR
base=$(mktemp -d)
git archive ebab26d416c91074d746a9cdadaa9d6f68a46dd6 | tar -x -C "$base"
cp crates/xconn-core/tests/idle.rs "$base/crates/xconn-core/tests/"
cp crates/xconn/tests/router_binary.rs "$base/crates/xconn/tests/"
for tree in "$base" "$PWD"; do
  (
    cd "$tree" || exit 1
    for run in 1 2 3; do
      for transport in ws rs; do
        TRANSPORT=$transport cargo test --locked --release -p xconn-core --all-features \
          --test idle -- --ignored --nocapture
      done
    done
    for transport in ws rs; do
      runs=5
      if [ "$transport" = rs ]; then runs=10; fi
      for run in $(seq 1 "$runs"); do
        TRANSPORT=$transport IDLE_TIMING_ONLY=1 taskset -c 0,2,4,6,8,10,12,14 \
          cargo test --locked --release -p xconn-core --all-features --test idle -- --ignored --nocapture
      done
    done
    for run in 1 2 3; do
      TOKIO_WORKER_THREADS=4 cargo test --locked --release -p xconn --all-features \
        --test router_binary idle_router_rss -- --ignored --nocapture
    done
  )
done
```

For less drift, alternate the two prebuilt timing binaries between trials.
The reported timing runs reversed the execution order on even trials.

### Separating client and router costs

`IDLE_ROUTER_BIN` selects the executable that the client launches for the
router. It must implement the same ignored test and sampling protocol.
Use timing builds with separate Cargo target directories to avoid reusing
artifacts across trees. After creating the baseline tree above,
run the following in the same shell. Use separate physical cores for the
two processes, avoiding sibling hardware threads.

```sh
build_idle_test() {
  (cd "$1" && IDLE_TIMING_ONLY=1 cargo test --release --locked -p xconn-core \
    --all-features --test idle --no-run --message-format=json) |
    python3 -c 'import json, sys
print(next(m["executable"] for m in map(json.loads, sys.stdin)
           if m.get("executable") and m["target"]["name"] == "idle"))'
}
before=$(build_idle_test "$base")
after=$(build_idle_test "$PWD")
wrapper=$(mktemp)
cat > "$wrapper" <<'SH'
#!/bin/sh
exec taskset -c 0,4,8,12 "$SERVER" "$@"
SH
chmod +x "$wrapper"
run_idle_pair() {
  TRANSPORT=rs IDLE_ROUTER_BIN="$wrapper" SERVER="$2" \
    taskset -c 2,6,10,14 "$1" --ignored --nocapture
}
for run in $(seq 1 8); do
  first=$before
  second=$after
  if [ $((run % 2)) -eq 0 ]; then first=$after; second=$before; fi
  run_idle_pair "$after" "$first"
  run_idle_pair "$after" "$second"
done
for run in $(seq 1 6); do
  first=$before
  second=$after
  if [ $((run % 2)) -eq 0 ]; then first=$after; second=$before; fi
  run_idle_pair "$first" "$after"
  run_idle_pair "$second" "$after"
done
```
