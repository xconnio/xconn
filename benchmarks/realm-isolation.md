# Effect of a busy realm on other realms

`realm-isolation.sh` measures call latency in a lightly used realm while another realm is
under load. The router, the load and the probe run in separate processes on separate
physical cores, so only the router is shared. From the repository root on Linux, run

```sh
benchmarks/realm-isolation.sh            # RawSocket, one router worker, about a minute
# transport workers seconds-per-row kind:count:bytes...
ROUTER_CPUS=0,2 LOAD_CPUS=4,5 benchmarks/realm-isolation.sh rs 2 3 rpc:64:64 rpc:256:64
```

The default CPU sets suit four cores with two threads each. Set `ROUTER_CPUS`,
`LOAD_CPUS` and `PROBE_CPUS` for other machines, using `lscpu -e=CPU,CORE`.

- `rpc:64:64` runs 64 callers with 8 calls outstanding each, 64 callees and 64-byte payloads.
- `pubsub:1000:64` publishes 64-byte payloads to 1000 subscribers in batches of 8.
- The probe makes 500 echo calls per second, each in its own task, and discards the first half second.

The `probe` column says where the probe runs:

- `other`: another realm of the loaded router.
- `same`: the loaded realm. The difference from `other` is what separate realms save.
- `process`: a second, otherwise idle router process on the same CPUs. The operating system
  shares the CPU between the processes, which shows roughly what fair scheduling could achieve.

`load_per_second` counts calls or delivered events. Check `router_cpu_percent`: the router is
saturated near 100 per worker. Without load (`none`), median latency includes waking idle CPUs,
so it can exceed the `process` rows.

## Results

Median of three runs on an Intel i3-12100 (4 cores) with RawSocket and MessagePack,
3 seconds per row. Latencies are p50 / p99 in microseconds.

| Workers | Load | Other realm | Same realm | Separate process |
| --- | --- | --- | --- | --- |
| 1 | none | 148 / 249 | | |
| 1 | `rpc:8:64` | 299 / 414 | 299 / 415 | 38 / 89 |
| 1 | `rpc:64:64` | 2161 / 2516 | 2151 / 2529 | 41 / 287 |
| 1 | `rpc:256:64` | 5888 / 52582 | 4819 / 57126 | 45 / 483 |
| 1 | `pubsub:1000:64` | 543 / 2386 | 535 / 2312 | 45 / 632 |
| 2 | none | 150 / 386 | | |
| 2 | `rpc:64:64` | 73 / 327 | 72 / 304 | 41 / 594 |
| 2 | `rpc:256:64` | 83 / 535 | 83 / 554 | 50 / 1312 |

The one-worker router was saturated in every loaded row. With two workers the load
generator had one core and the router used 188-195% CPU, just short of saturation.

- A separate realm gives no latency isolation: `other` and `same` match. The delay comes from
  waiting for a worker, not from realm locks.
- On a saturated worker the delay grows with the number of busy sessions. The 50 ms p99 with
  256 callers exceeds the time to serve all 2048 outstanding calls once (about 17 ms). The
  cause is not known. Changing Tokio's `global_queue_interval` did not consistently fix it.
- With a little spare capacity, p99 stayed below 0.6 ms.

## Is per-realm fairness needed?

Not on these numbers. The delay matters only once every worker is saturated, and running a
realm that needs isolation in its own router process already avoids most of it. Reconsider if
deployments run saturated routers shared by realms that cannot be separated.

These runs do not cover more than two workers, large payloads or load over WebSocket or QUIC.
