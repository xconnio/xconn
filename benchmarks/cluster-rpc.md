# Measure a cross-node call

From the repository root on Linux with `strace` installed, run

```sh
benchmarks/cluster-rpc.sh 20000
```

The release example runs two routers on one Tokio thread. An in-process
MessagePack caller sends one integer to an echo callee on the other router
over a loopback TCP link. After 100 warm-up calls it times one call at a
time, checks every reply and reports throughput and p50 and p99 round-trip
latency. One call carries two link messages. CPU time per message includes
both clients and routers.

The script estimates resident memory per idle link from the RSS increase
when a router connects to 32 listening peers. This includes both endpoints,
the dialing router and allocator overhead. It measures resident pages,
so reserved buffer capacity can be larger. A separate traced run counts
all process syscalls, subtracting a baseline run with the same warm-up.
Tracing does not affect the latency run.

For timing alone, run
`cargo run --release --locked -p xconn --features cluster --example cluster_rpc -- 20000`.
