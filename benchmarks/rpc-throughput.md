# RPC throughput

`crates/xconn/examples/rpc_throughput.rs` measures calls per second through one
router. By default it starts 64 callers and distributes calls among echo handlers in each
realm in round-robin order. Like the `xconn` CLI, it uses the mimalloc allocator.

```sh
cargo build --release --locked -p xconn --example rpc_throughput
bench=target/release/examples/rpc_throughput

# transport workers realms callees payload calls-per-caller [codec] [in-flight] [callers]
taskset -c 0,2,4,6,8,10,12,14 $bench memory 8 1 64 int 2000
taskset -c 0,2,4,6,8,10,12,14 $bench rs 8 1 64 int 4096 msgpack 64
$bench ws 8 1 64 1024 2000 cbor
```

- Transport: `memory`, `rs` (RawSocket), `ws` (WebSocket) or `yamux` over loopback.
  Build with `--features yamux` to enable Yamux.
- `cluster` starts two clustered routers in one process, linked over loopback
  TCP. Callees connect to one router and callers to the other, so every call
  crosses the cluster link and is routed twice. Build with `--features cluster`.
  Compare it with `memory` using the same arguments.
- Payload: `empty`, `int`, or a byte count for one string.
- Codec defaults to `json`; in-flight defaults to 1 and must divide calls per caller.
- The realm count must divide both the caller and callee counts.

Output is one CSV row: `transport,workers,realms,callees,payload,codec,in_flight,total_calls,seconds,rpcs_per_second`.

Compare runs with one realm and 64 realms to measure contention. Use
`lscpu -e=CPU,CORE` to select one logical CPU per physical core. Compare the
median throughput over several runs.

## RPC round-trip latency

Use one caller with one outstanding call. Divide elapsed seconds by total calls
to get the mean round-trip time in seconds. Repeat with 1 and 8 callees to
measure the effect of round-robin routing.

```sh
cargo build --release --locked -p xconn --example rpc_throughput --features yamux
for transport in rs yamux; do
    for callees in 1 8; do
        target/release/examples/rpc_throughput "$transport" 4 1 "$callees" int 12600 msgpack 1 1
    done
done
```

## Router in its own process

Run the commands in separate terminals. Set `bench` in both shells and replace
`PORT` with the port printed by the server.

```sh
taskset -c 0,2,4,6 $bench serve rs 4 1     # transport workers realms; prints its URL

taskset -c 8,10,12,14 $bench rs://127.0.0.1:PORT 4 1 64 int 2048 msgpack 8
```

The CSV then describes the client process; use the same realm count on both sides.

For the CLI, see the throughput section of `crates/xconn/CLI.md`.
