# PubSub throughput

[pubsub_throughput](../crates/xconn/examples/pubsub_throughput.rs) measures publications
sent per second and events delivered per second. All publishers send to one topic in one
realm. Each subscriber receives every publication. With 64 subscribers, 100,000
publications/sec produces 6.4 million delivered events/sec.

Build from the workspace root. The router, publishers, and subscribers share one process,
Tokio runtime, and mimalloc allocator, as in the [RPC benchmark](rpc-throughput.md).

```sh
cargo build --release --locked -p xconn --example pubsub_throughput
bench=target/release/examples/pubsub_throughput

# transport workers publishers subscribers payload batches [codec] [match] [idle-topics] [ack|noack] [batch-size]
$bench rs 8 8 64 int 96
$bench memory 8 8 8 empty 384 json prefix
$bench ws 8 8 8 1024 32 cbor wildcard 0 ack 128
```

- Use `memory` for in-process connections or `rs`, `ws`, or `yamux` for loopback.
  Build with `--features yamux` to enable Yamux.
- Payload is `empty`, `int`, or the byte length of one ASCII string.
- The codec defaults to `msgpack`. The matching policy defaults to `exact`.
  Exact subscriptions use `bench.topic`. Prefix and wildcard subscriptions use `bench.`.
- Idle topics default to zero. The first subscriber subscribes to this many additional
  unrelated exact topics before warmup. This varies lookup cost without adding recipients.
- In `ack` mode each publisher waits for PUBLISHED before its next publication.
  The default is `noack`.
- A batch defaults to 512 publications total, split as evenly as possible across publishers.
  Use at least one publication per publisher. Reduce the batch size for large payloads
  if subscribers hit queue limits.

## Interpreting results

The timer starts after two warmup batches. Each batch includes starting the publisher
tasks and waiting for every subscriber to reach its expected event count. The benchmark
checks the first payload on each subscriber and fails if a batch takes over 30 seconds.
It checks delivery counts, not individual publication IDs.

Each successful run prints one CSV row. The counts exclude warmup.

```text
transport,workers,publishers,subscribers,payload,codec,match,idle_topics,mode,batch_size,publications,events,seconds,publications_per_second,events_per_second
```

For a fan-out comparison, vary the subscriber count. To measure lookup cost, keep one
matching subscriber and vary the number of idle topics.

```sh
for subscribers in 1 8 64; do
    $bench rs 8 8 "$subscribers" int 96
done

for topics in 0 100 1000 4096; do
    $bench rs 8 8 1 int 128 msgpack exact "$topics"
done
```

Compare medians across repeated runs. On Linux, use `lscpu -e=CPU,CORE` to select one
logical CPU per physical core, then pin each run to the same CPUs with `taskset -c`.
Avoid concurrent builds and other benchmarks on those cores.

## Broker fan-out

Build the three broker examples and the throughput example in each checkout.
For revisions without the broker examples, copy their source files into
`crates/wampproto/examples/` first. Adjust the Linux CPU numbers for your host.

```sh
cargo build --release --locked -p wampproto --features router \
    --example broker_fanout --example broker_churn --example broker_memory
cargo build --release --locked -p xconn --example pubsub_throughput
bin=target/release/examples
taskset -c 20 "$bin/broker_memory"
taskset -c 20 "$bin/broker_fanout"
taskset -c 20 "$bin/broker_churn"
taskset -c 0,2,4,6,8,10,12,14 "$bin/pubsub_throughput" rs 8 8 1 int 512
taskset -c 0,2,4,6,8,10,12,14 "$bin/pubsub_throughput" rs 8 8 1000 int 8
```

Run the timing commands seven times per checkout, alternating which build goes
first. Compare the median of each column across runs.

- [broker_memory](../crates/wampproto/examples/broker_memory.rs) counts live heap
  bytes requested after session setup. It measures subscriptions before and after
  one unfiltered publish per topic, with all deliveries dropped. The difference
  isolates the retained snapshots. Compare warm totals across builds to include
  changes in subscription metadata and indexes. The 10,000 small topics have
  disjoint subscribers. The 10 large topics share the same 100,000 sessions.
- [broker_fanout](../crates/wampproto/examples/broker_fanout.rs) times
  `receive_publish` and dropping the result over 101 batches of 1,000 messages.
  It reports median time and last-batch allocation counts per publish. The filter
  excludes an absent ID to hold fan-out constant. It runs before and after the
  unfiltered case to measure both paths.
- [broker_churn](../crates/wampproto/examples/broker_churn.rs) times 10,000
  unsubscribe/resubscribe pairs on one topic. The held case times 500 pairs
  with an outstanding delivery. The mixed case includes a publish after each
  of 500 pairs. Random and ascending disconnects time removal of all sessions
  from the broker, excluding network teardown.
