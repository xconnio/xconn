# Probe watches

`crates/xconn/examples/probe_watches.rs` measures how open `io.xconn.probe`
watches slow down changes to the routing tables, which block other traffic in
the realm. It uses in-process CBOR sessions.

```sh
cargo build --release --locked -p xconn --features router --example probe_watches
bench=target/release/examples/probe_watches

# scenario watches routes iterations
$bench subscribe 1000 5000 31
```

One session watches `com.t0`, `com.t1` and so on. Another holds an exact route
for each of them, or for other URIs in the scenarios that change availability.
Scenarios:

- `subscribe`: the holder also subscribes to the prefix `com.`. Every watched
  topic already has a subscriber, so nothing changes.
- `subscribe-changed`: a new session subscribes to `com.`, the first subscriber
  of every watched topic.
- `register`: the holder also registers the prefix `com.`. Every watched
  procedure already has a callee, so nothing changes.
- `wildcard`: the holder also subscribes to the wildcard `org..status`, which
  matches no watched topic.
- `disconnect`: the only subscriber of every watched topic leaves. It has four
  prefixes that match them all. The time ends when a probe by another session
  sees it gone.
- `disconnect-one`: the same, for a session whose only route is the topic of one
  watch.
- `watch`: another watch of `com.t0` opens. With 0 watches, it is the first.
- `publish`: acknowledged publications to one subscriber, as the time of each.

Output is one CSV row: `scenario,watches,routes,iterations,median_microseconds,median_allocations`.
Allocations are those of the client and router together, and only `watch` counts
them.

## Results

Median microseconds with 5,000 routes and 31 iterations, on an Intel Core
i3-12100. Each is the median of five runs:

| Watches | `subscribe` | `subscribe-changed` | `register` | `wildcard` | `disconnect` | `disconnect-one` |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 388 | 360 | 375 | 421 | 579 | 586 |
| 100 | 426 | 473 | 365 | 364 | 687 | 605 |
| 1,000 | 678 | 1,069 | 544 | 368 | 1,492 | 638 |
| 5,000 | 1,821 | 3,684 | 1,227 | 379 | 4,460 | 779 |

`watch` makes 59 allocations for the first watch of a URI, and 55 for another.

### Optimizations

A wildcard route visits only the watched URIs that start with the part before
its first wildcard. One that starts with a wildcard still visits them all.

With 5,000 watches, `register` takes about 10% longer, 1,180 instead of 1,080 over
eleven runs. The prefix code is unchanged, so this is probably a difference in how
it compiles.

| Watches | `wildcard` before | After |
| ---: | ---: | ---: |
| 0 | 393 | 421 |
| 100 | 377 | 364 |
| 1,000 | 680 | 368 |
| 5,000 | 1,740 | 379 |

A disconnect learns which routes the session had from their removal, instead of
scanning every registration and subscription again.

| Watches | `disconnect` before | After | `disconnect-one` before | After |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 537 | 579 | 543 | 586 |
| 100 | 874 | 687 | 752 | 605 |
| 1,000 | 1,968 | 1,492 | 814 | 638 |
| 5,000 | 5,667 | 4,460 | 970 | 779 |

A watch shares one copy of its URI, and reuses that of other watches. `watch`
made 60 allocations before for the first watch of a URI, and 57 for another. Its
time did not change measurably.

To check that watches cost nothing when none are open, compare `publish 0 1 5`
and [RPC throughput](rpc-throughput.md) with a build that predates them.
