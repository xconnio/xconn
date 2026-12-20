//! Single-threaded benchmarks for the cluster link protocol.
//!
//! Run all with `cargo run --release -p xconn-cluster --example bench`, or only the ones whose
//! name contains a word with `-- <word>`. Each line shows the best round, per operation.
use bytes::Bytes;
use std::hint::black_box;
use std::io::IoSlice;
use std::time::{Duration, Instant};
use xconn_cluster::batch::Batch;
use xconn_cluster::claims::Claims;
use xconn_cluster::handshake::{Handshake, Local};
use xconn_cluster::intern::{Interner, Strings};
use xconn_cluster::members::Members;
use xconn_cluster::peer::PeerState;
use xconn_cluster::registry::Registry;
use xconn_cluster::wire::{
    Call, Codec, DEFAULT_MAX_FRAME, Event, Frame, Invoke, Match, Payload, Sid, decode, encode, encode_header,
};

/// Run `f` for about 400 ms, in rounds of `batch` calls, and report the best round per call.
fn bench(name: &str, batch: u64, f: impl FnMut()) {
    bench_per(name, batch, 1, f)
}

/// Like `bench`, but each call does `per` operations and the time is reported per operation.
/// Whether the benchmark called `name` passes the filter, so its setup is worth doing.
fn runs(name: &str) -> bool {
    std::env::args().nth(1).is_none_or(|filter| name.contains(&filter))
}

fn bench_per(name: &str, batch: u64, per: u64, mut f: impl FnMut()) {
    if !runs(name) {
        return;
    }
    for _ in 0..batch.min(1000) {
        f();
    }
    let mut best = f64::MAX;
    let start = Instant::now();
    let mut calls = 0u64;
    while start.elapsed() < Duration::from_millis(400) {
        let round = Instant::now();
        for _ in 0..batch {
            f();
        }
        best = best.min(round.elapsed().as_nanos() as f64 / (batch * per) as f64);
        calls += batch;
    }
    let rate = 1e9 / best;
    let rate = if rate > 1e6 {
        format!("{:7.1} M/s", rate / 1e6)
    } else {
        format!("{:7.1} k/s", rate / 1e3)
    };
    println!("{name:<56} {best:>8.1} ns  {rate}   ({} ops)", calls * per);
}

fn payload(data: &[u8]) -> Payload<'_> {
    Payload::Encoded {
        codec: Codec::MsgPack,
        kwargs: false,
        data,
    }
}

fn main() {
    let small = [0x92, 0x01, 0x02];
    // The large payload lives in a `Bytes`, as a received buffer would, so the batch can keep it
    // by reference.
    let source = Bytes::from(vec![0x91u8; 4096]);
    let big = &source[..];
    let call = Frame::Call(Call {
        request: 123_456,
        registration: 7 << 10 | 3,
        callee: 4_503_599_627_370_000,
        caller: None,
        receive_progress: false,
        progress: false,
        procedure: None,
        payload: payload(&small),
    });
    let event = Frame::Event(Event {
        realm: Sid::Handle(1),
        topic: Sid::Handle(9),
        publication: 4_503_599_627_370_001,
        publisher: None,
        exclude: None,
        eligible: None,
        exclude_authid: None,
        eligible_authid: None,
        exclude_authrole: None,
        eligible_authrole: None,
        payload: payload(&small),
    });
    let result = Frame::Result {
        request: 123_456,
        progress: false,
        payload: payload(&small),
    };
    let big_result = Frame::Result {
        request: 123_456,
        progress: false,
        payload: payload(big),
    };

    println!("== wire codec");
    let mut out = Vec::with_capacity(8192);
    for (name, frame) in [
        ("call", &call),
        ("event", &event),
        ("result", &result),
        ("result 4 KiB", &big_result),
    ] {
        let mut bytes = Vec::new();
        encode(frame, &mut bytes).unwrap();
        bench(&format!("encode {name} ({} B)", bytes.len()), 10_000, || {
            out.clear();
            encode(black_box(frame), &mut out).unwrap();
            black_box(&out);
        });
        bench(&format!("encode_header {name}"), 10_000, || {
            out.clear();
            black_box(encode_header(black_box(frame), &mut out).unwrap());
        });
        bench(&format!("decode {name}"), 10_000, || {
            black_box(decode(black_box(&bytes), DEFAULT_MAX_FRAME).unwrap());
        });
    }
    // A read buffer of back-to-back calls, decoded in one pass.
    let mut stream = Vec::new();
    for _ in 0..1000 {
        encode(&call, &mut stream).unwrap();
    }
    bench_per("decode 1000 calls from one buffer, per frame", 100, 1000, || {
        let mut at = 0;
        while let Some((frame, used)) = decode(black_box(&stream[at..]), DEFAULT_MAX_FRAME).unwrap() {
            black_box(frame);
            at += used;
        }
    });

    println!("== batch (one write_vectored per round)");
    let small_source = Bytes::copy_from_slice(&small);
    let mut batch = Batch::new();
    for (name, frame, src, count) in [
        ("64 small calls", &call, &small_source, 64u64),
        ("64 4 KiB results", &big_result, &source, 64u64),
    ] {
        bench_per(&format!("batch of {name}, per frame"), 100, count, || {
            for _ in 0..count {
                batch.push(black_box(frame), src).unwrap();
            }
            let mut slices = [IoSlice::new(&[]); 1024];
            let filled = batch.slices(&mut slices);
            let written: usize = slices[..filled].iter().map(|slice| slice.len()).sum();
            black_box(filled);
            batch.advance(written);
        });
    }

    println!("== handshake (HMAC-SHA256)");
    let local1 = Local::new(1, 1, "cluster".into(), vec![7; 32], 0, DEFAULT_MAX_FRAME as u64).unwrap();
    let local2 = Local::new(2, 1, "cluster".into(), vec![7; 32], 0, DEFAULT_MAX_FRAME as u64).unwrap();
    bench("full handshake, both sides", 1000, || {
        let (mut to2, mut to1) = (Vec::new(), Vec::new());
        let mut dialer = Handshake::dial(&local1, Some(2), [1; 16], &mut to2);
        let mut acceptor = Handshake::accept(&local2, [2; 16]);
        acceptor.receive(&to2, &mut to1).unwrap();
        to2.clear();
        dialer.receive(&to1, &mut to2).unwrap();
        acceptor.receive(&to2, &mut Vec::new()).unwrap();
        black_box(acceptor.peer().unwrap());
    });

    println!("== string handles");
    let mut interner = Interner::new();
    let mut defines = Vec::new();
    let uris: Vec<String> = (0..1000).map(|n| format!("com.example.procedure{n}")).collect();
    for uri in &uris {
        interner.sid(uri, &mut defines);
    }
    let mut n = 0;
    bench("Interner::sid, known string", 10_000, || {
        n = (n + 1) % uris.len();
        black_box(interner.sid(black_box(&uris[n]), &mut defines));
    });
    let mut strings = Strings::new();
    for (i, uri) in uris.iter().enumerate() {
        strings.define(i as u64 + 1, uri).unwrap();
    }
    bench("Strings::resolve", 10_000, || {
        n = (n + 1) % uris.len();
        black_box(strings.resolve(Sid::Handle(n as u64 + 1)).unwrap());
    });

    println!("== peer state");
    let joins: Vec<Frame> = (1..=10_000u64)
        .map(|session| Frame::SessionJoin {
            session,
            realm: Sid::Inline("realm1"),
            authid: Sid::Inline("alice"),
            authrole: Sid::Inline("user"),
            authmethod: Sid::Inline("ticket"),
            authprovider: None,
            pubkey: None,
            authextra: None,
        })
        .collect();
    let registers: Vec<Frame> = (1..=10_000u64)
        .map(|n| Frame::Register {
            realm: Sid::Inline("realm1"),
            registration: n,
            callee: n,
            claim: 0,
            procedure: Sid::Inline("com.example.add"),
            matching: Match::Exact,
            invoke: Invoke::RoundRobin,
        })
        .collect();
    bench_per("apply 10k joins + 10k registers, per frame", 1, 20_000, || {
        let mut state = PeerState::new();
        for frame in joins.iter().chain(&registers) {
            state
                .apply(frame, |change| {
                    black_box(change);
                })
                .unwrap();
        }
        black_box(state);
    });
    let mut state = PeerState::new();
    for frame in joins.iter().chain(&registers) {
        state.apply(frame, |_| {}).unwrap();
    }
    bench_per("resync 20k unchanged entries, per frame", 1, 20_002, || {
        state.reconnected();
        state.apply(&Frame::SyncStart, |_| {}).unwrap();
        for frame in joins.iter().chain(&registers) {
            state.apply(frame, |_| panic!()).unwrap();
        }
        state.apply(&Frame::SyncEnd, |_| panic!()).unwrap();
    });

    println!("== membership and registry");
    let mut members = Members::new(1);
    for node in 2..=16 {
        members.add(node);
    }
    bench("Members::owner, 16 nodes", 10_000, || {
        n = (n + 1) % uris.len();
        black_box(members.owner("realm1", black_box(&uris[n])));
    });
    let mut registry = Registry::new(1, 1);
    let now = Instant::now();
    for (i, uri) in uris.iter().enumerate() {
        registry
            .registered(
                2,
                0,
                i as u64 + 100,
                "realm1",
                uri,
                Match::Exact,
                Invoke::Single,
                |_| {},
            )
            .unwrap();
    }
    bench("Registry::lookup, 1000 URIs", 10_000, || {
        n = (n + 1) % uris.len();
        black_box(registry.lookup("realm1", black_box(&uris[n]), Match::Exact));
    });
    let mut request = 0u64;
    bench("decide + registered + unregistered (new URI)", 1000, || {
        request += 1;
        let id = match registry.decide(
            3,
            request,
            "realm1",
            "com.example.fresh",
            Match::Exact,
            Invoke::Single,
            now,
        ) {
            xconn_cluster::registry::Decision::Grant(id) => id,
            deny => panic!("{deny:?}"),
        };
        registry
            .registered(
                3,
                request,
                id,
                "realm1",
                "com.example.fresh",
                Match::Exact,
                Invoke::Single,
                |_| {},
            )
            .unwrap();
        registry.unregistered(id);
    });
    let local_members = Members::new(1);
    {
        let mut registry = Registry::new(1, 1);
        let mut claims: Claims<u64> = Claims::new();
        let mut request = 0u64;
        bench("claim (local owner) + register, shared URI", 1000, || {
            request += 1;
            let step = claims.claim(
                &local_members,
                &mut registry,
                "realm1",
                "com.example.shared",
                Match::Exact,
                Invoke::RoundRobin,
                request,
                now,
            );
            let xconn_cluster::claims::Step::Done {
                decision: xconn_cluster::registry::Decision::Grant(id),
                ..
            } = step
            else {
                panic!()
            };
            registry
                .registered(
                    1,
                    request,
                    id,
                    "realm1",
                    "com.example.shared",
                    Match::Exact,
                    Invoke::RoundRobin,
                    |_| {},
                )
                .unwrap();
        });
    }
    for outstanding in [0u64, 100, 1000, 10_000] {
        let name = format!("decide + register, {outstanding} unused grants on the URI");
        if !runs(&name) {
            continue;
        }
        let mut registry = Registry::new(1, 1);
        let mut request = 0u64;
        for _ in 0..outstanding {
            request += 1;
            registry.decide(
                2,
                request,
                "realm1",
                "com.example.shared",
                Match::Exact,
                Invoke::RoundRobin,
                now,
            );
        }
        bench(&name, 1000, || {
            request += 1;
            let xconn_cluster::registry::Decision::Grant(id) = registry.decide(
                3,
                request,
                "realm1",
                "com.example.shared",
                Match::Exact,
                Invoke::RoundRobin,
                now,
            ) else {
                panic!()
            };
            registry
                .registered(
                    3,
                    request,
                    id,
                    "realm1",
                    "com.example.shared",
                    Match::Exact,
                    Invoke::RoundRobin,
                    |_| {},
                )
                .unwrap();
        });
    }
}
