#![cfg(feature = "router")]
use std::{hint::black_box, time::Instant};
use wampproto::{
    dealer::ConcurrentDealer,
    messages::{call::Call, register::Register, registered::Registered, types::Value},
    types::SessionDetails,
};

#[test]
#[ignore = "release timing experiment"]
fn rpc_cost() {
    for n in [16, 256, 4096] {
        for mode in ["exact", "prefix", "overlap", "varied", "wildcard", "leading"] {
            let wildcard = matches!(mode, "wildcard" | "leading");
            let mut d = ConcurrentDealer::new(false);
            for id in 1..=2 {
                d.add_session(SessionDetails::new(
                    id,
                    "realm".into(),
                    "user".into(),
                    "role".into(),
                    false,
                ))
                .unwrap();
            }
            let base = format!("rpc.{:06}", n - 1);
            let miss = if mode == "varied" {
                "z".repeat(270)
            } else {
                "zzz.999999.run".into()
            };
            let hit = if mode == "varied" {
                format!("{base}.{}", "a".repeat(256))
            } else if mode == "exact" {
                base.clone()
            } else {
                format!("{base}.run")
            };
            let registrations: Vec<_> = (0..n)
                .map(|i| {
                    Box::new(Register {
                        request_id: i + 1,
                        procedure: if mode == "leading" {
                            format!(".{i:06}.run")
                        } else if mode == "wildcard" {
                            format!("rpc.{i:06}.")
                        } else if mode == "varied" && i != n - 1 {
                            format!("rpc.{i:06}{}", "x".repeat(i as usize % 256))
                        } else if mode == "overlap" && i < 8 {
                            base[..i as usize + 1].into()
                        } else {
                            format!("rpc.{i:06}")
                        },
                        options: [(
                            "match".into(),
                            Value::str(if wildcard {
                                "wildcard"
                            } else if mode == "exact" {
                                "exact"
                            } else {
                                "prefix"
                            }),
                        )]
                        .into(),
                    })
                })
                .collect();
            let start = Instant::now();
            for r in registrations {
                assert!(d.registration(1, r).unwrap().message.as_any().is::<Registered>());
            }
            let reg = start.elapsed().as_nanos() / n as u128;
            let measure = |uri, found| dispatch(&d, uri, found, if wildcard { 500 } else { 10000 });
            println!("{mode} {n} {reg} {} {}", measure(&hit, true), measure(&miss, false));
        }
    }
}

fn dispatch(d: &ConcurrentDealer, uri: &str, found: bool, count: i64) -> u128 {
    let mut samples = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        for request_id in 1..=count {
            let out = d
                .receive_message(
                    2,
                    Box::new(Call {
                        request_id,
                        procedure: black_box(uri).into(),
                        options: Default::default(),
                        payload: Default::default(),
                    }),
                )
                .unwrap()
                .unwrap();
            assert_eq!(out.recipient, if found { 1 } else { 2 });
            black_box(out);
            if found {
                black_box(d.abandon_call(2, request_id).unwrap());
            }
        }
        samples.push(start.elapsed().as_nanos() / count as u128);
        assert_eq!(d.pending_invocations(), 0);
    }
    samples.sort_unstable();
    samples[2]
}

#[test]
#[ignore = "release timing experiment"]
fn exact_heavy() {
    println!("policy patterns exact first last miss unrelated");
    for policy in ["prefix", "wildcard"] {
        for n in [0, 1, 5, 10, 20, 50, 100] {
            let mut d = ConcurrentDealer::new(false);
            for id in 1..=2 {
                d.add_session(SessionDetails::new(
                    id,
                    "realm".into(),
                    "user".into(),
                    "role".into(),
                    false,
                ))
                .unwrap();
            }
            let mut add = |request_id, procedure, policy| {
                let r = Register {
                    request_id,
                    procedure,
                    options: [("match".into(), Value::str(policy))].into(),
                };
                assert!(
                    d.registration(1, Box::new(r))
                        .unwrap()
                        .message
                        .as_any()
                        .is::<Registered>()
                );
            };
            for i in 0..10000 {
                add(i + 1, format!("rpc.{i:05}.run"), "exact");
            }
            for i in 0..n {
                add(i + 10001, format!("svc.{i:03}."), policy);
            }
            let last = format!("svc.{:03}.run", (n - 1).max(0));
            let measure = |uri, found| dispatch(&d, uri, found, 5000);
            println!(
                "{policy} {n} {} {} {} {} {}",
                measure("rpc.09999.run", true),
                measure("svc.000.run", n > 0),
                measure(&last, n > 0),
                measure("svc.999.run", false),
                measure("zzz.999.run", false)
            );
        }
    }
}
