use xconn_cluster::wire::{
    Call, CancelMode, Codec, DEFAULT_MAX_FRAME, Error, Event, FilterLists, Filters, Frame, GoodbyeReason, Invoke, List,
    MAX_ID, Match, Payload, Sid, decode, encode, encode_header, frame_len,
};

const INLINE: Sid<'static> = Sid::Inline("com.example.inline");
/// `2^49 + n` takes exactly 8 varint bytes: `8n 80 80 80 80 80 80 01`.
const BIG: u64 = 1 << 49;
/// MessagePack `[21.5]`.
const ARGS_21_5: &[u8] = &[0x91, 0xcb, 0x40, 0x35, 0x80, 0, 0, 0, 0, 0];

fn hex(text: &str) -> Vec<u8> {
    text.split_whitespace()
        .map(|byte| u8::from_str_radix(byte, 16).unwrap())
        .collect()
}

fn encoded(frame: &Frame<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    encode(frame, &mut out).unwrap();
    out
}

fn decoded(bytes: &[u8]) -> Result<Frame<'_>, Error> {
    match decode(bytes, DEFAULT_MAX_FRAME)? {
        Some((frame, used)) => {
            assert_eq!(used, bytes.len(), "frame did not take all bytes");
            Ok(frame)
        }
        None => panic!("frame reported as incomplete"),
    }
}

fn msgpack(data: &[u8]) -> Payload<'_> {
    Payload::Encoded {
        codec: Codec::MsgPack,
        kwargs: false,
        data,
    }
}

fn plain_event() -> Event<'static> {
    Event {
        realm: Sid::Handle(1),
        topic: Sid::Handle(3),
        publication: BIG + 1,
        publisher: None,
        filters: Filters::NONE,
        payload: msgpack(ARGS_21_5),
    }
}

/// Every filter list, some of them empty.
const ALL_FILTERS: FilterLists<'static> = FilterLists {
    exclude: Some(List::new(&[1, MAX_ID])),
    eligible: Some(List::new(&[])),
    exclude_authid: Some(List::new(&[Sid::Handle(8), INLINE])),
    eligible_authid: Some(List::new(&[Sid::Handle(9)])),
    exclude_authrole: Some(List::new(&[])),
    eligible_authrole: Some(List::new(&[Sid::Handle(4)])),
};

fn plain_call() -> Call<'static> {
    Call {
        request: 1,
        registration: 12290,
        callee: BIG + 5,
        caller: None,
        receive_progress: false,
        progress: false,
        procedure: None,
        payload: msgpack(&[0x92, 0x02, 0x03]),
    }
}

/// Every frame type, with optional fields both absent and present.
fn samples() -> Vec<Frame<'static>> {
    vec![
        Frame::Hello {
            node: 3,
            incarnation: u64::MAX,
            cluster: "prod",
            nonce: [7; 16],
            features: 0b101,
            max_frame: DEFAULT_MAX_FRAME as u64,
        },
        Frame::Welcome {
            node: 1023,
            incarnation: 0,
            nonce: [1; 16],
            mac: [2; 32],
            features: 0,
            max_frame: 1,
        },
        Frame::Auth { mac: [9; 32] },
        Frame::Ping { token: 0 },
        Frame::Pong { token: u64::MAX },
        Frame::Goodbye {
            reason: GoodbyeReason::Shutdown,
        },
        Frame::Goodbye {
            reason: GoodbyeReason::ConfigMismatch,
        },
        Frame::Goodbye {
            reason: GoodbyeReason::ProtocolError,
        },
        Frame::SyncStart,
        Frame::SyncEnd,
        Frame::Define {
            id: 1,
            value: "com.example.add",
        },
        Frame::Define { id: 300, value: "" },
        Frame::SessionJoin {
            session: MAX_ID,
            realm: Sid::Handle(1),
            authid: Sid::Handle(2),
            authrole: Sid::Handle(3),
            authmethod: Sid::Handle(4),
            authprovider: None,
            pubkey: None,
            authextra: None,
        },
        Frame::SessionJoin {
            session: 1,
            realm: INLINE,
            authid: Sid::Inline("alice"),
            authrole: Sid::Inline("user"),
            authmethod: Sid::Inline("cryptosign"),
            authprovider: Some(Sid::Inline("static")),
            pubkey: Some("ab12"),
            authextra: Some(&[0x80]),
        },
        Frame::SessionLeave { session: BIG },
        Frame::Register {
            realm: Sid::Handle(1),
            registration: 12290,
            callee: BIG + 5,
            claim: 300,
            procedure: Sid::Handle(2),
            matching: Match::Exact,
            invoke: Invoke::Single,
        },
        Frame::Register {
            realm: INLINE,
            registration: 1,
            callee: 1,
            claim: 0,
            procedure: INLINE,
            matching: Match::Wildcard,
            invoke: Invoke::Random,
        },
        Frame::Unregister {
            registration: 12290,
            callee: BIG + 5,
        },
        Frame::Subscribe {
            realm: Sid::Handle(1),
            subscription: 77,
            topic: Sid::Handle(3),
            matching: Match::Prefix,
        },
        Frame::Unsubscribe { subscription: 77 },
        Frame::Claim {
            request: 9,
            realm: Sid::Handle(1),
            procedure: Sid::Handle(2),
            matching: Match::Exact,
            invoke: Invoke::RoundRobin,
        },
        Frame::Grant {
            request: 9,
            registration: 12290,
        },
        Frame::Deny {
            request: 9,
            error: Sid::Inline("wamp.error.procedure_already_exists"),
        },
        Frame::Kill {
            session: BIG,
            reason: Sid::Handle(5),
            message: None,
        },
        Frame::Kill {
            session: BIG,
            reason: INLINE,
            message: Some("bye"),
        },
        Frame::Event(plain_event()),
        Frame::Event(Event {
            publisher: Some(BIG + 7),
            filters: Filters::new(&ALL_FILTERS),
            payload: Payload::Empty,
            ..plain_event()
        }),
        Frame::Call(plain_call()),
        Frame::Call(Call {
            caller: Some(BIG + 9),
            receive_progress: true,
            progress: true,
            procedure: Some(INLINE),
            payload: Payload::Serialized {
                serializer: 127,
                data: b"opaque",
            },
            ..plain_call()
        }),
        Frame::CallMore {
            request: 1,
            progress: true,
            payload: Payload::Encoded {
                codec: Codec::Json,
                kwargs: true,
                data: b"[1],{\"a\":2}",
            },
        },
        Frame::Result {
            request: 1,
            progress: false,
            payload: Payload::Encoded {
                codec: Codec::Cbor,
                kwargs: false,
                data: &[0x81, 0x05],
            },
        },
        Frame::Error {
            request: 1,
            error: Sid::Handle(6),
            payload: Payload::Serialized {
                serializer: 0,
                data: &[],
            },
        },
        Frame::Cancel {
            request: 1,
            mode: CancelMode::Kill,
        },
        Frame::Cancel {
            request: u64::MAX,
            mode: CancelMode::KillNoWait,
        },
    ]
}

#[test]
fn every_frame_round_trips() {
    for frame in samples() {
        let bytes = encoded(&frame);
        assert_eq!(decoded(&bytes).unwrap(), frame);
    }
}

#[test]
fn every_prefix_is_incomplete() {
    for frame in samples() {
        let bytes = encoded(&frame);
        for end in 0..bytes.len() {
            assert_eq!(
                decode(&bytes[..end], DEFAULT_MAX_FRAME),
                Ok(None),
                "{frame:?} cut at {end}"
            );
        }
    }
}

#[test]
fn frame_len_reads_only_the_length_prefix() {
    for frame in samples() {
        let bytes = encoded(&frame);
        assert_eq!(frame_len(&bytes, DEFAULT_MAX_FRAME), Ok(Some(bytes.len())), "{frame:?}");
        assert_eq!(
            frame_len(&bytes[..1], DEFAULT_MAX_FRAME).unwrap().is_some(),
            bytes[0] < 0x80
        );
    }
    assert_eq!(frame_len(&[], DEFAULT_MAX_FRAME), Ok(None));
    assert_eq!(frame_len(&[0x80, 0x01], 100), Err(Error::FrameSize(128)));
    assert_eq!(frame_len(&[0], 100), Err(Error::FrameSize(0)));
}

#[test]
fn frames_split_at_every_byte_decode_in_order() {
    let frames = samples();
    let mut stream = Vec::new();
    for frame in &frames {
        encode(frame, &mut stream).unwrap();
    }
    for split in 0..=stream.len() {
        let mut buf = stream[..split].to_vec();
        let mut rest = &stream[split..];
        let mut seen = Vec::new();
        loop {
            match decode(&buf, DEFAULT_MAX_FRAME).unwrap() {
                Some((frame, used)) => {
                    seen.push(encoded(&frame));
                    buf.drain(..used);
                }
                None if rest.is_empty() => break,
                None => {
                    buf.extend_from_slice(rest);
                    rest = &[];
                }
            }
        }
        assert!(buf.is_empty());
        assert_eq!(seen, frames.iter().map(encoded).collect::<Vec<_>>());
    }
}

/// Anything the decoder accepts encodes back to the same bytes, and nothing panics.
#[test]
fn mutated_frames_never_panic_and_stay_canonical() {
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for frame in samples() {
        let original = encoded(&frame);
        for _ in 0..2000 {
            let mut bytes = original.clone();
            for _ in 0..=next() % 3 {
                let at = (next() as usize) % bytes.len();
                bytes[at] = next() as u8;
            }
            if next() % 4 == 0 {
                bytes.truncate((next() as usize) % bytes.len());
            }
            if let Ok(Some((frame, used))) = decode(&bytes, DEFAULT_MAX_FRAME) {
                assert_eq!(encoded(&frame), bytes[..used]);
            }
        }
    }
}

#[test]
fn golden_event() {
    let frame = Frame::Event(plain_event());
    let bytes = hex("18 20 01 00 03 81 80 80 80 80 80 80 01 02 01 91 cb 40 35 80 00 00 00 00 00");
    assert_eq!(encoded(&frame), bytes);
    assert_eq!(decoded(&bytes).unwrap(), frame);
}

#[test]
fn golden_event_with_disclose_me() {
    let frame = Frame::Event(Event {
        publisher: Some(BIG + 7),
        ..plain_event()
    });
    let bytes =
        hex("20 20 01 01 03 81 80 80 80 80 80 80 01 87 80 80 80 80 80 80 01 02 01 91 cb 40 35 80 00 00 00 00 00");
    assert_eq!(encoded(&frame), bytes);
    assert_eq!(decoded(&bytes).unwrap(), frame);
}

#[test]
fn golden_event_with_eligible_authrole() {
    let lists = FilterLists {
        eligible_authrole: Some(List::new(&[Sid::Handle(4)])),
        ..FilterLists::default()
    };
    let frame = Frame::Event(Event {
        filters: Filters::new(&lists),
        ..plain_event()
    });
    let bytes = hex("1a 20 01 40 03 81 80 80 80 80 80 80 01 01 04 02 01 91 cb 40 35 80 00 00 00 00 00");
    assert_eq!(encoded(&frame), bytes);
    assert_eq!(decoded(&bytes).unwrap(), frame);
}

#[test]
fn golden_call() {
    let frame = Frame::Call(plain_call());
    let bytes = hex("12 30 01 00 82 60 85 80 80 80 80 80 80 01 02 01 92 02 03");
    assert_eq!(encoded(&frame), bytes);
    assert_eq!(decoded(&bytes).unwrap(), frame);
}

#[test]
fn golden_result_cancel_and_inline_error() {
    let result = Frame::Result {
        request: 1,
        progress: false,
        payload: msgpack(&[0x91, 0x05]),
    };
    assert_eq!(encoded(&result), hex("07 32 01 00 02 01 91 05"));

    let cancel = Frame::Cancel {
        request: 1,
        mode: CancelMode::Kill,
    };
    assert_eq!(encoded(&cancel), hex("03 34 01 01"));

    let error = Frame::Error {
        request: 1,
        error: Sid::Inline("com.example.bad_input"),
        payload: Payload::Empty,
    };
    let mut bytes = hex("1a 33 01 00 15");
    bytes.extend_from_slice(b"com.example.bad_input");
    bytes.push(0);
    assert_eq!(encoded(&error), bytes);
    assert_eq!(decoded(&bytes).unwrap(), error);
}

#[test]
fn golden_hello() {
    let frame = Frame::Hello {
        node: 3,
        incarnation: 1,
        cluster: "prod",
        nonce: [0xaa; 16],
        features: 0,
        max_frame: DEFAULT_MAX_FRAME as u64,
    };
    let mut bytes = hex("1d 01 03 01 04");
    bytes.extend_from_slice(b"prod");
    bytes.extend_from_slice(&[0xaa; 16]);
    bytes.extend_from_slice(&hex("00 80 80 80 08"));
    assert_eq!(encoded(&frame), bytes);
    assert_eq!(decoded(&bytes).unwrap(), frame);
}

#[test]
fn frame_length_limits() {
    assert_eq!(decode(&hex("00"), DEFAULT_MAX_FRAME), Err(Error::FrameSize(0)));
    assert_eq!(decode(&hex("03 34 01 01"), 2), Err(Error::FrameSize(3)));
    // Refused as soon as the length is read, before the body arrives.
    assert_eq!(
        decode(&hex("81 80 80 10"), DEFAULT_MAX_FRAME),
        Err(Error::FrameSize(1 << 25 | 1))
    );
    assert_eq!(
        decode(&hex("ff ff ff ff ff ff ff ff ff ff 01"), usize::MAX),
        Err(Error::Varint)
    );
}

#[test]
fn malformed_varints() {
    // Overlong zero token.
    assert_eq!(decoded(&hex("03 04 80 00")), Err(Error::Varint));
    // Tenth byte above 1 overflows u64.
    assert_eq!(decoded(&hex("0b 04 ff ff ff ff ff ff ff ff ff 02")), Err(Error::Varint));
    // The largest u64 is accepted.
    assert_eq!(
        decoded(&hex("0b 04 ff ff ff ff ff ff ff ff ff 01")),
        Ok(Frame::Ping { token: u64::MAX })
    );
}

#[test]
fn malformed_frames() {
    assert_eq!(decoded(&hex("01 7f")), Err(Error::UnknownType(0x7f)));
    assert_eq!(decoded(&hex("03 04 01 00")), Err(Error::TrailingBytes));
    assert_eq!(decoded(&hex("01 04")), Err(Error::Truncated));
    // ID 0 and 2^53 + 1.
    assert_eq!(decoded(&hex("02 11 00")), Err(Error::Invalid("ID")));
    assert_eq!(
        decoded(&hex("09 11 81 80 80 80 80 80 80 10")),
        Err(Error::Invalid("ID"))
    );
    assert_eq!(
        decoded(&hex("09 11 80 80 80 80 80 80 80 10")),
        Ok(Frame::SessionLeave { session: MAX_ID })
    );
    // Define with handle 0, and with bad UTF-8.
    assert_eq!(decoded(&hex("04 09 00 01 61")), Err(Error::Invalid("string handle")));
    assert_eq!(decoded(&hex("04 09 01 01 ff")), Err(Error::Utf8));
    // Hello with node 0 and node 1024.
    assert_eq!(decoded(&hex("02 01 00")), Err(Error::Invalid("node ID")));
    assert_eq!(decoded(&hex("03 01 80 08")), Err(Error::Invalid("node ID")));
    // A string longer than the frame.
    assert_eq!(decoded(&hex("04 09 01 05 61")), Err(Error::Truncated));
    // Enum fields out of range.
    assert_eq!(decoded(&hex("02 06 03")), Err(Error::Invalid("goodbye reason")));
    assert_eq!(decoded(&hex("03 34 01 00")), Err(Error::Invalid("cancel mode")));
    assert_eq!(decoded(&hex("05 14 01 01 03 03")), Err(Error::Invalid("match policy")));
    assert_eq!(
        decoded(&hex("08 12 01 01 01 00 02 00 05")),
        Err(Error::Invalid("invoke policy"))
    );
}

#[test]
fn reserved_flags_are_refused() {
    // Result bit 1, CallMore bit 7, Kill bit 1, SessionJoin bit 3.
    assert_eq!(decoded(&hex("04 32 01 02 00")), Err(Error::ReservedFlags(0x02)));
    assert_eq!(decoded(&hex("04 31 01 80 00")), Err(Error::ReservedFlags(0x80)));
    assert_eq!(decoded(&hex("04 19 01 01 02")), Err(Error::ReservedFlags(0x02)));
    assert_eq!(
        decoded(&hex("07 10 01 01 01 01 01 08")),
        Err(Error::ReservedFlags(0x08))
    );
    // Event bit 7 (flags2) and Call bit 4 are not defined yet.
    assert_eq!(decoded(&hex("06 20 01 80 03 01 00")), Err(Error::ReservedFlags(0x80)));
    assert_eq!(decoded(&hex("06 30 01 10 01 01 00")), Err(Error::ReservedFlags(0x10)));
}

#[test]
fn malformed_payloads() {
    // Kind 4 is undefined, count must be 1 or 2, and kind 0 carries nothing.
    assert_eq!(decoded(&hex("04 32 01 00 04")), Err(Error::Invalid("payload kind")));
    assert_eq!(decoded(&hex("05 32 01 00 02 03")), Err(Error::Invalid("payload count")));
    assert_eq!(decoded(&hex("04 32 01 00 02")), Err(Error::Truncated));
    assert_eq!(decoded(&hex("05 32 01 00 00 01")), Err(Error::TrailingBytes));
    // A count with no element bytes, for args and for args and kwargs.
    assert_eq!(decoded(&hex("05 32 01 00 02 01")), Err(Error::Invalid("payload data")));
    assert_eq!(decoded(&hex("05 32 01 00 01 02")), Err(Error::Invalid("payload data")));
    // Serialized payloads may be empty.
    assert_eq!(
        decoded(&hex("04 32 01 00 85")),
        Ok(Frame::Result {
            request: 1,
            progress: false,
            payload: Payload::Serialized {
                serializer: 5,
                data: &[],
            },
        })
    );
}

#[test]
fn list_count_beyond_frame_is_refused_before_allocating() {
    // Event with an exclude list claiming 2^40 entries.
    assert_eq!(
        decoded(&hex("0c 20 01 02 03 01 80 80 80 80 80 20 00")),
        Err(Error::Truncated)
    );
}

#[test]
fn encode_refuses_invalid_values_and_writes_nothing() {
    let bad_exclude = FilterLists {
        exclude: Some(List::new(&[5, 0])),
        ..FilterLists::default()
    };
    let invalid = [
        Frame::SessionLeave { session: 0 },
        Frame::SessionLeave { session: MAX_ID + 1 },
        Frame::Define { id: 0, value: "x" },
        Frame::Deny {
            request: 1,
            error: Sid::Handle(0),
        },
        Frame::Hello {
            node: 0,
            incarnation: 0,
            cluster: "",
            nonce: [0; 16],
            features: 0,
            max_frame: 0,
        },
        Frame::Welcome {
            node: 1024,
            incarnation: 0,
            nonce: [0; 16],
            mac: [0; 32],
            features: 0,
            max_frame: 0,
        },
        Frame::Result {
            request: 1,
            progress: false,
            payload: Payload::Serialized {
                serializer: 128,
                data: &[],
            },
        },
        Frame::Result {
            request: 1,
            progress: false,
            payload: Payload::Encoded {
                codec: Codec::MsgPack,
                kwargs: false,
                data: &[],
            },
        },
        Frame::Event(Event {
            filters: Filters::new(&bad_exclude),
            ..plain_event()
        }),
    ];
    for frame in invalid {
        let mut out = vec![0xee];
        assert!(matches!(encode(&frame, &mut out), Err(Error::Invalid(_))), "{frame:?}");
        assert_eq!(out, [0xee], "{frame:?} wrote bytes");
    }
}

#[test]
fn header_and_payload_together_equal_the_whole_frame() {
    // A 200-byte payload needs a 2-byte length, so the header is shifted after writing.
    let big = [0x42; 200];
    let frames = [
        Frame::Call(plain_call()),
        Frame::Call(Call {
            payload: msgpack(&big),
            ..plain_call()
        }),
        Frame::Ping { token: 1 },
    ];
    for frame in frames {
        let mut out = vec![0xee];
        let data = encode_header(&frame, &mut out).unwrap();
        out.extend_from_slice(data);
        let mut whole = vec![0xee];
        encode(&frame, &mut whole).unwrap();
        assert_eq!(out, whole);
        assert_eq!(decoded(&whole[1..]).unwrap(), frame);
    }
}

#[test]
fn decoded_lists_iterate_their_items() {
    let lists = FilterLists {
        exclude: Some(List::new(&[3, BIG])),
        eligible_authrole: Some(List::new(&[Sid::Handle(4), INLINE])),
        ..FilterLists::default()
    };
    let frame = Frame::Event(Event {
        filters: Filters::new(&lists),
        ..plain_event()
    });
    let bytes = encoded(&frame);
    let Frame::Event(event) = decoded(&bytes).unwrap() else {
        panic!("not an event")
    };
    assert!(!event.filters.is_empty());
    assert_eq!(event.filters.eligible(), None);
    assert_eq!(event.filters.exclude_authid(), None);
    let exclude = event.filters.exclude().unwrap();
    assert_eq!(exclude.len(), 2);
    assert_eq!(exclude.iter().collect::<Vec<_>>(), [3, BIG]);
    assert_eq!(
        event.filters.eligible_authrole().unwrap().iter().collect::<Vec<_>>(),
        [Sid::Handle(4), INLINE]
    );
}
