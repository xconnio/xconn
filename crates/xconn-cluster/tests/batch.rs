use bytes::Bytes;
use std::io::IoSlice;
use xconn_cluster::batch::{Batch, INLINE_MAX, MAX_PINNED};
use xconn_cluster::wire::{Call, Codec, Error, Frame, Payload, Sid, encode};

fn payload(data: &[u8]) -> Payload<'_> {
    Payload::Encoded {
        codec: Codec::MsgPack,
        kwargs: false,
        data,
    }
}

fn call(data: &[u8]) -> Frame<'_> {
    Frame::Call(Call {
        request: 1,
        registration: 2,
        callee: 3,
        caller: None,
        receive_progress: false,
        progress: false,
        procedure: None,
        payload: payload(data),
    })
}

fn result(data: &[u8]) -> Frame<'_> {
    Frame::Result {
        request: 9,
        progress: false,
        payload: payload(data),
    }
}

/// Everything the batch would write, gathered `limit` slices and `chunk` bytes at a time.
fn drain(batch: &mut Batch, limit: usize, chunk: usize) -> Vec<u8> {
    let mut out = Vec::new();
    while !batch.is_empty() {
        let mut slices = vec![IoSlice::new(&[]); limit];
        let filled = batch.slices(&mut slices);
        assert!(filled > 0);
        let mut written = 0;
        for slice in &slices[..filled] {
            let take = slice.len().min(chunk - written);
            out.extend_from_slice(&slice[..take]);
            written += take;
            if written == chunk {
                break;
            }
        }
        batch.advance(written);
    }
    out
}

/// A buffer holding one small and one large payload, and the frames using them.
fn mixed(source: &Bytes) -> (Vec<Frame<'_>>, Vec<u8>) {
    let (small, large) = source.split_at(100);
    let frames = vec![
        Frame::Ping { token: 1 },
        call(small),
        call(large),
        Frame::Pong { token: 2 },
        result(large),
        result(small),
        Frame::Unsubscribe { subscription: 4 },
    ];
    let mut expected = Vec::new();
    for frame in &frames {
        encode(frame, &mut expected).unwrap();
    }
    (frames, expected)
}

fn source() -> Bytes {
    Bytes::from((0..5000u32).map(|n| n as u8).collect::<Vec<_>>())
}

#[test]
fn the_batch_writes_the_same_bytes_as_encoding_each_frame() {
    let source = source();
    let (frames, expected) = mixed(&source);
    let mut batch = Batch::new();
    for frame in &frames {
        batch.push(frame, &source).unwrap();
    }
    assert_eq!(batch.len(), expected.len());
    assert_eq!(drain(&mut batch, 1024, usize::MAX), expected);
    assert!(batch.is_empty());
}

#[test]
fn large_payloads_are_referenced_and_copied_bytes_merge() {
    let source = source();
    let (frames, _) = mixed(&source);
    let mut batch = Batch::new();
    for frame in &frames {
        batch.push(frame, &source).unwrap();
    }
    let mut slices = [IoSlice::new(&[]); 16];
    let filled = batch.slices(&mut slices);
    // Copied, large payload, copied (two headers and a small payload around it), large payload,
    // copied.
    assert_eq!(filled, 5);
    let large = &source[100..];
    for at in [1, 3] {
        assert_eq!(
            slices[at].as_ptr(),
            large.as_ptr(),
            "slice {at} is not the source payload"
        );
        assert_eq!(slices[at].len(), large.len());
    }
}

#[test]
fn small_frames_form_one_slice() {
    let mut batch = Batch::new();
    let small = [0x91, 0x01];
    let source = Bytes::copy_from_slice(&small);
    for token in 0..100 {
        batch.push_frame(&Frame::Ping { token }).unwrap();
        batch.push(&result(&source), &source).unwrap();
    }
    let mut slices = [IoSlice::new(&[]); 4];
    assert_eq!(batch.slices(&mut slices), 1);
}

#[test]
fn a_payload_at_the_threshold_is_referenced() {
    let source = Bytes::from(vec![1u8; INLINE_MAX]);
    let mut batch = Batch::new();
    batch.push(&result(&source[..INLINE_MAX - 1]), &source).unwrap();
    batch.push(&result(&source), &source).unwrap();
    let mut slices = [IoSlice::new(&[]); 4];
    assert_eq!(batch.slices(&mut slices), 2);
    assert_eq!(slices[1].as_ptr(), source.as_ptr());
}

#[test]
fn a_payload_much_smaller_than_its_source_is_copied() {
    // A 300-byte payload must not keep a whole 64 KiB receive buffer alive.
    let source = Bytes::from(vec![7u8; 64 * 1024]);
    let mut batch = Batch::new();
    batch.push(&result(&source[..300]), &source).unwrap();
    {
        let mut slices = [IoSlice::new(&[]); 4];
        assert_eq!(batch.slices(&mut slices), 1);
        assert_ne!(slices[0].as_ptr(), source.as_ptr());
    }
    // At 1/MAX_PINNED of the source it is kept by reference.
    let quarter = source.len() / MAX_PINNED;
    batch.push(&result(&source[..quarter]), &source).unwrap();
    let mut slices = [IoSlice::new(&[]); 4];
    assert_eq!(batch.slices(&mut slices), 2);
    assert_eq!(slices[1].as_ptr(), source.as_ptr());
}

#[test]
fn payload_data_outside_the_source_is_copied() {
    let elsewhere = vec![5u8; 1000];
    let source = source();
    let mut batch = Batch::new();
    batch.push(&result(&elsewhere), &source).unwrap();
    let mut slices = [IoSlice::new(&[]); 4];
    assert_eq!(batch.slices(&mut slices), 1);
    let mut expected = Vec::new();
    encode(&result(&elsewhere), &mut expected).unwrap();
    assert_eq!(&*slices[0], expected.as_slice());
}

#[test]
fn partial_writes_and_few_slices_keep_the_stream_intact() {
    let source = source();
    let (frames, expected) = mixed(&source);
    for limit in [1, 2, 3, 1024] {
        for chunk in [1, 2, 7, 99, 255, 256, 1000, 4097] {
            let mut batch = Batch::new();
            for frame in &frames {
                batch.push(frame, &source).unwrap();
            }
            assert_eq!(
                drain(&mut batch, limit, chunk),
                expected,
                "limit {limit}, chunk {chunk}"
            );
        }
    }
}

#[test]
fn frames_queued_between_writes_follow_in_order() {
    let source = source();
    let (frames, expected) = mixed(&source);
    let mut batch = Batch::new();
    let mut out = Vec::new();
    for frame in &frames {
        batch.push(frame, &source).unwrap();
        // Write a little after each push, leaving the rest for later.
        let mut slices = [IoSlice::new(&[]); 2];
        let filled = batch.slices(&mut slices);
        let take = slices[..filled][0].len().min(5);
        out.extend_from_slice(&slices[0][..take]);
        batch.advance(take);
    }
    out.extend(drain(&mut batch, 1024, usize::MAX));
    assert_eq!(out, expected);
}

#[test]
fn an_invalid_frame_queues_nothing() {
    let mut batch = Batch::new();
    let source = Bytes::new();
    let bad = Frame::SessionLeave { session: 0 };
    assert_eq!(batch.push(&bad, &source), Err(Error::Invalid("ID")));
    assert_eq!(batch.push_frame(&bad), Err(Error::Invalid("ID")));
    let empty = Frame::Result {
        request: 1,
        progress: false,
        payload: payload(&[]),
    };
    assert!(batch.push(&empty, &source).is_err());
    assert!(batch.is_empty());
    let mut slices = [IoSlice::new(&[]); 1];
    assert_eq!(batch.slices(&mut slices), 0);
}

#[test]
#[should_panic(expected = "advanced past the queued bytes")]
fn advancing_past_the_end_panics() {
    let mut batch = Batch::new();
    batch.push_frame(&Frame::Ping { token: 1 }).unwrap();
    batch.advance(batch.len() + 1);
}

#[test]
fn sids_and_events_go_through_the_batch_too() {
    let source = source();
    let frame = Frame::Error {
        request: 3,
        error: Sid::Inline("com.example.error"),
        payload: payload(&source[..1000]),
    };
    let mut batch = Batch::new();
    batch.push(&frame, &source).unwrap();
    let mut expected = Vec::new();
    encode(&frame, &mut expected).unwrap();
    assert_eq!(drain(&mut batch, 1024, usize::MAX), expected);
}
