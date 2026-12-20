//! Decoding and encoding into a buffer with room, and a warm batch, allocate nothing.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::IoSlice;
use xconn_cluster::batch::Batch;
use xconn_cluster::wire::{
    Call, Codec, DEFAULT_MAX_FRAME, Event, FilterLists, Filters, Frame, List, Payload, Sid, decode, encode,
    encode_header,
};

struct Counting;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocations(run: impl FnOnce()) -> usize {
    let before = ALLOCATIONS.with(Cell::get);
    run();
    ALLOCATIONS.with(Cell::get) - before
}

const FILTERS: FilterLists<'static> = FilterLists {
    exclude: Some(List::new(&[1, 2, 3])),
    eligible: None,
    exclude_authid: None,
    eligible_authid: None,
    exclude_authrole: Some(List::new(&[Sid::Handle(4)])),
    eligible_authrole: None,
};

#[test]
fn hot_frames_do_not_allocate() {
    let payload = Payload::Encoded {
        codec: Codec::MsgPack,
        kwargs: false,
        data: &[0x92, 0x02, 0x03],
    };
    let frames = [
        Frame::Call(Call {
            request: 1,
            registration: 12290,
            callee: 7,
            caller: Some(9),
            receive_progress: true,
            progress: false,
            procedure: Some(Sid::Inline("com.example.add")),
            payload,
        }),
        Frame::Event(Event {
            realm: Sid::Handle(1),
            topic: Sid::Handle(3),
            publication: 5,
            publisher: Some(9),
            filters: Filters::new(&FILTERS),
            payload,
        }),
        Frame::Result {
            request: 1,
            progress: false,
            payload,
        },
    ];
    let mut out = Vec::with_capacity(4096);
    let mut forwarded = Vec::with_capacity(4096);
    let count = allocations(|| {
        for frame in &frames {
            out.clear();
            encode(frame, &mut out).unwrap();
            let (decoded, _) = decode(&out, DEFAULT_MAX_FRAME).unwrap().unwrap();
            // Re-encoding a decoded frame copies its lists as bytes.
            forwarded.clear();
            let data = encode_header(&decoded, &mut forwarded).unwrap();
            forwarded.extend_from_slice(data);
            assert_eq!(forwarded, out);
        }
    });
    assert_eq!(count, 0);
}

#[test]
fn a_warm_batch_does_not_allocate() {
    let source = bytes::Bytes::from(vec![0x91; 4096]);
    let frames = [
        Frame::Ping { token: 1 },
        Frame::Result {
            request: 7,
            progress: false,
            payload: Payload::Encoded {
                codec: Codec::MsgPack,
                kwargs: false,
                data: &source[..64],
            },
        },
        Frame::Result {
            request: 8,
            progress: false,
            payload: Payload::Encoded {
                codec: Codec::MsgPack,
                kwargs: false,
                data: &source[64..],
            },
        },
    ];
    let mut batch = Batch::new();
    let round = |batch: &mut Batch| {
        for frame in &frames {
            batch.push(frame, &source).unwrap();
        }
        let mut slices = [IoSlice::new(&[]); 8];
        let filled = batch.slices(&mut slices);
        let written: usize = slices[..filled].iter().map(|slice| slice.len()).sum();
        batch.advance(written);
    };
    // Sizes the buffers, and turns the source into a shared buffer on its first slice.
    round(&mut batch);
    assert_eq!(allocations(|| (0..100).for_each(|_| round(&mut batch))), 0);
}

/// A 4 KiB result frame whose payload is all of `source`.
fn big_result(source: &bytes::Bytes) -> Frame<'_> {
    Frame::Result {
        request: 7,
        progress: false,
        payload: Payload::Encoded {
            codec: Codec::MsgPack,
            kwargs: false,
            data: source,
        },
    }
}

#[test]
fn steady_batches_above_the_kept_size_do_not_allocate() {
    // 513 frames with 4 KiB payloads need more than the kept 1024 parts.
    let source = bytes::Bytes::from(vec![0x91; 4096]);
    let mut batch = Batch::new();
    let round = |batch: &mut Batch| {
        for _ in 0..513 {
            batch.push(&big_result(&source), &source).unwrap();
        }
        while !batch.is_empty() {
            let mut slices = [IoSlice::new(&[]); 1024];
            let filled = batch.slices(&mut slices);
            let written: usize = slices[..filled].iter().map(|slice| slice.len()).sum();
            batch.advance(written);
        }
    };
    // The first shrink window trims the doubled capacity to what these batches need, once.
    (0..128).for_each(|_| round(&mut batch));
    assert_eq!(allocations(|| (0..200).for_each(|_| round(&mut batch))), 0);
}

#[test]
fn a_fresh_source_costs_at_most_one_allocation() {
    // Zero-copy, but the first slice of a Bytes from a Vec may allocate its shared count.
    let sources: Vec<bytes::Bytes> = (0..100).map(|_| bytes::Bytes::from(vec![0x91; 4096])).collect();
    let warm = bytes::Bytes::from(vec![0x91; 4096]);
    let mut batch = Batch::new();
    // Size the batch's own buffers with a source that is already shared.
    for _ in 0..2 {
        for _ in &sources {
            batch.push(&big_result(&warm), &warm).unwrap();
        }
        batch.advance(batch.len());
    }
    let count = allocations(|| {
        for source in &sources {
            batch.push(&big_result(source), source).unwrap();
        }
    });
    assert!(
        count <= sources.len(),
        "{count} allocations for {} sources",
        sources.len()
    );
}
