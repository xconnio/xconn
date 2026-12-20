//! Decoding and encoding into a buffer with room allocate nothing.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use xconn_cluster::wire::{
    Call, Codec, DEFAULT_MAX_FRAME, Event, Frame, List, Payload, Sid, decode, encode, encode_header,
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
            exclude: Some(List::new(&[1, 2, 3])),
            eligible: None,
            exclude_authid: None,
            eligible_authid: None,
            exclude_authrole: Some(List::new(&[Sid::Handle(4)])),
            eligible_authrole: None,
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
