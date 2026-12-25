//! A minimal bare-metal application for size measurements. The socket and executor are stand-ins,
//! so the binary links but does nothing useful. Without `client`, it is the baseline: a heap,
//! a panic handler and one socket read and write.
#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec;
use core::alloc::{GlobalAlloc, Layout};
use core::cell::Cell;
use core::future::Future;
use core::hint::black_box;
use core::pin::pin;
use core::task::{Context, Waker};
use embedded_io_async::{ErrorKind, ErrorType, Read, Write};

const HEAP_SIZE: usize = 64 * 1024;

/// A bump allocator over its own section, so the heap stays out of the static RAM figures.
struct Heap {
    next: Cell<usize>,
}

// The application has a single thread.
unsafe impl Sync for Heap {}

#[unsafe(link_section = ".heap")]
static mut ARENA: [u8; HEAP_SIZE] = [0; HEAP_SIZE];

unsafe impl GlobalAlloc for Heap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // The arena itself is only byte-aligned, so align the address, not the offset.
        let base = (&raw mut ARENA).cast::<u8>();
        let next = self.next.get();
        let padding = base.wrapping_add(next).align_offset(layout.align());
        let Some(end) = next
            .checked_add(padding)
            .and_then(|start| start.checked_add(layout.size()))
            .filter(|&end| end <= HEAP_SIZE)
        else {
            return core::ptr::null_mut();
        };
        self.next.set(end);
        unsafe { base.add(end - layout.size()) }
    }

    unsafe fn dealloc(&self, _: *mut u8, _: Layout) {}
}

#[global_allocator]
static HEAP: Heap = Heap { next: Cell::new(0) };

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    loop {
        core::hint::spin_loop();
    }
}

/// Returns whatever the optimizer cannot predict, as a network would.
struct Socket;

impl ErrorType for Socket {
    type Error = ErrorKind;
}

impl Read for Socket {
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, ErrorKind> {
        black_box(&mut *buf);
        Ok(black_box(buf.len()))
    }
}

impl Write for Socket {
    async fn write(&mut self, buf: &[u8]) -> Result<usize, ErrorKind> {
        Ok(black_box(black_box(buf).len()))
    }

    async fn flush(&mut self) -> Result<(), ErrorKind> {
        Ok(())
    }
}

#[cfg(not(feature = "client"))]
async fn run(mut socket: Socket) {
    let mut buf = vec![0; 64];
    let _ = socket.read(&mut buf).await;
    let _ = socket.write_all(&buf).await;
}

#[cfg(feature = "client")]
async fn run(socket: Socket) {
    use alloc::{boxed::Box, vec::Vec};
    use wampproto::authenticators::authenticator::ClientAuthenticator;
    use wampproto::serializers::codec::Codec;
    use wampproto::{HashMap, messages::types::Value};
    use xconn::portable::{Config, Session};

    // Choose at run time, so every enabled serializer and authenticator stays linked.
    let codecs = [
        #[cfg(feature = "cbor")]
        Codec::Cbor,
        #[cfg(feature = "msgpack")]
        Codec::MsgPack,
        #[cfg(feature = "json")]
        Codec::Json,
    ];
    let codec = codecs[black_box(0) % codecs.len()];

    let mut authenticators: Vec<Box<dyn ClientAuthenticator>> = Vec::new();
    #[cfg(feature = "cryptosign")]
    authenticators.push(Box::new(
        wampproto::authenticators::cryptosign::CryptoSignAuthenticator::try_new(
            "device",
            "0000000000000000000000000000000000000000000000000000000000000000",
            HashMap::new(),
        )
        .unwrap(),
    ));
    #[cfg(feature = "wampcra")]
    authenticators.push(Box::new(wampproto::authenticators::wampcra::WAMPCRAAuthenticator::new(
        "device",
        "secret",
        HashMap::new(),
    )));
    #[cfg(not(any(feature = "cryptosign", feature = "wampcra")))]
    authenticators.push(Box::new(wampproto::authenticators::ticket::TicketAuthenticator::new(
        "device",
        "ticket",
        HashMap::new(),
    )));
    let authenticator = authenticators.swap_remove(black_box(0) % authenticators.len());

    let Ok(mut session) = Session::join(socket, "realm", codec, authenticator, Config::default()).await else {
        return;
    };
    let _ = session.subscribe("example.commands").await;
    let _ = session
        .publish("example.readings", vec![Value::Int(21)], HashMap::new())
        .await;
    let _ = black_box(
        session
            .call("example.echo", vec![Value::Str("hello".into())], HashMap::new())
            .await,
    );
    let _ = black_box(session.next_event().await);
    let _ = session.leave().await;
}

#[unsafe(no_mangle)]
extern "C" fn _start() -> ! {
    let mut future = pin!(run(Socket));
    let mut context = Context::from_waker(Waker::noop());
    while future.as_mut().poll(&mut context).is_pending() {}
    loop {
        core::hint::spin_loop();
    }
}
