//! One keep-alive request, isolated because the allocator counts every thread.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wasmkeep_runtime::{Runtime, RuntimeConfig};
use wasmkeep_server::{ActorConfig, ActorService};

#[path = "support/guests.rs"]
mod guests;

#[global_allocator]
static ALLOCATOR: Counting = Counting;
struct Counting;
static CALLS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);
static REALLOCS: AtomicUsize = AtomicUsize::new(0);

fn count(size: usize) {
    CALLS.fetch_add(1, Relaxed);
    BYTES.fetch_add(size, Relaxed);
}

// SAFETY: All operations delegate to System with the original arguments.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        // SAFETY: The caller supplied a valid allocation layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        // SAFETY: The same layout is passed through unchanged.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        REALLOCS.fetch_add(1, Relaxed);
        count(size);
        // SAFETY: System owns the original allocation with this layout.
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: System owns the allocation with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

async fn get(stream: &mut TcpStream) {
    stream
        .write_all(b"GET /actor/counter/warm HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .unwrap();
    let mut buf = [0; 4096];
    let mut used = 0;
    while !buf[..used].ends_with(b"0\r\n\r\n") {
        let n = stream.read(&mut buf[used..]).await.unwrap();
        assert!(n > 0);
        used += n;
    }
    assert!(buf.starts_with(b"HTTP/1.1 200 "));
    assert!(buf[..used].ends_with(b"2\r\n0\n\r\n0\r\n\r\n"));
}

#[tokio::test]
async fn resident_get() {
    let wasm = guests::build_guest("../../examples/counter", "counter");
    let runtime = Runtime::new(&RuntimeConfig {
        measure_fuel: false,
        max_instances: 64,
        ..Default::default()
    })
    .unwrap();
    let component = guests::compile(&runtime, &wasm);
    let data = tempfile::tempdir().unwrap();
    let service = ActorService::new(
        runtime,
        ActorConfig::new(data.path()),
        vec![("counter".into(), component, wasm)],
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(wasmkeep_server::serve(
        listener,
        service.clone(),
        std::future::pending(),
    ));
    let mut stream = TcpStream::connect(addr).await.unwrap();
    for _ in 0..8 {
        get(&mut stream).await;
    }
    assert_eq!(service.resident(), 1);
    REALLOCS.store(0, Relaxed);
    CALLS.store(0, Relaxed);
    BYTES.store(0, Relaxed);
    get(&mut stream).await;
    let calls = CALLS.load(Relaxed);
    let bytes = BYTES.load(Relaxed);
    let reallocs = REALLOCS.load(Relaxed);
    server.abort();
    eprintln!(
        "resident GET {calls} allocations including {reallocs} reallocations, {bytes} requested bytes"
    );
    // Leave room for small layout changes, but not another large future.
    assert!(calls <= 116, "{calls} allocation calls");
    assert!(bytes <= 51_000, "{bytes} bytes requested");
}
