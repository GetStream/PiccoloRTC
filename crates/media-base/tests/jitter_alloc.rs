use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use media_base::jitter::{JitterBuffer, JitterConfig, Packet};
use media_base::FRAME_TS;

struct CountingAlloc;

static TRACKING: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

std::thread_local! {
    static TRACK_THIS_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACKING.load(Ordering::Relaxed)
            && TRACK_THIS_THREAD.try_with(|c| c.get()).unwrap_or(false)
        {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn pkt(seq: u64, ts_idx: u64) -> Packet {
    Packet {
        ext_seq: seq,
        timestamp: ts_idx * FRAME_TS,
        payload: vec![1, 2, 3, 4],
        dtx: false,
    }
}

#[test]
fn steady_state_pop_does_not_allocate() {
    let mut jb = JitterBuffer::new(JitterConfig {
        max_packets: 64,
        ..JitterConfig::default()
    });
    // Pre-fill transit_window past 15 entries so jitter_p95_ms() runs on every pop().
    let mut now = 0u64;
    for i in 0..30u64 {
        jb.push(pkt(i, i), now + (i % 3) * 5);
        let _ = jb.pop(now);
        now += 20;
    }
    // Warm up buffer with a pre-built packet so pop() returns Frame without allocating.
    let next = pkt(30, 30);
    jb.push(next, now);
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(true));
    TRACKING.store(true, Ordering::SeqCst);
    let _ = jb.pop(now);
    TRACKING.store(false, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(false));
    assert_eq!(ALLOC_COUNT.load(Ordering::SeqCst), 0);
}
