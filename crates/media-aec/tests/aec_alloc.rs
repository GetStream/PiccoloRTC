use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use media_aec::{EchoCanceller, FRAME_SAMPLES};

struct CountingAlloc;

static TRACKING: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

std::thread_local! {
    static TRACK_THIS_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// SAFETY: All allocation requests are forwarded unchanged to System.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACKING.load(Ordering::Relaxed)
            && TRACK_THIS_THREAD.try_with(|c| c.get()).unwrap_or(false)
        {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: The caller supplies a valid allocation layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The caller returns a System allocation with its original layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn measure_allocs<F: FnOnce()>(f: F) -> usize {
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(true));
    TRACKING.store(true, Ordering::SeqCst);
    f();
    TRACKING.store(false, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(false));
    ALLOC_COUNT.load(Ordering::SeqCst)
}

#[test]
fn steady_state_aec_does_not_allocate() {
    let mut aec = EchoCanceller::new();
    aec.set_stream_delay_ms(40);
    let render = [0.1f32; FRAME_SAMPLES];
    let mut capture = [0.05f32; FRAME_SAMPLES];

    for _ in 0..5 {
        aec.analyze_render_20ms(&render);
        aec.process_capture_20ms(&mut capture);
    }

    let allocs = measure_allocs(|| {
        for _ in 0..100 {
            aec.analyze_render_20ms(&render);
            aec.process_capture_20ms(&mut capture);
        }
    });
    assert_eq!(allocs, 0, "steady-state AEC3 allocated {allocs} times");
}
