use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use media_base::engine::{RxFrameKind, RxTrack};
use media_base::jitter::{JitterBuffer, JitterConfig, Packet, Playout};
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
fn steady_state_push_and_pop_do_not_allocate() {
    let mut jb = JitterBuffer::new(JitterConfig {
        max_packets: 64,
        ..JitterConfig::default()
    });
    // Warm up delay histograms, reorder optimizer, and internal Vec buffer.
    let mut now = 0u64;
    for i in 0..40u64 {
        let jitter = if i % 7 == 0 { 25 } else { (i % 3) * 5 };
        jb.push(pkt(i, i), now + jitter);
        let _ = jb.pop(now);
        now += 20;
    }
    // Pre-allocate packets outside the measured region (including a reordered pair).
    let p1 = pkt(41, 41);
    let p0 = pkt(40, 40);
    let p2 = pkt(42, 42);
    let p3 = pkt(43, 43);

    let allocs = measure_allocs(|| {
        jb.push(p1, now + 20);
        jb.push(p0, now + 25);
        jb.push(p2, now + 40);
        let _ = jb.pop(now);
        jb.push(p3, now + 60);
        let _ = jb.pop(now + 20);
    });
    assert_eq!(allocs, 0, "steady-state push/pop allocated {allocs} times");

    let lookahead = pkt(45, 45);
    let allocs = measure_allocs(|| {
        jb.push(lookahead, now + 100);
        for i in 2..12 {
            if let Playout::Lost {
                next: Some((p, _)), ..
            } = jb.pop(now + i * 20)
            {
                assert_eq!(p.ext_seq, 45);
                return;
            }
        }
        panic!("missing loss with repair data");
    });
    assert_eq!(allocs, 0, "FEC lookahead allocated");

    let mut track = RxTrack::new(1, 2, 3, 1, 0);
    let allocs = measure_allocs(|| {
        for seq in 0..100u16 {
            for kind in [RxFrameKind::Primary, RxFrameKind::Retransmit] {
                track.push_frame(
                    seq,
                    u32::from(seq) * 960,
                    &[0x68; 80],
                    960,
                    u64::from(seq) * 20,
                    kind,
                );
            }
        }
        let _ = track.jitter.pop(2_000);
    });
    assert_eq!(allocs, 0, "burst and duplicate handling allocated");
}
