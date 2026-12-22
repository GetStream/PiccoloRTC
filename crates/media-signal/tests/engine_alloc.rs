use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use media_signal::engine::{EngineCommand, EngineConfig, SignalEngine, TransportMode};
use media_signal::proto::{Attached, SfuEvent};
use media_signal::wire::write_varint_frame_into;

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

#[test]
fn tcp_send_flow_allocates_once() {
    let cfg = EngineConfig {
        url: "sfu-a.example:4433".into(),
        call_cid: "default:r11".into(),
        transport_mode: TransportMode::Tcp,
        ..Default::default()
    };
    let mut eng = SignalEngine::new(cfg).unwrap();
    eng.join(Some(b"tok".to_vec()), 0).unwrap();
    let link_id = match eng.drain_commands().remove(0) {
        EngineCommand::Dial { link_id, .. } => link_id,
        other => panic!("expected Dial, got {other:?}"),
    };
    eng.on_link_connected(link_id, 10);
    let mut raw = Vec::new();
    SfuEvent::Attached(Attached {
        session_id: "s-r11".into(),
        self_participant_id: 1,
        epoch: 1,
        ..Default::default()
    })
    .encode_frame_into(&mut raw)
    .unwrap();
    let mut framed = Vec::new();
    write_varint_frame_into(&raw, &mut framed).unwrap();
    eng.on_link_stream_bytes(link_id, &framed, 20);
    let _ = eng.drain_commands();

    let pkt = [0x80u8; 160];
    // Warm up the command queue capacity once so push_back doesn't grow VecDeque.
    assert!(eng.send_rtp(&pkt));
    let _ = eng.drain_commands();

    ALLOC_COUNT.store(0, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(true));
    TRACKING.store(true, Ordering::SeqCst);
    let ok = eng.send_rtp(&pkt);
    TRACKING.store(false, Ordering::SeqCst);
    TRACK_THIS_THREAD.with(|c| c.set(false));

    assert!(ok);
    assert_eq!(ALLOC_COUNT.load(Ordering::SeqCst), 1);

    let cmds = eng.drain_commands();
    assert_eq!(cmds.len(), 1);
    let EngineCommand::SendStream { bytes, .. } = &cmds[0] else {
        panic!("expected SendStream");
    };
    // LEB128(161) = [0xa1, 0x01], FLOW_RTP = 0x00, payload = 160 bytes.
    assert_eq!(bytes.len(), 163);
    assert_eq!(&bytes[..3], &[0xa1, 0x01, 0x00]);
    assert_eq!(&bytes[3..], &pkt);
}
