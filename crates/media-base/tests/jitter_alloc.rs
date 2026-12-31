use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use media_base::engine::{AudioCodec, MediaEngine, RxFrameKind, RxMeta, RxTrack, TxConfig};
use media_base::jitter::{JitterBuffer, JitterConfig, Packet, Playout};
use media_base::FRAME_TS;

struct CountingAlloc;

static TRACKING: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);

std::thread_local! {
    static TRACK_THIS_THREAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// SAFETY: Allocation and deallocation use System with unchanged arguments.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACKING.load(Ordering::Relaxed)
            && TRACK_THIS_THREAD.try_with(|c| c.get()).unwrap_or(false)
        {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: GlobalAlloc requires a valid nonzero layout from the caller.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The caller returns a live System allocation with its original layout.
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

struct NoopCodec;

impl AudioCodec for NoopCodec {
    fn encode(&mut self, _pcm: &[f32], _out: &mut [u8]) -> Option<usize> {
        None
    }
    fn open_decoder(&mut self, _id: u32) {}
    fn close_decoder(&mut self, _id: u32) {}
    fn reset_decoder(&mut self, _id: u32) {}
    fn decode(&mut self, _id: u32, _packet: Option<&[u8]>, out: &mut [f32]) -> bool {
        out.fill(0.0);
        true
    }
    fn decode_fec(&mut self, _id: u32, _next: &[u8], out: &mut [f32]) -> bool {
        out.fill(0.0);
        true
    }
    fn set_bitrate(&mut self, _bps: i32) {}
    fn set_loss_hint(&mut self, _pct: u8) {}
    fn set_dtx(&mut self, _dtx: bool) {}
}

fn build_rtp_with_csrc_ext(pt: u8, seq: u16, ts: u32, ssrc: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    // V=2, X=1, CC=2
    out.push(0x92);
    out.push(pt);
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&ts.to_be_bytes());
    out.extend_from_slice(&ssrc.to_be_bytes());
    out.extend_from_slice(&0x1111_2222u32.to_be_bytes());
    out.extend_from_slice(&0x3333_4444u32.to_be_bytes());
    // RFC 8285 one-byte extension: id=1 (1 byte), id=3 (2 bytes), pad=0.
    out.extend_from_slice(&0xBEDEu16.to_be_bytes());
    out.extend_from_slice(&2u16.to_be_bytes());
    out.extend_from_slice(&[0x10, 0x80, 0x31, 0xaa, 0xbb, 0x00, 0x00, 0x00]);
    out.extend_from_slice(payload);
    out
}

#[test]
fn ingest_rtp_with_csrcs_and_extensions_does_not_allocate() {
    let mut engine = MediaEngine::new(NoopCodec, TxConfig::default());
    let plain_meta = RxMeta {
        receiver_id: 1,
        participant_id: 1,
        track_id: 1,
        generation: 1,
        is_rtx: false,
        is_red: false,
        session_key: "",
    };
    let red_meta = RxMeta {
        is_red: true,
        ..plain_meta
    };
    let rtx_meta = RxMeta {
        is_rtx: true,
        ..plain_meta
    };
    let opus = [0x68u8; 40];
    // Warm up track creation and buffers before measuring.
    for seq in 0..4u16 {
        let pkt = build_rtp_with_csrc_ext(111, seq, u32::from(seq) * 960, 7, &opus);
        engine.ingest_rtp(
            &pkt,
            plain_meta,
            1,
            true,
            Some(20),
            u64::from(seq) * 20,
            u64::from(seq) * 20,
            None,
            |_| false,
        );
    }

    let plain_pkt = build_rtp_with_csrc_ext(111, 4, 4 * 960, 7, &opus);
    let mut red_body = vec![
        0x80 | 111,
        (960 >> 6) as u8,
        ((960 & 0x3f) as u8) << 2,
        40,
        111,
    ];
    red_body.extend_from_slice(&opus);
    red_body.extend_from_slice(&opus);
    let red_pkt = build_rtp_with_csrc_ext(63, 5, 5 * 960, 7, &red_body);
    let mut rtx_body = 6u16.to_be_bytes().to_vec();
    rtx_body.extend_from_slice(&opus);
    let rtx_pkt = build_rtp_with_csrc_ext(97, 100, 6 * 960, 7, &rtx_body);

    let allocs = measure_allocs(|| {
        engine.ingest_rtp(
            &plain_pkt,
            plain_meta,
            1,
            true,
            Some(20),
            80,
            80,
            None,
            |_| false,
        );
        engine.ingest_rtp(
            &red_pkt,
            red_meta,
            1,
            true,
            Some(20),
            100,
            100,
            None,
            |_| false,
        );
        engine.ingest_rtp(
            &rtx_pkt,
            rtx_meta,
            1,
            true,
            Some(20),
            120,
            120,
            Some(7),
            |_| false,
        );
    });
    assert_eq!(
        allocs, 0,
        "steady-state ingest_rtp with CSRCs and extensions allocated {allocs} times"
    );
}

#[test]
fn steady_state_audio_levels_do_not_allocate() {
    let mut engine = MediaEngine::new(
        NoopCodec,
        TxConfig {
            ssrc: 0x1234,
            publish: true,
            ..TxConfig::default()
        },
    );
    engine.set_audio_level_interval_ms(100);
    let meta = RxMeta {
        receiver_id: 1,
        participant_id: 1,
        track_id: 1,
        generation: 1,
        is_rtx: false,
        is_red: false,
        session_key: "",
    };
    let opus = [0x68u8; 40];
    let pcm = [0.25f32; 960];
    let mut out_pcm = [0.0f32; 960];
    let mut levels = Vec::with_capacity(media_base::engine::MAX_AUDIO_LEVEL_ENTRIES);

    // Warm up track creation and level tracker state.
    for seq in 0..5u16 {
        let pkt = build_rtp_with_csrc_ext(111, seq, u32::from(seq) * 960, 7, &opus);
        engine.ingest_rtp(
            &pkt,
            meta,
            1,
            false,
            None,
            u64::from(seq) * 20,
            u64::from(seq) * 20,
            None,
            |_| false,
        );
        let _ = engine.render_frame(u64::from(seq) * 20, &mut out_pcm, |_| false);
        engine.encode_frame(&pcm, false, None, u64::from(seq) * 20, |_| true);
    }
    let _ = engine.poll_audio_levels(100, &mut levels);

    let pkt = build_rtp_with_csrc_ext(111, 5, 5 * 960, 7, &opus);
    let allocs = measure_allocs(|| {
        engine.ingest_rtp(&pkt, meta, 1, false, None, 120, 120, None, |_| false);
        let _ = engine.render_frame(120, &mut out_pcm, |_| false);
        engine.encode_frame(&pcm, false, None, 120, |_| true);
        let _ = engine.poll_audio_levels(200, &mut levels);
    });
    assert_eq!(
        allocs, 0,
        "steady-state audio levels allocated {allocs} times"
    );
}

#[test]
fn steady_state_var_jitter_push_and_render_do_not_allocate() {
    let mut engine = MediaEngine::new(NoopCodec, TxConfig::default());
    let meta = RxMeta {
        receiver_id: 1,
        participant_id: 1,
        track_id: 1,
        generation: 1,
        is_rtx: false,
        is_red: false,
        session_key: "",
    };
    let opus_40ms = [0x70u8; 40];
    let mut out_pcm = [0.0f32; 960];

    // Warm up at steady state (two 20 ms renders per 40 ms packet) so the lazy pool holds
    // the working-set payload buffers.
    for seq in 0..4u16 {
        let pkt = build_rtp_with_csrc_ext(111, seq, u32::from(seq) * 1920, 9, &opus_40ms);
        engine.ingest_rtp(
            &pkt,
            meta,
            1,
            false,
            None,
            u64::from(seq) * 40,
            u64::from(seq) * 40,
            None,
            |_| false,
        );
        let _ = engine.render_frame(u64::from(seq) * 40, &mut out_pcm, |_| false);
        let _ = engine.render_frame(u64::from(seq) * 40 + 20, &mut out_pcm, |_| false);
    }
    assert!(engine.rx_tracks[&9].var_jitter.is_some());

    let pkt = build_rtp_with_csrc_ext(111, 4, 4 * 1920, 9, &opus_40ms);
    let allocs = measure_allocs(|| {
        engine.ingest_rtp(&pkt, meta, 1, false, None, 160, 160, None, |_| false);
        let _ = engine.render_frame(160, &mut out_pcm, |_| false);
        let _ = engine.render_frame(180, &mut out_pcm, |_| false);
    });
    assert_eq!(
        allocs, 0,
        "steady-state VarJitter push/render allocated {allocs} times"
    );
}
