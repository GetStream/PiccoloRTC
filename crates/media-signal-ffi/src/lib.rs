//! C ABI v2 thin `#![no_std]` shim over [`media_signal::engine::SignalEngine`]
//! (header: `include/qa_signal.h`).
//!
//! **Threading:** a handle is not thread-safe. Call every function for one
//! handle from a single serial context (e.g. one DispatchQueue).
//!
//! **Errors/panics:** the `bare` (shipping iOS) build is `#![no_std]` and
//! aborts on panic (`panic = "abort"` in `[profile.size]`).
#![cfg_attr(feature = "bare", no_std)]
#![allow(clippy::missing_safety_doc)]
extern crate alloc;

mod json;
mod media;
mod media_core;

pub use media_core::*;

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::string::String;
use alloc::vec::Vec;
use core::ffi::{c_char, CStr};

use media_protocol::framing::{AudioHealthStats, TrackRxStats};
use media_signal::engine::{
    EngineCommand, EngineConfig, EngineEvent, InboundDatagram, SignalEngine, TransportKind,
    TransportMode,
};
use media_signal::policy::{validate_publish_tracks, validate_subscriptions};
use media_signal::proto::{
    encode_custom_event_payload_into, CloseCode, CodecId, Encoding, Layer, Track,
    TrackSubscription, TrackType,
};
use media_signal::SignalError;

#[cfg(feature = "bare")]
mod bare {
    use core::alloc::{GlobalAlloc, Layout};
    extern "C" {
        fn malloc(n: usize) -> *mut u8;
        fn free(p: *mut u8);
        fn aligned_alloc(a: usize, n: usize) -> *mut u8;
        fn abort() -> !;
    }
    struct Malloc;
    unsafe impl GlobalAlloc for Malloc {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            if l.align() <= 16 {
                unsafe { malloc(l.size()) }
            } else {
                unsafe { aligned_alloc(l.align(), l.size().next_multiple_of(l.align())) }
            }
        }
        unsafe fn dealloc(&self, p: *mut u8, _: Layout) {
            unsafe { free(p) }
        }
    }
    #[global_allocator]
    static A: Malloc = Malloc;
    #[panic_handler]
    fn panic(_: &core::panic::PanicInfo) -> ! {
        unsafe { abort() }
    }
    #[no_mangle]
    extern "C" fn rust_eh_personality() {}
}

pub const QA_SIGNAL_ABI_VERSION: u32 = 2;
pub const QA_SIGNAL_OK: i32 = 0;

pub const QA_SIGNAL_CMD_NONE: i32 = 0;
pub const QA_SIGNAL_CMD_DIAL: i32 = 1;
pub const QA_SIGNAL_CMD_SEND_STREAM: i32 = 2;
pub const QA_SIGNAL_CMD_SEND_DATAGRAM: i32 = 3;
pub const QA_SIGNAL_CMD_CLOSE_LINK: i32 = 4;
pub const QA_SIGNAL_CMD_REQUEST_TOKEN: i32 = 5;
pub const QA_SIGNAL_CMD_SEND_UNI_STREAM: i32 = 8;
pub const QA_SIGNAL_CMD_CUSTOM_EVENT: i32 = 9;

pub const QA_SIGNAL_DG_NONE: i32 = 0;
pub const QA_SIGNAL_DG_RTP: i32 = 1;
pub const QA_SIGNAL_DG_RTCP: i32 = 2;
pub const QA_SIGNAL_DG_STATS: i32 = 3;
pub const QA_SIGNAL_DG_CUSTOM_EVENT: i32 = 4;

#[repr(C)]
pub struct QASignalConfig {
    pub struct_size: u32,
    pub transport_mode: u32,
    pub include_metadata: bool,
    pub e2ee: bool,
    pub allow_cross_host_migrate: bool,
    pub has_token_provider: bool,
    pub wants_state_snapshots: bool,
    pub wants_state_deltas: bool,
    pub _pad: [u8; 2],
    pub reconnect_backoff_ms: u32,
    pub max_backoff_ms: u32,
    pub max_retries: u32,
    pub attach_timeout_ms: u32,
    pub token_timeout_ms: u32,
    pub _pad2: u32,
    pub codecs: *const u32,
    pub codecs_len: usize,
}

#[repr(C)]
pub struct QASignalTrackSpec {
    pub track_id: u32,
    pub track_type: u32,
    pub muted: bool,
    pub paused: bool,
    pub _pad: [u8; 2],
    pub codec: u32,
    pub payload_type: u32,
    pub rtx_payload_type: u32,
    pub red_payload_type: u32,
    pub clock_rate: u32,
    pub channels: u32,
    pub dtx: bool,
    pub _pad2: [u8; 3],
    pub ssrc: u32,
    pub rtx_ssrc: u32,
    pub fmtp: *const c_char,
    pub rid: *const c_char,
}

#[repr(C)]
pub struct QASignalSubscription {
    pub participant_id: u32,
    pub track_id: u32,
    pub track_type: u32,
    pub width: u32,
    pub height: u32,
    pub max_fps: u32,
    pub session_id: *const c_char,
    pub rid: *const c_char,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct QASignalTrackRoute {
    pub participant_id: u32,
    pub track_id: u32,
    pub receiver_id: u32,
    pub layer_index: u32,
    pub track_type: u32,
    pub codec: u32,
    pub payload_type: u8,
    pub is_rtx: bool,
    pub is_red: bool,
    pub _pad: u8,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct QASignalTrackRxStats {
    pub track_id: u32,
    pub source_epoch: u32,
    pub played_ms: u32,
    pub concealed_ms: u32,
    pub underruns: u32,
    pub buffer_ms: u32,
    pub packets_lost: u32,
    pub packets_recovered: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct QASignalAudioHealthStats {
    pub max_glitch_ms: u32,
    pub uplink_drops: u32,
}

#[repr(C)]
pub struct QASignalCommand {
    pub kind: i32,
    pub link_id: u32,
    pub req_id: u64,
    pub transport: u32,
    pub _pad: u32,
    pub data: *const u8,
    pub len: usize,
}

#[repr(C)]
pub struct QASignalDatagramResult {
    pub kind: i32,
    pub link_id: u32,
    pub generation: u32,
    pub ssrc: u32,
    pub payload_type: u8,
    pub has_route: bool,
    pub _pad: [u8; 2],
    pub route: QASignalTrackRoute,
    pub payload: *const u8,
    pub payload_len: usize,
}

const MAX_PENDING_EVENTS: usize = 1024;

enum FfiCmd {
    Engine(EngineCommand),
    CustomEvent(Vec<u8>),
}

pub struct QASignal {
    cfg_template: EngineConfig,
    eng: Option<SignalEngine>,
    last_tracks: Vec<Track>,
    pending_subs: Option<Vec<TrackSubscription>>,
    /// Last path reported before `qa_signal_join`: (online, network, addresses).
    pending_path: Option<(bool, String, Option<String>)>,
    cmd_queue: VecDeque<FfiCmd>,
    event_queue: VecDeque<String>,
    last_cmd_buf: Vec<u8>,
}

impl QASignal {
    fn from_template(cfg_template: EngineConfig) -> *mut QASignal {
        if cfg_template.e2ee {
            return core::ptr::null_mut();
        }
        Box::into_raw(Box::new(QASignal {
            cfg_template,
            eng: None,
            last_tracks: Vec::new(),
            pending_subs: None,
            pending_path: None,
            cmd_queue: VecDeque::new(),
            event_queue: VecDeque::new(),
            last_cmd_buf: Vec::new(),
        }))
    }

    fn push_event(&mut self, formatted: String) {
        if self.event_queue.len() >= MAX_PENDING_EVENTS {
            self.event_queue.pop_front();
        }
        self.event_queue.push_back(formatted);
    }

    fn push_cmd(&mut self, cmd: FfiCmd) {
        if self.cmd_queue.len() >= MAX_PENDING_EVENTS {
            self.cmd_queue.pop_front();
        }
        self.cmd_queue.push_back(cmd);
    }

    fn sync_queues(&mut self) {
        let Some(eng) = self.eng.as_mut() else {
            return;
        };
        let mut drained = Vec::new();
        for cmd in eng.drain_commands_iter() {
            drained.push(cmd);
        }
        let mut pending_events = Vec::new();
        let mut pending_custom = Vec::new();
        for ev in eng.drain_events_iter() {
            match ev {
                EngineEvent::Attached(info) => pending_events.push(json::format_attached(&info)),
                EngineEvent::CallState { snapshot, delta } => {
                    let had_snapshot = snapshot.is_some();
                    if let Some(s) = snapshot {
                        pending_events.push(json::format_snapshot(&s, "state_snapshot"));
                    }
                    if let Some(d) = delta {
                        if !(d.is_snapshot && had_snapshot) {
                            pending_events.push(json::format_state_delta(&d));
                        }
                    }
                }
                EngineEvent::SessionUpdate(dir) => {
                    pending_events.push(json::format_session_update(&dir))
                }
                EngineEvent::CustomEvent(ev) => {
                    let mut raw = Vec::with_capacity(1 + ev.name.len() + ev.data.len());
                    if encode_custom_event_payload_into(&ev.name, &ev.data, true, &mut raw).is_ok()
                    {
                        pending_custom.push(raw);
                    }
                }
                EngineEvent::ConnectionState { from, to } => {
                    pending_events.push(json::format_state_changed(from.as_str(), to.as_str()));
                }
                EngineEvent::Closed(code) => pending_events.push(json::format_closed(code)),
                EngineEvent::Error { code, message } => {
                    pending_events.push(json::format_error(code, &message));
                }
            }
        }
        for cmd in drained {
            self.push_cmd(FfiCmd::Engine(cmd));
        }
        for raw in pending_custom {
            self.push_cmd(FfiCmd::CustomEvent(raw));
        }
        for formatted in pending_events {
            self.push_event(formatted);
        }
    }
}

fn transport_kind_to_u32(t: TransportKind) -> u32 {
    match t {
        TransportKind::Quic => 1,
        TransportKind::Tcp => 2,
        TransportKind::Ws => 3,
    }
}

unsafe fn opt_cstr<'a>(p: *const c_char) -> Option<&'a str> {
    if p.is_null() {
        return None;
    }
    unsafe { CStr::from_ptr(p) }.to_str().ok()
}

unsafe fn opt_slice<'a, T>(p: *const T, len: usize) -> Option<&'a [T]> {
    if len == 0 {
        return Some(&[]);
    }
    if p.is_null() || !p.is_aligned() {
        return None;
    }
    if len
        .checked_mul(core::mem::size_of::<T>())
        .is_none_or(|b| b > isize::MAX as usize)
    {
        return None;
    }
    Some(unsafe { core::slice::from_raw_parts(p, len) })
}

fn ranges_overlap(a: *const u8, a_len: usize, b: *const u8, b_len: usize) -> bool {
    if a_len == 0 || b_len == 0 {
        return false;
    }
    let a_start = a.addr();
    let b_start = b.addr();
    let Some(a_end) = a_start.checked_add(a_len) else {
        return true;
    };
    let Some(b_end) = b_start.checked_add(b_len) else {
        return true;
    };
    a_start < b_end && b_start < a_end
}

fn write_str_out(s: &str, buf: *mut c_char, cap: usize) -> usize {
    let bytes = s.as_bytes();
    if !buf.is_null() && bytes.len() < cap {
        unsafe {
            core::ptr::copy_nonoverlapping(bytes.as_ptr(), buf as *mut u8, bytes.len());
            *buf.add(bytes.len()) = 0;
        }
    }
    bytes.len()
}

fn to_rx_stats(s: &QASignalTrackRxStats) -> TrackRxStats {
    TrackRxStats {
        track_id: s.track_id,
        source_epoch: s.source_epoch,
        played_ms: s.played_ms,
        concealed_ms: s.concealed_ms,
        underruns: s.underruns,
        buffer_ms: s.buffer_ms,
        packets_lost: s.packets_lost,
        packets_recovered: s.packets_recovered,
    }
}

#[no_mangle]
pub extern "C" fn qa_signal_abi_version() -> u32 {
    QA_SIGNAL_ABI_VERSION
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_new(cfg: *const QASignalConfig) -> *mut QASignal {
    if cfg.is_null() || !cfg.is_aligned() {
        return core::ptr::null_mut();
    }
    // Read struct_size before forming a shared reference so an undersized struct never triggers UB.
    let struct_size = unsafe { cfg.cast::<u32>().read() } as usize;
    if struct_size != core::mem::size_of::<QASignalConfig>() {
        return core::ptr::null_mut();
    }
    let c = unsafe { &*cfg };
    if c.e2ee {
        return core::ptr::null_mut();
    }
    let mode = match c.transport_mode {
        0 => TransportMode::Auto,
        1 => TransportMode::Quic,
        2 => TransportMode::Tcp,
        3 => TransportMode::Ws,
        _ => return core::ptr::null_mut(),
    };
    let mut codecs = Vec::new();
    if c.codecs_len > 0 {
        let Some(raw) = (unsafe { opt_slice(c.codecs, c.codecs_len) }) else {
            return core::ptr::null_mut();
        };
        if raw.len() > 32 {
            return core::ptr::null_mut();
        }
        codecs = raw.iter().map(|&v| CodecId::from_u32(v)).collect();
    }
    QASignal::from_template(EngineConfig {
        transport_mode: mode,
        include_metadata: c.include_metadata,
        e2ee: false,
        allow_cross_host_migrate: c.allow_cross_host_migrate,
        has_token_provider: c.has_token_provider,
        wants_state_snapshots: c.wants_state_snapshots,
        wants_state_deltas: c.wants_state_deltas,
        reconnect_backoff_ms: c.reconnect_backoff_ms as u64,
        max_backoff_ms: c.max_backoff_ms as u64,
        max_retries: c.max_retries,
        attach_timeout_ms: c.attach_timeout_ms as u64,
        token_timeout_ms: c.token_timeout_ms as u64,
        handover_overlap_ms: 200,
        codecs,
        ..EngineConfig::default()
    })
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_free(h: *mut QASignal) {
    if !h.is_null() {
        drop(unsafe { Box::from_raw(h) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_join(
    h: *mut QASignal,
    url: *const c_char,
    call_cid: *const c_char,
    token: *const u8,
    token_len: usize,
    unified_session_id: *const c_char,
    now_ms: u64,
) -> i32 {
    let (Some(h), Some(url), Some(cid)) =
        (unsafe { h.as_mut() }, unsafe { opt_cstr(url) }, unsafe {
            opt_cstr(call_cid)
        })
    else {
        return -1;
    };
    if url.is_empty() || cid.is_empty() {
        return -1;
    }
    let Some(tok) = (unsafe { opt_slice(token, token_len) }) else {
        return -1;
    };
    if h.eng.is_some() {
        return -2;
    }
    let usid = unsafe { opt_cstr(unified_session_id) }.unwrap_or("");
    let fnv = |bytes: &[u8]| -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| {
            (h ^ b as u64).wrapping_mul(0x0100_0000_01b3)
        })
    };
    let mut cfg = h.cfg_template.clone();
    cfg.url = String::from(url);
    cfg.call_cid = String::from(cid);
    cfg.unified_session_id = String::from(usid);
    cfg.jitter_seed =
        (fnv(url.as_bytes()) ^ fnv(cid.as_bytes()) ^ fnv(tok) ^ now_ms.rotate_left(17)).max(1);
    let mut eng = match SignalEngine::new(cfg) {
        Ok(e) => e,
        Err(_) => return -1,
    };
    if !h.last_tracks.is_empty() && eng.publish(h.last_tracks.clone()).is_err() {
        return -3;
    }
    if let Some(subs) = h.pending_subs.take() {
        if eng.subscribe(subs).is_err() {
            return -4;
        }
    }
    if let Some((online, network, addresses)) = h.pending_path.take() {
        eng.network_path(online, &network, addresses.as_deref(), now_ms);
    }
    let init_tok = if tok.is_empty() {
        None
    } else {
        Some(tok.to_vec())
    };
    if eng.join(init_tok, now_ms).is_err() {
        return -5;
    }
    h.eng = Some(eng);
    h.sync_queues();
    0
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_supply_token(
    h: *mut QASignal,
    req_id: u64,
    token: *const u8,
    token_len: usize,
    now_ms: u64,
) -> bool {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return false;
    };
    let Some(tok) = (unsafe { opt_slice(token, token_len) }) else {
        return false;
    };
    let Some(eng) = h.eng.as_mut() else {
        return false;
    };
    let ok = eng.supply_token(req_id, tok.to_vec(), now_ms);
    h.sync_queues();
    ok
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_fail_token(h: *mut QASignal, req_id: u64, now_ms: u64) -> bool {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return false;
    };
    let Some(eng) = h.eng.as_mut() else {
        return false;
    };
    let ok = eng.fail_token(req_id, now_ms);
    h.sync_queues();
    ok
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_network_changed(h: *mut QASignal, now_ms: u64) {
    if let Some(h) = unsafe { h.as_mut() } {
        if let Some(eng) = h.eng.as_mut() {
            eng.network_changed(now_ms);
            h.sync_queues();
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_network_path(
    h: *mut QASignal,
    online: bool,
    network: *const c_char,
    addresses: *const c_char,
    now_ms: u64,
) {
    // SAFETY: per the header, `h` is a live handle used from one serial context, and both
    // strings are null or NUL-terminated and valid for this call.
    let (h, network, addresses) = unsafe { (h.as_mut(), opt_cstr(network), opt_cstr(addresses)) };
    let Some(h) = h else {
        return;
    };
    let network = network.unwrap_or("");
    if let Some(eng) = h.eng.as_mut() {
        eng.network_path(online, network, addresses, now_ms);
        h.sync_queues();
    } else {
        h.pending_path = Some((online, String::from(network), addresses.map(String::from)));
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_on_link_viability(
    h: *mut QASignal,
    link_id: u32,
    viable: bool,
    now_ms: u64,
) {
    // SAFETY: per the header, `h` is null or a live handle used from one serial context.
    if let Some(eng) = unsafe { h.as_mut() }.and_then(|h| h.eng.as_mut()) {
        eng.on_link_viability(link_id, viable, now_ms);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_leave(h: *mut QASignal, _now_ms: u64) {
    if let Some(h) = unsafe { h.as_mut() } {
        if let Some(eng) = h.eng.as_mut() {
            eng.leave(None);
            h.sync_queues();
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_tick(h: *mut QASignal, now_ms: u64) {
    if let Some(h) = unsafe { h.as_mut() } {
        if let Some(eng) = h.eng.as_mut() {
            eng.poll_timers(now_ms);
            h.sync_queues();
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_publish(
    h: *mut QASignal,
    tracks: *const QASignalTrackSpec,
    count: usize,
    _now_ms: u64,
) -> i32 {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return -1;
    };
    let Some(specs) = (unsafe { opt_slice(tracks, count) }) else {
        return -1;
    };
    if specs.len() > 16 {
        return -2;
    }
    let mut out = Vec::with_capacity(specs.len());
    for s in specs {
        let fmtp = unsafe { opt_cstr(s.fmtp) }.unwrap_or("");
        let rid = unsafe { opt_cstr(s.rid) }.unwrap_or("");
        let encodings = if s.codec != 0 || s.payload_type != 0 {
            alloc::vec![Encoding {
                codec: CodecId::from_u32(s.codec),
                payload_type: s.payload_type,
                rtx_payload_type: s.rtx_payload_type,
                red_payload_type: s.red_payload_type,
                clock_rate: s.clock_rate,
                channels: s.channels,
                dtx: s.dtx,
                fmtp: String::from(fmtp),
            }]
        } else {
            Vec::new()
        };
        let layers = if s.ssrc != 0 || s.rtx_ssrc != 0 || !rid.is_empty() {
            alloc::vec![Layer {
                ssrc: s.ssrc,
                rtx_ssrc: s.rtx_ssrc,
                rid: String::from(rid),
                ..Default::default()
            }]
        } else {
            Vec::new()
        };
        out.push(Track {
            track_id: s.track_id,
            track_type: TrackType::from_u32(s.track_type),
            muted: s.muted,
            paused: s.paused,
            encodings,
            layers,
        });
    }
    if let Some(eng) = h.eng.as_mut() {
        if eng.publish(out.clone()).is_err() {
            return -2;
        }
        h.last_tracks = out;
        h.sync_queues();
    } else {
        if validate_publish_tracks(&out, "", "", &h.cfg_template.codecs).is_err() {
            return -2;
        }
        h.last_tracks = out;
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_subscribe(
    h: *mut QASignal,
    subs: *const QASignalSubscription,
    count: usize,
    _now_ms: u64,
) -> i32 {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return -1;
    };
    let Some(items) = (unsafe { opt_slice(subs, count) }) else {
        return -1;
    };
    if items.len() > 256 {
        return -2;
    }
    let mut out = Vec::with_capacity(items.len());
    for it in items {
        let session_id = unsafe { opt_cstr(it.session_id) }.unwrap_or("");
        let rid = unsafe { opt_cstr(it.rid) }.unwrap_or("");
        out.push(TrackSubscription {
            participant_id: it.participant_id,
            track_id: it.track_id,
            rid: String::from(rid),
            width: it.width,
            height: it.height,
            max_fps: it.max_fps,
            session_id: String::from(session_id),
            track_type: TrackType::from_u32(it.track_type),
        });
    }
    if let Some(eng) = h.eng.as_mut() {
        if eng.subscribe(out).is_err() {
            return -2;
        }
        h.sync_queues();
    } else {
        if validate_subscriptions(&out).is_err() {
            return -2;
        }
        h.pending_subs = Some(out);
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_set_muted(
    h: *mut QASignal,
    track_id: u32,
    muted: bool,
    _now_ms: u64,
) -> i32 {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return -1;
    };
    let mut updated = h.last_tracks.clone();
    let Some(track) = updated.iter_mut().find(|t| t.track_id == track_id) else {
        return -1;
    };
    track.muted = muted;
    if let Some(eng) = h.eng.as_mut() {
        if eng.publish(updated.clone()).is_err() {
            return -2;
        }
        h.last_tracks = updated;
        h.sync_queues();
    } else {
        h.last_tracks = updated;
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_state(h: *const QASignal) -> u32 {
    let Some(h) = (unsafe { h.as_ref() }) else {
        return 5;
    };
    h.eng.as_ref().map_or(0, |e| e.state() as u32)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_generation(h: *const QASignal) -> u32 {
    let Some(h) = (unsafe { h.as_ref() }) else {
        return 0;
    };
    h.eng.as_ref().map_or(0, SignalEngine::generation)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_active_transport(h: *const QASignal) -> u32 {
    let Some(h) = (unsafe { h.as_ref() }) else {
        return 0;
    };
    h.eng
        .as_ref()
        .and_then(SignalEngine::active_transport)
        .map_or(0, transport_kind_to_u32)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_active_link_id(h: *const QASignal) -> u32 {
    let Some(h) = (unsafe { h.as_ref() }) else {
        return 0;
    };
    h.eng
        .as_ref()
        .and_then(SignalEngine::active_media_link_id)
        .unwrap_or(0)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_capable(h: *const QASignal) -> bool {
    let Some(h) = (unsafe { h.as_ref() }) else {
        return false;
    };
    h.eng.as_ref().is_some_and(SignalEngine::media_capable)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_active_url(
    h: *const QASignal,
    buf: *mut c_char,
    cap: usize,
) -> usize {
    let Some(h) = (unsafe { h.as_ref() }) else {
        return 0;
    };
    let Some(eng) = h.eng.as_ref() else {
        return 0;
    };
    write_str_out(eng.active_url(), buf, cap)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_resolve_ssrc(
    h: *const QASignal,
    ssrc: u32,
    out: *mut QASignalTrackRoute,
) -> bool {
    if out.is_null() || !out.is_aligned() {
        return false;
    }
    let Some(h) = (unsafe { h.as_ref() }) else {
        return false;
    };
    let Some(eng) = h.eng.as_ref() else {
        return false;
    };
    let Some(route) = eng.resolve_ssrc(ssrc) else {
        return false;
    };
    unsafe {
        core::ptr::write(
            out,
            QASignalTrackRoute {
                participant_id: route.participant_id,
                track_id: route.track_id,
                receiver_id: route.receiver_id,
                layer_index: route.layer_index,
                track_type: 0,
                codec: 0,
                payload_type: 0,
                is_rtx: route.is_rtx,
                is_red: false,
                _pad: 0,
            },
        );
    }
    true
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_resolve_ssrc_media(
    h: *const QASignal,
    ssrc: u32,
    payload_type: u8,
    out: *mut QASignalTrackRoute,
) -> bool {
    if out.is_null() || !out.is_aligned() {
        return false;
    }
    let Some(h) = (unsafe { h.as_ref() }) else {
        return false;
    };
    let Some(eng) = h.eng.as_ref() else {
        return false;
    };
    let Some(r) = eng.resolve_ssrc_media(ssrc, payload_type) else {
        return false;
    };
    unsafe {
        core::ptr::write(
            out,
            QASignalTrackRoute {
                participant_id: r.participant_id,
                track_id: r.track_id,
                receiver_id: r.receiver_id,
                layer_index: r.layer_index,
                track_type: r.track_type.to_u32(),
                codec: r.codec.to_u32(),
                payload_type: r.payload_type,
                is_rtx: r.is_rtx,
                is_red: r.is_red,
                _pad: 0,
            },
        );
    }
    true
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_on_link_connected(h: *mut QASignal, link_id: u32, now_ms: u64) {
    if let Some(h) = unsafe { h.as_mut() } {
        if let Some(eng) = h.eng.as_mut() {
            eng.on_link_connected(link_id, now_ms);
            h.sync_queues();
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_on_link_failed(
    h: *mut QASignal,
    link_id: u32,
    close_code: u32,
    now_ms: u64,
) {
    if let Some(h) = unsafe { h.as_mut() } {
        if let Some(eng) = h.eng.as_mut() {
            eng.on_link_failed(link_id, CloseCode::from_u32(close_code), now_ms);
            h.sync_queues();
        }
    }
}

/// Hand `len` inbound bytes to the engine, then publish what it queued.
///
/// # Safety
/// `h` must be null or a live, unaliased handle; `data` must be null or cover `len` bytes.
unsafe fn feed(
    h: *mut QASignal,
    data: *const u8,
    len: usize,
    f: impl FnOnce(&mut SignalEngine, &[u8]),
) {
    // SAFETY: forwarded from the caller.
    let (Some(h), Some(bytes)) = (unsafe { h.as_mut() }, unsafe { opt_slice(data, len) }) else {
        return;
    };
    if let Some(eng) = h.eng.as_mut() {
        f(eng, bytes);
        h.sync_queues();
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_on_stream_bytes(
    h: *mut QASignal,
    link_id: u32,
    data: *const u8,
    len: usize,
    now_ms: u64,
) {
    // SAFETY: the caller guarantees `h` is live and unaliased, and `data` covers `len` bytes.
    unsafe {
        feed(h, data, len, |eng, bytes| {
            eng.on_link_stream_bytes(link_id, bytes, now_ms)
        })
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_on_ws_message(
    h: *mut QASignal,
    link_id: u32,
    data: *const u8,
    len: usize,
    now_ms: u64,
) {
    // SAFETY: the caller guarantees `h` is live and unaliased, and `data` covers `len` bytes.
    unsafe {
        feed(h, data, len, |eng, bytes| {
            eng.on_link_message(link_id, bytes, now_ms)
        })
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_on_uni_frame(
    h: *mut QASignal,
    link_id: u32,
    data: *const u8,
    len: usize,
    now_ms: u64,
) {
    // SAFETY: the caller guarantees `h` is live and unaliased, and `data` covers `len` bytes.
    unsafe {
        feed(h, data, len, |eng, bytes| {
            eng.on_link_uni_frame(link_id, bytes, now_ms)
        })
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_poll_tunneled_media(
    h: *mut QASignal,
    out_link_id: *mut u32,
    buf: *mut u8,
    cap: usize,
) -> usize {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return 0;
    };
    let Some(eng) = h.eng.as_mut() else {
        return 0;
    };
    let Some(len) = eng.peek_tunneled_datagram_len() else {
        return 0;
    };
    if buf.is_null() || cap < len {
        return len;
    }
    if !out_link_id.is_null()
        && (!out_link_id.is_aligned()
            || ranges_overlap(
                out_link_id.cast::<u8>(),
                core::mem::size_of::<u32>(),
                buf,
                len,
            ))
    {
        return 0;
    }
    let Some((link_id, pkt)) = eng.pop_tunneled_datagram() else {
        return 0;
    };
    if !out_link_id.is_null() {
        unsafe { core::ptr::write(out_link_id, link_id) };
    }
    unsafe {
        core::ptr::copy_nonoverlapping(pkt.as_ptr(), buf, pkt.len());
    }
    pkt.len()
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_classify_datagram(
    h: *mut QASignal,
    link_id: u32,
    dg: *const u8,
    len: usize,
    out: *mut QASignalDatagramResult,
) -> i32 {
    if out.is_null() || !out.is_aligned() {
        return QA_SIGNAL_DG_NONE;
    }
    let mut res = QASignalDatagramResult {
        kind: QA_SIGNAL_DG_NONE,
        link_id: 0,
        generation: 0,
        ssrc: 0,
        payload_type: 0,
        has_route: false,
        _pad: [0; 2],
        route: QASignalTrackRoute::default(),
        payload: core::ptr::null(),
        payload_len: 0,
    };
    if ranges_overlap(
        dg,
        len,
        out.cast::<u8>(),
        core::mem::size_of::<QASignalDatagramResult>(),
    ) {
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_DG_NONE;
    }
    let (Some(h), Some(slice)) = (unsafe { h.as_mut() }, unsafe { opt_slice(dg, len) }) else {
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_DG_NONE;
    };
    let Some(eng) = h.eng.as_mut() else {
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_DG_NONE;
    };
    let kind = match eng.classify_datagram(link_id, slice) {
        Some(InboundDatagram::Rtp {
            link_id,
            generation,
            ssrc,
            payload_type,
            route,
            payload,
        }) => {
            res.kind = QA_SIGNAL_DG_RTP;
            res.link_id = link_id;
            res.generation = generation;
            res.ssrc = ssrc;
            res.payload_type = payload_type;
            if let Some(r) = route {
                res.has_route = true;
                res.route = QASignalTrackRoute {
                    participant_id: r.participant_id,
                    track_id: r.track_id,
                    receiver_id: r.receiver_id,
                    layer_index: r.layer_index,
                    track_type: r.track_type.to_u32(),
                    codec: r.codec.to_u32(),
                    payload_type: r.payload_type,
                    is_rtx: r.is_rtx,
                    is_red: r.is_red,
                    _pad: 0,
                };
            }
            res.payload = payload.as_ptr();
            res.payload_len = payload.len();
            QA_SIGNAL_DG_RTP
        }
        Some(InboundDatagram::Rtcp {
            link_id,
            generation,
            payload,
        }) => {
            res.kind = QA_SIGNAL_DG_RTCP;
            res.link_id = link_id;
            res.generation = generation;
            res.payload = payload.as_ptr();
            res.payload_len = payload.len();
            QA_SIGNAL_DG_RTCP
        }
        Some(InboundDatagram::Stats { link_id, .. }) => {
            res.kind = QA_SIGNAL_DG_STATS;
            res.link_id = link_id;
            QA_SIGNAL_DG_STATS
        }
        Some(InboundDatagram::CustomEvent { link_id, .. }) => {
            res.kind = QA_SIGNAL_DG_CUSTOM_EVENT;
            res.link_id = link_id;
            QA_SIGNAL_DG_CUSTOM_EVENT
        }
        None => QA_SIGNAL_DG_NONE,
    };
    unsafe { core::ptr::write(out, res) };
    if kind == QA_SIGNAL_DG_CUSTOM_EVENT {
        h.sync_queues();
    }
    kind
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_send_rtp(h: *mut QASignal, pkt: *const u8, len: usize) -> bool {
    let (Some(h), Some(slice)) = (unsafe { h.as_mut() }, unsafe { opt_slice(pkt, len) }) else {
        return false;
    };
    let Some(eng) = h.eng.as_mut() else {
        return false;
    };
    let ok = eng.send_rtp(slice);
    h.sync_queues();
    ok
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_send_rtcp(h: *mut QASignal, pkt: *const u8, len: usize) -> bool {
    let (Some(h), Some(slice)) = (unsafe { h.as_mut() }, unsafe { opt_slice(pkt, len) }) else {
        return false;
    };
    let Some(eng) = h.eng.as_mut() else {
        return false;
    };
    let ok = eng.send_rtcp(slice);
    h.sync_queues();
    ok
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_send_stats(
    h: *mut QASignal,
    seq: u64,
    is_final: bool,
    tracks: *const QASignalTrackRxStats,
    count: usize,
    health: *const QASignalAudioHealthStats,
) -> bool {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return false;
    };
    let Some(raw_tracks) = (unsafe { opt_slice(tracks, count) }) else {
        return false;
    };
    if raw_tracks.len() > media_protocol::MAX_STATS_TRACKS {
        return false;
    }
    let Some(eng) = h.eng.as_mut() else {
        return false;
    };
    let mut converted = [TrackRxStats::default(); media_protocol::MAX_STATS_TRACKS];
    for (dst, src) in converted.iter_mut().zip(raw_tracks.iter()) {
        *dst = to_rx_stats(src);
    }
    let converted = &converted[..raw_tracks.len()];
    if !health.is_null() && !health.is_aligned() {
        return false;
    }
    let ah =
        unsafe { health.as_ref() }.map_or_else(AudioHealthStats::default, |x| AudioHealthStats {
            max_glitch_ms: x.max_glitch_ms,
            uplink_drops: x.uplink_drops,
        });
    let ok = eng.send_stats(seq, is_final, converted, ah).is_ok();
    h.sync_queues();
    ok
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_send_event(
    h: *mut QASignal,
    name: *const c_char,
    data: *const u8,
    data_len: usize,
    reliable: bool,
) -> i32 {
    let (Some(h), Some(name), Some(slice)) =
        (unsafe { h.as_mut() }, unsafe { opt_cstr(name) }, unsafe {
            opt_slice(data, data_len)
        })
    else {
        return -1;
    };
    let Some(eng) = h.eng.as_mut() else {
        return -2;
    };
    match eng.send_event(name, slice, reliable) {
        Ok(()) => {
            h.sync_queues();
            QA_SIGNAL_OK
        }
        Err(SignalError::Invalid(_)) => -1,
        Err(SignalError::ClientClosed) => -3,
        Err(_) => -2,
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_poll_command(
    h: *mut QASignal,
    out: *mut QASignalCommand,
) -> i32 {
    if out.is_null() || !out.is_aligned() {
        return QA_SIGNAL_CMD_NONE;
    }
    let mut res = QASignalCommand {
        kind: QA_SIGNAL_CMD_NONE,
        link_id: 0,
        req_id: 0,
        transport: 0,
        _pad: 0,
        data: core::ptr::null(),
        len: 0,
    };
    let Some(h) = (unsafe { h.as_mut() }) else {
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_CMD_NONE;
    };
    let Some(cmd) = h.cmd_queue.pop_front() else {
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_CMD_NONE;
    };
    match cmd {
        FfiCmd::CustomEvent(bytes) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_CUSTOM_EVENT;
            res.data = h.last_cmd_buf.as_ptr();
            res.len = h.last_cmd_buf.len();
        }
        FfiCmd::Engine(EngineCommand::Dial {
            link_id,
            transport,
            url,
        }) => {
            h.last_cmd_buf = url.into_bytes();
            res.kind = QA_SIGNAL_CMD_DIAL;
            res.link_id = link_id;
            res.transport = transport_kind_to_u32(transport);
            res.data = h.last_cmd_buf.as_ptr();
            res.len = h.last_cmd_buf.len();
        }
        FfiCmd::Engine(EngineCommand::SendStream {
            link_id,
            transport,
            bytes,
        }) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_SEND_STREAM;
            res.link_id = link_id;
            res.transport = transport_kind_to_u32(transport);
            res.data = h.last_cmd_buf.as_ptr();
            res.len = h.last_cmd_buf.len();
        }
        FfiCmd::Engine(EngineCommand::SendUniStream { link_id, bytes }) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_SEND_UNI_STREAM;
            res.link_id = link_id;
            res.data = h.last_cmd_buf.as_ptr();
            res.len = h.last_cmd_buf.len();
        }
        FfiCmd::Engine(EngineCommand::SendDatagram { link_id, bytes }) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_SEND_DATAGRAM;
            res.link_id = link_id;
            res.data = h.last_cmd_buf.as_ptr();
            res.len = h.last_cmd_buf.len();
        }
        FfiCmd::Engine(EngineCommand::CloseLink { link_id }) => {
            h.last_cmd_buf.clear();
            res.kind = QA_SIGNAL_CMD_CLOSE_LINK;
            res.link_id = link_id;
        }
        FfiCmd::Engine(EngineCommand::RequestToken {
            req_id,
            link_id,
            reason,
        }) => {
            h.last_cmd_buf = reason.as_bytes().to_vec();
            res.kind = QA_SIGNAL_CMD_REQUEST_TOKEN;
            res.link_id = link_id;
            res.req_id = req_id;
            res.data = h.last_cmd_buf.as_ptr();
            res.len = h.last_cmd_buf.len();
        }
    }
    let kind = res.kind;
    unsafe { core::ptr::write(out, res) };
    kind
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_poll_event(
    h: *mut QASignal,
    buf: *mut c_char,
    cap: usize,
) -> usize {
    let Some(h) = (unsafe { h.as_mut() }) else {
        return 0;
    };
    let Some(ev) = h.event_queue.front() else {
        return 0;
    };
    let len = ev.len();
    if buf.is_null() || len >= cap {
        return len;
    }
    write_str_out(ev, buf, cap);
    let _ = h.event_queue.pop_front();
    len
}

// -----------------------------------------------------------------------------
// Stateless framing helpers (Flows 0/1/2)
// -----------------------------------------------------------------------------

#[no_mangle]
pub unsafe extern "C" fn qa_signal_pack_rtp(
    pt: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
    payload: *const u8,
    payload_len: usize,
    out: *mut u8,
    out_cap: usize,
) -> usize {
    if out.is_null() || out_cap > isize::MAX as usize {
        return 0;
    }
    if ranges_overlap(payload, payload_len, out as *const u8, out_cap) {
        return 0;
    }
    let Some(p) = (unsafe { opt_slice(payload, payload_len) }) else {
        return 0;
    };
    let dst = unsafe { core::slice::from_raw_parts_mut(out, out_cap) };
    media::pack_rtp(pt, marker, seq, ts, ssrc, p, dst).unwrap_or(0)
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn qa_signal_parse_rtp(
    pkt: *const u8,
    len: usize,
    pt: *mut u8,
    marker: *mut bool,
    seq: *mut u16,
    ts: *mut u32,
    ssrc: *mut u32,
    payload_offset: *mut usize,
    payload_len: *mut usize,
) -> bool {
    if (!pt.is_null() && !pt.is_aligned())
        || (!marker.is_null() && !marker.is_aligned())
        || (!seq.is_null() && !seq.is_aligned())
        || (!ts.is_null() && !ts.is_aligned())
        || (!ssrc.is_null() && !ssrc.is_aligned())
        || (!payload_offset.is_null() && !payload_offset.is_aligned())
        || (!payload_len.is_null() && !payload_len.is_aligned())
    {
        return false;
    }
    let Some(slice) = (unsafe { opt_slice(pkt, len) }) else {
        return false;
    };
    let Some(hdr) = media::parse_rtp(slice) else {
        return false;
    };
    if !pt.is_null() {
        unsafe { core::ptr::write(pt, hdr.pt) };
    }
    if !marker.is_null() {
        unsafe { core::ptr::write(marker, hdr.marker) };
    }
    if !seq.is_null() {
        unsafe { core::ptr::write(seq, hdr.seq) };
    }
    if !ts.is_null() {
        unsafe { core::ptr::write(ts, hdr.ts) };
    }
    if !ssrc.is_null() {
        unsafe { core::ptr::write(ssrc, hdr.ssrc) };
    }
    if !payload_offset.is_null() {
        unsafe { core::ptr::write(payload_offset, hdr.payload_offset) };
    }
    if !payload_len.is_null() {
        unsafe { core::ptr::write(payload_len, hdr.payload_len) };
    }
    true
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_validate_rtcp(pkt: *const u8, len: usize) -> bool {
    let Some(slice) = (unsafe { opt_slice(pkt, len) }) else {
        return false;
    };
    media::validate_rtcp(slice)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::ffi::CString;
    use alloc::vec;

    #[test]
    fn opt_slice_rejects_misaligned_and_oversized() {
        let backing = [0u32; 4];
        let base = backing.as_ptr().cast::<u8>();
        let misaligned = unsafe { base.add(1) }.cast::<u32>();
        assert!(unsafe { opt_slice(misaligned, 1) }.is_none());
        assert!(unsafe { opt_slice(backing.as_ptr(), usize::MAX / 2) }.is_none());
        // Zero length returns empty slice regardless of pointer value.
        assert_eq!(unsafe { opt_slice(misaligned, 0) }, Some(&[][..]));
    }

    #[test]
    fn pack_rtp_rejects_overlap_and_oversized_cap() {
        let mut buf = [0xAAu8; 64];
        let buf_len = buf.len();
        let base = buf.as_mut_ptr();
        // Direct overlap: payload inside out (both derived from `base` for valid provenance).
        let n = unsafe {
            qa_signal_pack_rtp(111, false, 1, 960, 0x1234, base.add(8), 8, base, buf_len)
        };
        assert_eq!(n, 0);

        // Oversized out_cap (> isize::MAX).
        let payload = [1u8, 2, 3, 4];
        let n = unsafe {
            qa_signal_pack_rtp(
                111,
                false,
                1,
                960,
                0x1234,
                payload.as_ptr(),
                payload.len(),
                base,
                (isize::MAX as usize) + 1,
            )
        };
        assert_eq!(n, 0);

        // Non-overlapping calls succeed.
        let rtp_n = unsafe {
            qa_signal_pack_rtp(
                111,
                false,
                1,
                960,
                0x1234,
                payload.as_ptr(),
                payload.len(),
                buf.as_mut_ptr(),
                buf.len(),
            )
        };
        assert_eq!(rtp_n, 16);
    }

    #[test]
    fn null_and_undersized_poll_probes_preserve_queued_frames_and_events() {
        let cfg = QASignalConfig {
            struct_size: core::mem::size_of::<QASignalConfig>() as u32,
            transport_mode: 3, // WS
            include_metadata: false,
            e2ee: false,
            allow_cross_host_migrate: false,
            has_token_provider: false,
            wants_state_snapshots: true,
            wants_state_deltas: true,
            _pad: [0; 2],
            reconnect_backoff_ms: 100,
            max_backoff_ms: 1000,
            max_retries: 0,
            attach_timeout_ms: 1000,
            token_timeout_ms: 1000,
            _pad2: 0,
            codecs: core::ptr::null(),
            codecs_len: 0,
        };
        let h = unsafe { qa_signal_new(&cfg) };
        let url = CString::new("wss://sfu.example:443").unwrap();
        let cid = CString::new("default:probe").unwrap();
        let tok = b"jwt";
        assert_eq!(
            unsafe {
                qa_signal_join(
                    h,
                    url.as_ptr(),
                    cid.as_ptr(),
                    tok.as_ptr(),
                    tok.len(),
                    core::ptr::null(),
                    0,
                )
            },
            0
        );
        let mut cmd = core::mem::MaybeUninit::<QASignalCommand>::uninit();
        let mut link_id = 0u32;
        while unsafe { qa_signal_poll_command(h, cmd.as_mut_ptr()) } != QA_SIGNAL_CMD_NONE {
            let c = unsafe { cmd.assume_init_ref() };
            if c.kind == QA_SIGNAL_CMD_DIAL {
                link_id = c.link_id;
            }
        }
        unsafe { qa_signal_on_link_connected(h, link_id, 5) };
        while unsafe { qa_signal_poll_command(h, cmd.as_mut_ptr()) } != QA_SIGNAL_CMD_NONE {}
        // Drain prior state_changed events so Attached is at the front of event_queue.
        let mut drain_buf = [0 as c_char; 512];
        while unsafe { qa_signal_poll_event(h, drain_buf.as_mut_ptr(), drain_buf.len()) } > 0 {}

        // Feed Attached event.
        let mut raw = Vec::new();
        media_signal::proto::SfuEvent::Attached(media_signal::proto::Attached {
            session_id: "s-probe".into(),
            self_participant_id: 1,
            epoch: 1,
            ..Default::default()
        })
        .encode_frame_into(&mut raw)
        .unwrap();
        unsafe { qa_signal_on_ws_message(h, link_id, raw.as_ptr(), raw.len(), 10) };

        // Null-buffer probe with large cap must NOT pop or drop the event.
        let ev_len = unsafe { qa_signal_poll_event(h, core::ptr::null_mut(), usize::MAX) };
        assert!(ev_len > 0);
        // Undersized probe must NOT pop or drop the event.
        let mut tiny_ev = [0 as c_char; 4];
        assert_eq!(
            unsafe { qa_signal_poll_event(h, tiny_ev.as_mut_ptr(), tiny_ev.len()) },
            ev_len
        );
        // Properly sized buffer receives the exact event (state_changed connecting -> attached).
        let mut ev_buf = vec![0 as c_char; ev_len + 1];
        assert_eq!(
            unsafe { qa_signal_poll_event(h, ev_buf.as_mut_ptr(), ev_buf.len()) },
            ev_len
        );
        let ev_str = unsafe { CStr::from_ptr(ev_buf.as_ptr()) }.to_str().unwrap();
        assert!(
            ev_str.contains("\"type\":\"state_changed\"") && ev_str.contains("\"to\":\"attached\""),
            "{ev_str}"
        );
        // Next event is the attached event.
        let att_len = unsafe { qa_signal_poll_event(h, core::ptr::null_mut(), usize::MAX) };
        assert!(att_len > 0);
        let mut att_buf = vec![0 as c_char; att_len + 1];
        assert_eq!(
            unsafe { qa_signal_poll_event(h, att_buf.as_mut_ptr(), att_buf.len()) },
            att_len
        );
        let att_str = unsafe { CStr::from_ptr(att_buf.as_ptr()) }
            .to_str()
            .unwrap();
        assert!(att_str.contains("\"type\":\"attached\""), "{att_str}");

        // Feed tunneled RTP datagram on FLOW_RTP (0).
        let mut frame = [0u8; 17];
        frame[0] = 0; // FLOW_RTP
        frame[1] = 0x80;
        frame[2] = 111;
        unsafe { qa_signal_on_ws_message(h, link_id, frame.as_ptr(), frame.len(), 15) };

        // Null-buffer and undersized probes must return required length AND preserve the frame.
        let mut out_link = 99u32;
        assert_eq!(
            unsafe { qa_signal_poll_tunneled_media(h, &mut out_link, core::ptr::null_mut(), 1500) },
            frame.len()
        );
        assert_eq!(out_link, 99);
        let mut tiny = [0u8; 4];
        assert_eq!(
            unsafe {
                qa_signal_poll_tunneled_media(h, &mut out_link, tiny.as_mut_ptr(), tiny.len())
            },
            frame.len()
        );
        assert_eq!(out_link, 99);
        let mut full = [0u8; 64];
        assert_eq!(
            unsafe {
                qa_signal_poll_tunneled_media(h, &mut out_link, full.as_mut_ptr(), full.len())
            },
            frame.len()
        );
        assert_eq!(out_link, link_id);
        assert_eq!(&full[..frame.len()], &frame);

        // active_media_link_id matches attached link_id without allocating.
        assert_eq!(unsafe { qa_signal_active_link_id(h) }, link_id);

        // send_stats works for a valid track count.
        let track = QASignalTrackRxStats {
            track_id: 1,
            source_epoch: 1,
            played_ms: 100,
            concealed_ms: 0,
            underruns: 0,
            buffer_ms: 40,
            packets_lost: 0,
            packets_recovered: 0,
        };
        let health = QASignalAudioHealthStats {
            max_glitch_ms: 0,
            uplink_drops: 0,
        };
        assert!(unsafe { qa_signal_send_stats(h, 1, false, &track, 1, &health) });

        // cmd_queue stays bounded at MAX_PENDING_EVENTS.
        for _ in 0..(MAX_PENDING_EVENTS + 50) {
            unsafe { &mut *h }.push_cmd(FfiCmd::CustomEvent(Vec::new()));
        }
        assert_eq!(unsafe { &*h }.cmd_queue.len(), MAX_PENDING_EVENTS);

        // Misaligned config pointer is rejected safely.
        let raw = [0u8; core::mem::size_of::<QASignalConfig>() + 8];
        let misaligned = unsafe { raw.as_ptr().add(1) } as *const QASignalConfig;
        assert!(unsafe { qa_signal_new(misaligned) }.is_null());

        // Undersized struct_size is rejected before forming a reference.
        let mut small = [0u32; 2];
        small[0] = 4;
        assert!(unsafe { qa_signal_new(small.as_ptr().cast::<QASignalConfig>()) }.is_null());

        // Overlapping dg and out in qa_signal_classify_datagram is rejected safely.
        let mut dg_out = [0u8; core::mem::size_of::<QASignalDatagramResult>() + 16];
        let out_ptr = dg_out.as_mut_ptr().cast::<QASignalDatagramResult>();
        let dg_ptr = dg_out.as_ptr();
        assert_eq!(
            unsafe { qa_signal_classify_datagram(h, link_id, dg_ptr, 16, out_ptr) },
            QA_SIGNAL_DG_NONE
        );

        unsafe { qa_signal_free(h) };
    }
}
