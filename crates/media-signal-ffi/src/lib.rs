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
    // SAFETY: Both allocation paths use C storage released by free.
    unsafe impl GlobalAlloc for Malloc {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            if l.align() <= 16 {
                // SAFETY: iOS malloc provides at least 16-byte alignment.
                unsafe { malloc(l.size()) }
            } else {
                // SAFETY: Layout permits rounding up to the requested power-of-two alignment.
                unsafe { aligned_alloc(l.align(), l.size().next_multiple_of(l.align())) }
            }
        }
        unsafe fn dealloc(&self, p: *mut u8, _: Layout) {
            // SAFETY: Both allocation paths return storage compatible with free.
            unsafe { free(p) }
        }
    }
    #[global_allocator]
    static A: Malloc = Malloc;
    #[panic_handler]
    fn panic(_: &core::panic::PanicInfo) -> ! {
        // SAFETY: C abort has no preconditions and never returns.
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

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EventPriority {
    Delta,
    Snapshot,
    StateChanged,
    Critical,
}

fn push_event(
    queue: &mut VecDeque<(EventPriority, String)>,
    prio: EventPriority,
    formatted: String,
) {
    if queue.len() >= MAX_PENDING_EVENTS {
        const DROP_ORDER: [EventPriority; 3] = [
            EventPriority::Delta,
            EventPriority::Snapshot,
            EventPriority::StateChanged,
        ];
        let Some(victim) = DROP_ORDER
            .iter()
            .filter(|&&p| p <= prio)
            .find_map(|p| queue.iter().position(|(ep, _)| ep == p))
        else {
            return;
        };
        let _ = queue.remove(victim);
    }
    queue.push_back((prio, formatted));
}

fn push_cmd(queue: &mut VecDeque<FfiCmd>, cmd: FfiCmd) {
    if queue.len() >= MAX_PENDING_EVENTS {
        let droppable = match &cmd {
            FfiCmd::CustomEvent(_) => true,
            FfiCmd::Engine(c) => c.is_droppable(),
        };
        if droppable {
            return;
        }
        let Some(victim) = queue
            .iter()
            .position(|c| matches!(c, FfiCmd::CustomEvent(_)))
            .or_else(|| {
                queue
                    .iter()
                    .position(|c| matches!(c, FfiCmd::Engine(e) if e.is_droppable()))
            })
        else {
            return;
        };
        let _ = queue.remove(victim);
    }
    queue.push_back(cmd);
}

pub struct QASignal {
    cfg_template: EngineConfig,
    eng: Option<SignalEngine>,
    last_tracks: Vec<Track>,
    pending_subs: Option<Vec<TrackSubscription>>,
    /// Last path reported before `qa_signal_join`: (online, network, addresses).
    pending_path: Option<(bool, String, Option<String>)>,
    cmd_queue: VecDeque<FfiCmd>,
    event_queue: VecDeque<(EventPriority, String)>,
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

    #[inline(never)]
    fn sync_queues(&mut self) {
        let Some(eng) = self.eng.as_mut() else {
            return;
        };
        for cmd in eng.drain_commands_iter() {
            push_cmd(&mut self.cmd_queue, FfiCmd::Engine(cmd));
        }
        for ev in eng.drain_events_iter() {
            match ev {
                EngineEvent::Attached(info) => push_event(
                    &mut self.event_queue,
                    EventPriority::Critical,
                    json::format_attached(&info),
                ),
                EngineEvent::CallState { snapshot, delta } => {
                    let had_snapshot = snapshot.is_some();
                    if let Some(s) = snapshot {
                        push_event(
                            &mut self.event_queue,
                            EventPriority::Snapshot,
                            json::format_snapshot(&s, "state_snapshot"),
                        );
                    }
                    if let Some(d) = delta {
                        if !(d.is_snapshot && had_snapshot) {
                            let prio = if d.is_snapshot {
                                EventPriority::Snapshot
                            } else {
                                EventPriority::Delta
                            };
                            push_event(&mut self.event_queue, prio, json::format_state_delta(&d));
                        }
                    }
                }
                EngineEvent::SessionUpdate(dir) => push_event(
                    &mut self.event_queue,
                    EventPriority::Critical,
                    json::format_session_update(&dir),
                ),
                EngineEvent::CustomEvent(ev) => {
                    let mut raw = Vec::with_capacity(1 + ev.name.len() + ev.data.len());
                    if encode_custom_event_payload_into(&ev.name, &ev.data, true, &mut raw).is_ok()
                    {
                        push_cmd(&mut self.cmd_queue, FfiCmd::CustomEvent(raw));
                    }
                }
                EngineEvent::ConnectionState { from, to } => push_event(
                    &mut self.event_queue,
                    EventPriority::StateChanged,
                    json::format_state_changed(from.as_str(), to.as_str()),
                ),
                EngineEvent::Closed(code) => push_event(
                    &mut self.event_queue,
                    EventPriority::Critical,
                    json::format_closed(code),
                ),
                EngineEvent::Error { code, message } => push_event(
                    &mut self.event_queue,
                    EventPriority::Critical,
                    json::format_error(code, &message),
                ),
            }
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
    // SAFETY: The caller supplies a readable terminated string for the borrow.
    unsafe { CStr::from_ptr(p) }.to_str().ok()
}

unsafe fn opt_slice<'a, T>(p: *const T, len: usize) -> Option<&'a [T]> {
    if len == 0 {
        return Some(&[]);
    }
    if !valid_range(p, len) {
        return None;
    }
    // SAFETY: The caller lends one initialized allocation for the checked range.
    Some(unsafe { core::slice::from_raw_parts(p, len) })
}

fn valid_range<T>(p: *const T, len: usize) -> bool {
    !p.is_null()
        && p.is_aligned()
        && len.checked_mul(size_of::<T>()).is_some_and(|bytes| {
            bytes <= isize::MAX as usize && p.addr().checked_add(bytes).is_some()
        })
}

unsafe fn signal_mut<'a>(h: *mut QASignal) -> Option<&'a mut QASignal> {
    // SAFETY: Caller passes null or an exclusive live QASignal handle.
    valid_range(h, 1).then(|| unsafe { &mut *h })
}

unsafe fn signal_ref<'a>(h: *const QASignal) -> Option<&'a QASignal> {
    // SAFETY: Caller passes null or a live QASignal handle for the call duration.
    valid_range(h, 1).then(|| unsafe { &*h })
}

unsafe fn signal_input<'a, T>(
    h: *mut QASignal,
    p: *const T,
    len: usize,
) -> Option<(&'a mut QASignal, &'a [T])> {
    // SAFETY: Caller passes a live handle and readable array that do not alias.
    unsafe { Some((signal_mut(h)?, opt_slice(p, len)?)) }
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

unsafe fn write_str_out(s: &str, buf: *mut c_char, cap: usize) -> usize {
    let bytes = s.as_bytes();
    if bytes.len() < cap && valid_range(buf, bytes.len() + 1) {
        // SAFETY: Caller buffer has room for the string bytes and NUL terminator.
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
    if !valid_range(cfg, 1) {
        return core::ptr::null_mut();
    }
    // SAFETY: The caller guarantees a readable size prefix even for older configs.
    let struct_size = unsafe { cfg.cast::<u32>().read() } as usize;
    if struct_size != core::mem::size_of::<QASignalConfig>() {
        return core::ptr::null_mut();
    }
    // SAFETY: The aligned config advertises the complete current layout.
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

    if c.codecs_len > 32 {
        return core::ptr::null_mut();
    }
    // SAFETY: The caller lends the bounded codec array for this call.
    let Some(raw) = (unsafe { opt_slice(c.codecs, c.codecs_len) }) else {
        return core::ptr::null_mut();
    };

    let codecs = raw.iter().map(|&v| CodecId::from_u32(v)).collect();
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
    if valid_range(h, 1) {
        // SAFETY: The caller transfers ownership of this live Box exactly once.
        drop(unsafe { Box::from_raw(h) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_preconnect(
    h: *mut QASignal,
    url: *const c_char,
    now_ms: u64,
) -> i32 {
    // SAFETY: The caller owns the handle and lends a NUL-terminated URL string.
    let (Some(h), Some(url)) = (unsafe { signal_mut(h) }, unsafe { opt_cstr(url) }) else {
        return -1;
    };
    if url.is_empty() {
        return -1;
    }
    if h.eng.is_none() {
        let mut cfg = h.cfg_template.clone();
        cfg.url = String::from(url);
        let mut eng = match SignalEngine::new(cfg) {
            Ok(e) => e,
            Err(_) => return -1,
        };
        if eng.preconnect(Some(String::from(url)), now_ms).is_err() {
            return -1;
        }
        if let Some((online, network, addresses)) = h.pending_path.take() {
            eng.network_path(online, &network, addresses.as_deref(), now_ms);
        }
        h.eng = Some(eng);
        h.sync_queues();
        return 0;
    }
    let Some(eng) = h.eng.as_mut() else {
        return -1;
    };
    if eng.state() == media_signal::ClientState::Closed {
        return -2;
    }
    if eng.state() != media_signal::ClientState::Idle {
        return 0;
    }
    if eng.preconnect(Some(String::from(url)), now_ms).is_err() {
        return -1;
    }
    h.sync_queues();
    0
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
    // SAFETY: The caller owns the handle and lends terminated strings and token bytes.
    let (Some((h, tok)), Some(url), Some(cid)) = (unsafe {
        (
            signal_input(h, token, token_len),
            opt_cstr(url),
            opt_cstr(call_cid),
        )
    }) else {
        return -1;
    };
    if url.is_empty() || cid.is_empty() {
        return -1;
    }
    // SAFETY: The optional session ID is null or a live terminated string.
    let usid = unsafe { opt_cstr(unified_session_id) }.unwrap_or("");
    let fnv = |bytes: &[u8]| -> u64 {
        bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| {
            (h ^ b as u64).wrapping_mul(0x0100_0000_01b3)
        })
    };
    let seed =
        (fnv(url.as_bytes()) ^ fnv(cid.as_bytes()) ^ fnv(tok) ^ now_ms.rotate_left(17)).max(1);
    let mut eng = match h.eng.take() {
        Some(mut existing) => {
            if existing.state() != media_signal::ClientState::Idle {
                h.eng = Some(existing);
                return -2;
            }
            if existing
                .set_join_target(
                    String::from(url),
                    String::from(cid),
                    String::from(usid),
                    seed,
                )
                .is_err()
            {
                h.eng = Some(existing);
                return -1;
            }
            existing
        }
        None => {
            let mut cfg = h.cfg_template.clone();
            cfg.url = String::from(url);
            cfg.call_cid = String::from(cid);
            cfg.unified_session_id = String::from(usid);
            cfg.jitter_seed = seed;
            match SignalEngine::new(cfg) {
                Ok(e) => e,
                Err(_) => return -1,
            }
        }
    };
    if !h.last_tracks.is_empty() && eng.publish(h.last_tracks.clone()).is_err() {
        h.eng = Some(eng);
        h.sync_queues();
        return -3;
    }
    if let Some(subs) = h.pending_subs.take() {
        if eng.subscribe(subs).is_err() {
            h.eng = Some(eng);
            h.sync_queues();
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
        // Drop a Closed engine so a retry with valid credentials starts fresh.
        if eng.state() != media_signal::ClientState::Closed {
            h.eng = Some(eng);
        }
        h.sync_queues();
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
    // SAFETY: The owner lends a readable input array for this call.
    let Some((h, tok)) = (unsafe { signal_input(h, token, token_len) }) else {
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
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    let Some(h) = (unsafe { signal_mut(h) }) else {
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
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    if let Some(h) = unsafe { signal_mut(h) } {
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
    let (h, network, addresses) =
        // SAFETY: The handle owner lends terminated network strings or null pointers.
        unsafe { (signal_mut(h), opt_cstr(network), opt_cstr(addresses)) };
    let Some(h) = h else {
        return;
    };
    let network = network.unwrap_or("");
    if let Some(eng) = h.eng.as_mut() {
        eng.network_path(online, network, addresses, now_ms);
        h.sync_queues();
    } else {
        let stale_offline = !online
            && !network.is_empty()
            && h.pending_path
                .as_ref()
                .is_some_and(|(prev_online, prev_net, _)| {
                    *prev_online && !prev_net.is_empty() && prev_net != network
                });
        if !stale_offline {
            h.pending_path = Some((online, String::from(network), addresses.map(String::from)));
        }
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
    if let Some(eng) = unsafe { signal_mut(h) }.and_then(|h| h.eng.as_mut()) {
        eng.on_link_viability(link_id, viable, now_ms);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_leave(h: *mut QASignal, _now_ms: u64) {
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    if let Some(h) = unsafe { signal_mut(h) } {
        if let Some(eng) = h.eng.as_mut() {
            eng.leave(None);
            h.sync_queues();
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_tick(h: *mut QASignal, now_ms: u64) {
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    if let Some(h) = unsafe { signal_mut(h) } {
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
    // SAFETY: Caller passes null or an exclusive live handle.
    if unsafe { signal_mut(h) }.is_none() {
        return -1;
    }
    if count > 16 {
        return -2;
    }
    // SAFETY: Caller lends a live handle and readable track array for this call.
    let Some((h, specs)) = (unsafe { signal_input(h, tracks, count) }) else {
        return -1;
    };

    let mut out = Vec::with_capacity(specs.len());
    for s in specs {
        // SAFETY: The optional field is null or a terminated string owned by the caller.
        let fmtp = unsafe { opt_cstr(s.fmtp) }.unwrap_or("");
        // SAFETY: The optional field is null or a terminated string owned by the caller.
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
    // SAFETY: Caller passes null or an exclusive live handle.
    if unsafe { signal_mut(h) }.is_none() {
        return -1;
    }
    if count > 256 {
        return -2;
    }
    // SAFETY: Caller lends a live handle and readable subscription array for this call.
    let Some((h, items)) = (unsafe { signal_input(h, subs, count) }) else {
        return -1;
    };

    let mut out = Vec::with_capacity(items.len());
    for it in items {
        // SAFETY: The optional field is null or a terminated string owned by the caller.
        let session_id = unsafe { opt_cstr(it.session_id) }.unwrap_or("");
        // SAFETY: The optional field is null or a terminated string owned by the caller.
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
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    let Some(h) = (unsafe { signal_mut(h) }) else {
        return -1;
    };
    let Some(index) = h.last_tracks.iter().position(|t| t.track_id == track_id) else {
        return -1;
    };
    let previous = core::mem::replace(&mut h.last_tracks[index].muted, muted);
    if let Some(eng) = h.eng.as_mut() {
        if eng.publish(h.last_tracks.clone()).is_err() {
            h.last_tracks[index].muted = previous;
            return -2;
        }
        h.sync_queues();
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_state(h: *const QASignal) -> u32 {
    // SAFETY: The handle is null or remains live and stable during the query.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return 5;
    };
    h.eng.as_ref().map_or(0, |e| e.state() as u32)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_generation(h: *const QASignal) -> u32 {
    // SAFETY: The handle is null or remains live and stable during the query.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return 0;
    };
    h.eng.as_ref().map_or(0, SignalEngine::generation)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_active_transport(h: *const QASignal) -> u32 {
    // SAFETY: The handle is null or remains live and stable during the query.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return 0;
    };
    h.eng
        .as_ref()
        .and_then(SignalEngine::active_transport)
        .map_or(0, transport_kind_to_u32)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_active_link_id(h: *const QASignal) -> u32 {
    // SAFETY: The handle is null or remains live and stable during the query.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return 0;
    };
    h.eng
        .as_ref()
        .and_then(SignalEngine::active_media_link_id)
        .unwrap_or(0)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_capable(h: *const QASignal) -> bool {
    // SAFETY: The handle is null or remains live and stable during the query.
    let Some(h) = (unsafe { signal_ref(h) }) else {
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
    // SAFETY: The handle is null or remains live and stable during the query.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return 0;
    };
    let Some(eng) = h.eng.as_ref() else {
        return 0;
    };
    let url = eng.active_url();
    // SAFETY: Caller supplies a writable output buffer (non-aliasing with the handle) or probes with null.
    unsafe { write_str_out(url, buf, cap) }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_resolve_ssrc(
    h: *const QASignal,
    ssrc: u32,
    out: *mut QASignalTrackRoute,
) -> bool {
    if !valid_range(out, 1) {
        return false;
    }
    // SAFETY: Caller passes null or a live handle.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return false;
    };
    let Some(eng) = h.eng.as_ref() else {
        return false;
    };
    let Some(route) = eng.resolve_ssrc(ssrc) else {
        return false;
    };
    // SAFETY: `out` is aligned, non-null, and writable by caller contract.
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
    if !valid_range(out, 1) {
        return false;
    }
    // SAFETY: Caller passes null or a live handle.
    let Some(h) = (unsafe { signal_ref(h) }) else {
        return false;
    };
    let Some(eng) = h.eng.as_ref() else {
        return false;
    };
    let Some(r) = eng.resolve_ssrc_media(ssrc, payload_type) else {
        return false;
    };
    // SAFETY: `out` is aligned, non-null, and writable by caller contract.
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
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    if let Some(h) = unsafe { signal_mut(h) } {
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
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    if let Some(h) = unsafe { signal_mut(h) } {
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
    let Some((h, bytes)) = (unsafe { signal_input(h, data, len) }) else {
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
    handle: *mut QASignal,
    out_link_id: *mut u32,
    buf: *mut u8,
    cap: usize,
) -> usize {
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    let Some(h) = (unsafe { signal_mut(handle) }) else {
        return 0;
    };
    let Some(eng) = h.eng.as_mut() else {
        return 0;
    };
    let Some(len) = eng.peek_tunneled_datagram_len() else {
        return 0;
    };
    if cap < len || !valid_range(buf, len) {
        return len;
    }
    if !out_link_id.is_null()
        && (!valid_range(out_link_id, 1)
            || ranges_overlap(out_link_id.cast(), size_of::<u32>(), buf, len))
    {
        return 0;
    }
    let Some((link_id, pkt)) = eng.pop_tunneled_datagram() else {
        return 0;
    };
    if !out_link_id.is_null() {
        // SAFETY: The aligned link output is writable and separate from the packet.
        unsafe { core::ptr::write(out_link_id, link_id) };
    }
    // SAFETY: The caller buffer fits the queued packet and is separate from engine storage.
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
    if !valid_range(out, 1) {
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
    if ranges_overlap(out.cast(), size_of::<QASignalDatagramResult>(), dg, len) {
        // SAFETY: The checked output is writable even if initially uninitialized.
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_DG_NONE;
    }
    // SAFETY: The owner lends a readable input array for this call.
    let Some((h, slice)) = (unsafe { signal_input(h, dg, len) }) else {
        // SAFETY: The checked output is writable even if initially uninitialized.
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_DG_NONE;
    };
    let Some(eng) = h.eng.as_mut() else {
        // SAFETY: The checked output is writable even if initially uninitialized.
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
    // SAFETY: The checked output is writable even if initially uninitialized.
    unsafe { core::ptr::write(out, res) };
    if kind == QA_SIGNAL_DG_CUSTOM_EVENT {
        h.sync_queues();
    }
    kind
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_send_rtp(h: *mut QASignal, pkt: *const u8, len: usize) -> bool {
    // SAFETY: The owner lends a readable input array for this call.
    let Some((h, slice)) = (unsafe { signal_input(h, pkt, len) }) else {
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
    // SAFETY: The owner lends a readable input array for this call.
    let Some((h, slice)) = (unsafe { signal_input(h, pkt, len) }) else {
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
    if !health.is_null() && !valid_range(health, 1) {
        return false;
    }
    if count > media_protocol::MAX_STATS_TRACKS {
        return false;
    }
    // SAFETY: Caller lends a live handle and readable track array for this call.
    let Some((h, raw_tracks)) = (unsafe { signal_input(h, tracks, count) }) else {
        return false;
    };

    let Some(eng) = h.eng.as_mut() else {
        return false;
    };
    let mut converted = [TrackRxStats::default(); media_protocol::MAX_STATS_TRACKS];
    for (dst, src) in converted.iter_mut().zip(raw_tracks.iter()) {
        *dst = to_rx_stats(src);
    }
    let converted = &converted[..raw_tracks.len()];
    // SAFETY: Optional health struct is non-null, aligned, and readable for this call.
    let health = unsafe { health.as_ref() };
    let ah = health.map_or_else(AudioHealthStats::default, |x| AudioHealthStats {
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
    let (Some((h, slice)), Some(name)) =
        // SAFETY: The owner lends a readable input array for this call.
        (unsafe { (signal_input(h, data, data_len), opt_cstr(name)) })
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
    if !valid_range(out, 1) {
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
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    let Some(h) = (unsafe { signal_mut(h) }) else {
        // SAFETY: The checked output is writable even if initially uninitialized.
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_CMD_NONE;
    };
    let Some(cmd) = h.cmd_queue.pop_front() else {
        // SAFETY: The checked output is writable even if initially uninitialized.
        unsafe { core::ptr::write(out, res) };
        return QA_SIGNAL_CMD_NONE;
    };
    match cmd {
        FfiCmd::CustomEvent(bytes) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_CUSTOM_EVENT;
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
        }
        FfiCmd::Engine(EngineCommand::SendUniStream { link_id, bytes }) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_SEND_UNI_STREAM;
            res.link_id = link_id;
        }
        FfiCmd::Engine(EngineCommand::SendDatagram { link_id, bytes }) => {
            h.last_cmd_buf = bytes;
            res.kind = QA_SIGNAL_CMD_SEND_DATAGRAM;
            res.link_id = link_id;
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
        }
    }
    if res.kind != QA_SIGNAL_CMD_CLOSE_LINK {
        res.data = h.last_cmd_buf.as_ptr();
        res.len = h.last_cmd_buf.len();
    }
    let kind = res.kind;
    // SAFETY: The checked output is writable even if initially uninitialized.
    unsafe { core::ptr::write(out, res) };
    kind
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_poll_event(
    h: *mut QASignal,
    buf: *mut c_char,
    cap: usize,
) -> usize {
    // SAFETY: The caller has exclusive use of the live handle or passes null.
    let Some(h) = (unsafe { signal_mut(h) }) else {
        return 0;
    };
    let Some((_, ev)) = h.event_queue.front() else {
        return 0;
    };
    let len = ev.len();
    if len >= cap || !valid_range(buf, len + 1) {
        return len;
    }
    // SAFETY: Caller supplies a writable output buffer or probes with null.
    unsafe { write_str_out(ev, buf, cap) };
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
    const HEADER: usize = media_rtp::rtp::RTP_FIXED_HEADER_LEN;
    if pt > 127
        || !valid_range(out, out_cap)
        || out_cap < HEADER
        || payload_len > out_cap - HEADER
        || (payload_len != 0 && !valid_range(payload, payload_len))
        || ranges_overlap(payload, payload_len, out, out_cap)
    {
        return 0;
    }
    let mut header = [0u8; HEADER];
    header[0] = 0x80;
    header[1] = (u8::from(marker) << 7) | pt;
    header[2..4].copy_from_slice(&seq.to_be_bytes());
    header[4..8].copy_from_slice(&ts.to_be_bytes());
    header[8..].copy_from_slice(&ssrc.to_be_bytes());
    // SAFETY: Both copies fit the disjoint destination, which may be uninitialized.
    unsafe {
        out.copy_from_nonoverlapping(header.as_ptr(), HEADER);
        if payload_len != 0 {
            out.add(HEADER)
                .copy_from_nonoverlapping(payload, payload_len);
        }
    }
    HEADER + payload_len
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
    fn output<T>(p: *mut T) -> (*const u8, usize) {
        (p.cast(), if p.is_null() { 0 } else { size_of::<T>() })
    }
    if !seq.is_aligned()
        || !ts.is_aligned()
        || !ssrc.is_aligned()
        || !payload_offset.is_aligned()
        || !payload_len.is_aligned()
    {
        return false;
    }
    let outputs = [
        output(pt),
        output(marker),
        output(seq),
        output(ts),
        output(ssrc),
        output(payload_offset),
        output(payload_len),
    ];
    for (i, &(p, n)) in outputs.iter().enumerate() {
        if ranges_overlap(pkt, len, p, n)
            || outputs[..i]
                .iter()
                .any(|&(q, m)| ranges_overlap(p, n, q, m))
        {
            return false;
        }
    }
    // SAFETY: The caller lends the packet for this read-only parse.
    let Some(slice) = (unsafe { opt_slice(pkt, len) }) else {
        return false;
    };
    let Some(hdr) = media::parse_rtp(slice) else {
        return false;
    };
    // SAFETY: Non-null outputs are aligned, mutually disjoint and writable by contract.
    unsafe {
        if !pt.is_null() {
            core::ptr::write(pt, hdr.pt);
        }
        if !marker.is_null() {
            core::ptr::write(marker, hdr.marker);
        }
        if !seq.is_null() {
            core::ptr::write(seq, hdr.seq);
        }
        if !ts.is_null() {
            core::ptr::write(ts, hdr.ts);
        }
        if !ssrc.is_null() {
            core::ptr::write(ssrc, hdr.ssrc);
        }
        if !payload_offset.is_null() {
            core::ptr::write(payload_offset, hdr.payload_offset);
        }
        if !payload_len.is_null() {
            core::ptr::write(payload_len, hdr.payload_len);
        }
    }
    true
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_validate_rtcp(pkt: *const u8, len: usize) -> bool {
    // SAFETY: The caller lends the packet for this read-only parse.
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
    fn rejects_rtp_output_inside_packet() {
        use core::ptr::null_mut;
        let mut packet = [0u8; 12];
        packet[0] = 0x80;
        let p = packet.as_mut_ptr();
        // SAFETY: Both pointers come from the same live packet.
        assert!(!unsafe {
            qa_signal_parse_rtp(
                p,
                12,
                p,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
            )
        });
    }

    #[test]
    fn rejects_padding_before_final_rtcp_packet() {
        let padded = [0xa0, 201, 0, 2, 0, 0, 0, 1, 0, 0, 0, 4];
        assert!(media::validate_rtcp(&padded));
        assert!(!media::validate_rtcp(&padded.repeat(2)));
    }

    #[test]
    fn opt_slice_rejects_misaligned_and_oversized() {
        let backing = [0u32; 4];
        let base = backing.as_ptr().cast::<u8>();
        let misaligned = base.wrapping_add(1).cast::<u32>();
        // SAFETY: The misaligned pointer must never be dereferenced.
        assert!(unsafe { opt_slice(misaligned, 1) }.is_none());
        // SAFETY: The oversized count must be rejected before borrowing.
        assert!(unsafe { opt_slice(backing.as_ptr(), usize::MAX / 2) }.is_none());
        // Zero length returns empty slice regardless of pointer value.
        // SAFETY: The misaligned pointer must never be dereferenced.
        assert_eq!(unsafe { opt_slice(misaligned, 0) }, Some(&[][..]));
    }

    #[test]
    fn pack_rtp_rejects_overlap_and_oversized_cap() {
        let mut buf = [0xAAu8; 64];
        let buf_len = buf.len();
        let base = buf.as_mut_ptr();
        // SAFETY: Both ranges come from the same buffer and must be rejected before borrowing.
        let n = unsafe {
            qa_signal_pack_rtp(111, false, 1, 960, 0x1234, base.add(8), 8, base, buf_len)
        };
        assert_eq!(n, 0);

        // Oversized out_cap (> isize::MAX).
        let payload = [1u8, 2, 3, 4];
        // SAFETY: The arrays are live and invalid capacities are rejected before use.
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

        // SAFETY: The payload and destination are separate live arrays.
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
        // SAFETY: The config storage and any codec array live through this call.
        let h = unsafe { qa_signal_new(&cfg) };
        let url = CString::new("wss://sfu.example:443").unwrap();
        let cid = CString::new("default:probe").unwrap();
        let tok = b"jwt";
        assert_eq!(
            // SAFETY: The test owns the handle and keeps join arguments live through the call.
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
        // SAFETY: The handle is live and the command slot is writable.
        while unsafe { qa_signal_poll_command(h, cmd.as_mut_ptr()) } != QA_SIGNAL_CMD_NONE {
            // SAFETY: The preceding ABI call initialized this output.
            let c = unsafe { cmd.assume_init_ref() };
            if c.kind == QA_SIGNAL_CMD_DIAL {
                link_id = c.link_id;
            }
        }
        // SAFETY: The test owns the live handle for this call.
        unsafe { qa_signal_on_link_connected(h, link_id, 5) };
        // SAFETY: The handle is live and the command slot is writable.
        while unsafe { qa_signal_poll_command(h, cmd.as_mut_ptr()) } != QA_SIGNAL_CMD_NONE {}
        // Drain prior state_changed events so Attached is at the front of event_queue.
        let mut drain_buf = [0 as c_char; 512];
        // SAFETY: The test lends a writable event buffer or probes with null.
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
        // SAFETY: The message storage stays live for the call.
        unsafe { qa_signal_on_ws_message(h, link_id, raw.as_ptr(), raw.len(), 10) };

        // Null-buffer probe with large cap must NOT pop or drop the event.
        // SAFETY: The test lends a writable event buffer or probes with null.
        let ev_len = unsafe { qa_signal_poll_event(h, core::ptr::null_mut(), usize::MAX) };
        assert!(ev_len > 0);
        // Undersized probe must NOT pop or drop the event.
        let mut tiny_ev = [0 as c_char; 4];
        assert_eq!(
            // SAFETY: The test lends a writable event buffer or probes with null.
            unsafe { qa_signal_poll_event(h, tiny_ev.as_mut_ptr(), tiny_ev.len()) },
            ev_len
        );
        // Properly sized buffer receives the exact event (state_changed connecting -> attached).
        let mut ev_buf = vec![0 as c_char; ev_len + 1];
        assert_eq!(
            // SAFETY: The test lends a writable event buffer or probes with null.
            unsafe { qa_signal_poll_event(h, ev_buf.as_mut_ptr(), ev_buf.len()) },
            ev_len
        );
        // SAFETY: A successful poll wrote a terminator within this buffer.
        let ev_str = unsafe { CStr::from_ptr(ev_buf.as_ptr()) }.to_str().unwrap();
        assert!(
            ev_str.contains("\"type\":\"state_changed\"") && ev_str.contains("\"to\":\"attached\""),
            "{ev_str}"
        );
        // Next event is the attached event.
        // SAFETY: The test lends a writable event buffer or probes with null.
        let att_len = unsafe { qa_signal_poll_event(h, core::ptr::null_mut(), usize::MAX) };
        assert!(att_len > 0);
        let mut att_buf = vec![0 as c_char; att_len + 1];
        assert_eq!(
            // SAFETY: The test lends a writable event buffer or probes with null.
            unsafe { qa_signal_poll_event(h, att_buf.as_mut_ptr(), att_buf.len()) },
            att_len
        );
        // SAFETY: A successful poll wrote a terminator within this buffer.
        let att_str = unsafe { CStr::from_ptr(att_buf.as_ptr()) }
            .to_str()
            .unwrap();
        assert!(att_str.contains("\"type\":\"attached\""), "{att_str}");

        // Feed tunneled RTP datagram on FLOW_RTP (0).
        let mut frame = [0u8; 17];
        frame[0] = 0; // FLOW_RTP
        frame[1] = 0x80;
        frame[2] = 111;
        // SAFETY: The message storage stays live for the call.
        unsafe { qa_signal_on_ws_message(h, link_id, frame.as_ptr(), frame.len(), 15) };

        // Null-buffer and undersized probes must return required length AND preserve the frame.
        let mut out_link = 99u32;
        assert_eq!(
            // SAFETY: The test supplies writable outputs or a null probe.
            unsafe { qa_signal_poll_tunneled_media(h, &mut out_link, core::ptr::null_mut(), 1500) },
            frame.len()
        );
        assert_eq!(out_link, 99);
        let mut tiny = [0u8; 4];
        assert_eq!(
            // SAFETY: The test supplies writable outputs or a null probe.
            unsafe {
                qa_signal_poll_tunneled_media(h, &mut out_link, tiny.as_mut_ptr(), tiny.len())
            },
            frame.len()
        );
        assert_eq!(out_link, 99);
        let mut full = [0u8; 64];
        assert_eq!(
            // SAFETY: The test supplies writable outputs or a null probe.
            unsafe {
                qa_signal_poll_tunneled_media(h, &mut out_link, full.as_mut_ptr(), full.len())
            },
            frame.len()
        );
        assert_eq!(out_link, link_id);
        assert_eq!(&full[..frame.len()], &frame);

        // active_media_link_id matches attached link_id without allocating.
        // SAFETY: The test owns the live handle for this call.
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
        // SAFETY: The test lends live track and health records.
        assert!(unsafe { qa_signal_send_stats(h, 1, false, &track, 1, &health) });

        // cmd_queue stays bounded at MAX_PENDING_EVENTS.
        for _ in 0..(MAX_PENDING_EVENTS + 50) {
            // SAFETY: The test owns the handle exclusively between calls.
            push_cmd(
                &mut unsafe { &mut *h }.cmd_queue,
                FfiCmd::CustomEvent(Vec::new()),
            );
        }
        // SAFETY: The test still owns the live handle.
        assert_eq!(unsafe { &*h }.cmd_queue.len(), MAX_PENDING_EVENTS);

        // Misaligned config pointer is rejected safely.
        let misaligned = core::ptr::from_ref(&cfg)
            .cast::<u8>()
            .wrapping_add(1)
            .cast::<QASignalConfig>();
        // SAFETY: Alignment is rejected before the config prefix is read.
        assert!(unsafe { qa_signal_new(misaligned) }.is_null());

        // Undersized struct_size is rejected before forming a reference.
        let mut small = [0u32; 2];
        small[0] = 4;
        // SAFETY: The config storage and any codec array live through this call.
        assert!(unsafe { qa_signal_new(small.as_ptr().cast::<QASignalConfig>()) }.is_null());

        // Overlapping dg and out in qa_signal_classify_datagram is rejected safely.
        let mut dg_out = [0u8; core::mem::size_of::<QASignalDatagramResult>() + 16];
        let out_ptr = dg_out.as_mut_ptr().cast::<QASignalDatagramResult>();
        let dg_ptr = dg_out.as_ptr();
        assert_eq!(
            // SAFETY: The datagram and result storage remain live throughout classification.
            unsafe { qa_signal_classify_datagram(h, link_id, dg_ptr, 16, out_ptr) },
            QA_SIGNAL_DG_NONE
        );

        // SAFETY: The test releases its handle once after the last use.
        unsafe { qa_signal_free(h) };
    }

    #[test]
    fn null_handle_returns_minus_one_before_count_bounds() {
        // SAFETY: Both calls pass a null handle and must return -1 before reading arrays.
        assert_eq!(
            unsafe { qa_signal_publish(core::ptr::null_mut(), core::ptr::null(), 17, 0) },
            -1
        );
        // SAFETY: Both calls pass a null handle and must return -1 before reading arrays.
        assert_eq!(
            unsafe { qa_signal_subscribe(core::ptr::null_mut(), core::ptr::null(), 257, 0) },
            -1
        );
    }

    #[test]
    fn push_event_evicts_state_delta_and_snapshot_before_attached() {
        let mut sig = QASignal {
            cfg_template: EngineConfig::default(),
            eng: None,
            last_tracks: Vec::new(),
            pending_subs: None,
            pending_path: None,
            cmd_queue: VecDeque::new(),
            event_queue: VecDeque::new(),
            last_cmd_buf: Vec::new(),
        };
        push_event(
            &mut sig.event_queue,
            EventPriority::Critical,
            "{\"type\":\"attached\",\"session_id\":\"s1\"}".into(),
        );
        push_event(
            &mut sig.event_queue,
            EventPriority::Snapshot,
            "{\"type\":\"state_snapshot\",\"epoch\":1}".into(),
        );
        for i in 0..(MAX_PENDING_EVENTS - 2) {
            push_event(
                &mut sig.event_queue,
                EventPriority::Delta,
                alloc::format!("{{\"type\":\"state_delta\",\"version\":{i}}}"),
            );
        }
        assert_eq!(sig.event_queue.len(), MAX_PENDING_EVENTS);

        // Overflow must evict state_delta first, leaving attached and state_snapshot intact.
        push_event(
            &mut sig.event_queue,
            EventPriority::StateChanged,
            "{\"type\":\"state_changed\",\"to\":\"attached\"}".into(),
        );
        assert_eq!(sig.event_queue.len(), MAX_PENDING_EVENTS);
        assert!(sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"attached\"")));
        assert!(sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"state_snapshot\"")));

        // Drain all state_delta entries by pushing non-evictable events, then confirm
        // state_snapshot is evicted before attached.
        for _ in 0..(MAX_PENDING_EVENTS - 3) {
            push_event(
                &mut sig.event_queue,
                EventPriority::Critical,
                "{\"type\":\"closed\",\"code\":0}".into(),
            );
        }
        assert_eq!(sig.event_queue.len(), MAX_PENDING_EVENTS);
        assert!(sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"attached\"")));
        assert!(sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"state_snapshot\"")));
        assert!(!sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"state_delta\"")));

        // One more overflow with no state_delta left must evict state_snapshot, not attached.
        push_event(
            &mut sig.event_queue,
            EventPriority::Critical,
            "{\"type\":\"closed\",\"code\":1}".into(),
        );
        assert_eq!(sig.event_queue.len(), MAX_PENDING_EVENTS);
        assert!(sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"attached\"")));
        assert!(!sig
            .event_queue
            .iter()
            .any(|(_, e)| e.contains("\"type\":\"state_snapshot\"")));
    }

    #[test]
    fn push_event_drops_delta_when_full_and_uses_explicit_priority() {
        let mut queue = VecDeque::new();
        // Error payload containing "\"type\":\"state_delta\"" must stay Critical.
        push_event(
            &mut queue,
            EventPriority::Critical,
            "{\"type\":\"error\",\"message\":\"saw \\\"type\\\":\\\"state_delta\\\"\"}".into(),
        );
        for i in 1..MAX_PENDING_EVENTS {
            push_event(
                &mut queue,
                EventPriority::StateChanged,
                alloc::format!("{{\"type\":\"state_changed\",\"seq\":{i}}}"),
            );
        }
        assert_eq!(queue.len(), MAX_PENDING_EVENTS);

        // Incoming Delta is dropped immediately without evicting StateChanged or Critical.
        push_event(
            &mut queue,
            EventPriority::Delta,
            "{\"type\":\"state_delta\",\"version\":999}".into(),
        );
        assert_eq!(queue.len(), MAX_PENDING_EVENTS);
        assert!(queue.iter().any(|(p, _)| *p == EventPriority::Critical));
        assert!(!queue.iter().any(|(p, _)| *p == EventPriority::Delta));

        // Incoming Snapshot must not evict higher-priority StateChanged.
        push_event(
            &mut queue,
            EventPriority::Snapshot,
            "{\"type\":\"state_snapshot\",\"epoch\":2}".into(),
        );
        assert_eq!(queue.len(), MAX_PENDING_EVENTS);
        assert!(!queue.iter().any(|(p, _)| *p == EventPriority::Snapshot));

        // Critical overflow evicts StateChanged, never the Critical error message.
        push_event(
            &mut queue,
            EventPriority::Critical,
            "{\"type\":\"closed\",\"code\":0}".into(),
        );
        assert_eq!(
            queue
                .iter()
                .filter(|(p, _)| *p == EventPriority::Critical)
                .count(),
            2
        );
        assert!(queue.iter().any(|(_, e)| e.contains("\"type\":\"error\"")));
    }

    #[test]
    fn push_event_delta_evicts_oldest_delta_when_queue_full_of_deltas() {
        let mut queue = VecDeque::new();
        for i in 0..MAX_PENDING_EVENTS {
            push_event(
                &mut queue,
                EventPriority::Delta,
                alloc::format!("{{\"type\":\"state_delta\",\"version\":{i}}}"),
            );
        }
        assert_eq!(queue.len(), MAX_PENDING_EVENTS);
        push_event(
            &mut queue,
            EventPriority::Delta,
            alloc::format!("{{\"type\":\"state_delta\",\"version\":{MAX_PENDING_EVENTS}}}"),
        );
        assert_eq!(queue.len(), MAX_PENDING_EVENTS);
        assert!(queue
            .front()
            .is_some_and(|(_, e)| e.contains("\"version\":1}")));
        assert!(queue.back().is_some_and(|(_, e)| {
            e.contains(&alloc::format!("\"version\":{MAX_PENDING_EVENTS}}}"))
        }));
    }

    #[test]
    fn push_cmd_evicts_custom_event_before_lifecycle_cmd() {
        let mut sig = QASignal {
            cfg_template: EngineConfig::default(),
            eng: None,
            last_tracks: Vec::new(),
            pending_subs: None,
            pending_path: None,
            cmd_queue: VecDeque::new(),
            event_queue: VecDeque::new(),
            last_cmd_buf: Vec::new(),
        };
        push_cmd(
            &mut sig.cmd_queue,
            FfiCmd::Engine(EngineCommand::CloseLink { link_id: 7 }),
        );
        for i in 0..(MAX_PENDING_EVENTS + 8) {
            push_cmd(
                &mut sig.cmd_queue,
                FfiCmd::CustomEvent(vec![1, b'x', i as u8]),
            );
        }
        assert_eq!(sig.cmd_queue.len(), MAX_PENDING_EVENTS);
        assert!(sig
            .cmd_queue
            .iter()
            .any(|c| matches!(c, FfiCmd::Engine(EngineCommand::CloseLink { link_id: 7 }))));

        push_cmd(
            &mut sig.cmd_queue,
            FfiCmd::Engine(EngineCommand::CloseLink { link_id: 8 }),
        );
        assert_eq!(sig.cmd_queue.len(), MAX_PENDING_EVENTS);
        assert!(sig
            .cmd_queue
            .iter()
            .any(|c| matches!(c, FfiCmd::Engine(EngineCommand::CloseLink { link_id: 7 }))));
        assert!(sig
            .cmd_queue
            .iter()
            .any(|c| matches!(c, FfiCmd::Engine(EngineCommand::CloseLink { link_id: 8 }))));
    }

    #[test]
    fn pre_join_network_path_ignores_stale_offline_for_other_network() {
        let cfg = QASignalConfig {
            struct_size: core::mem::size_of::<QASignalConfig>() as u32,
            transport_mode: 0,
            include_metadata: false,
            e2ee: false,
            allow_cross_host_migrate: false,
            has_token_provider: false,
            wants_state_snapshots: true,
            wants_state_deltas: false,
            _pad: [0; 2],
            reconnect_backoff_ms: 100,
            max_backoff_ms: 500,
            max_retries: 0,
            attach_timeout_ms: 1000,
            token_timeout_ms: 1000,
            _pad2: 0,
            codecs: core::ptr::null(),
            codecs_len: 0,
        };
        // SAFETY: `cfg` is a valid initialized struct for the call duration.
        let h = unsafe { qa_signal_new(&cfg) };
        assert!(!h.is_null());
        let net_new = c"101";
        let net_old = c"100";
        // SAFETY: `h` is live and C strings are valid NUL-terminated literals.
        unsafe {
            qa_signal_network_path(h, true, net_new.as_ptr(), core::ptr::null(), 10);
            qa_signal_network_path(h, false, net_old.as_ptr(), core::ptr::null(), 11);
            let st = &*h;
            assert_eq!(
                st.pending_path.as_ref().map(|(o, n, _)| (*o, n.as_str())),
                Some((true, "101"))
            );
            qa_signal_free(h);
        }
    }

    #[test]
    fn snapshot_delta_without_snapshot_gets_snapshot_priority() {
        let cfg = QASignalConfig {
            struct_size: core::mem::size_of::<QASignalConfig>() as u32,
            transport_mode: 3, // WS
            include_metadata: false,
            e2ee: false,
            allow_cross_host_migrate: false,
            has_token_provider: false,
            wants_state_snapshots: false,
            wants_state_deltas: true,
            _pad: [0; 2],
            reconnect_backoff_ms: 100,
            max_backoff_ms: 500,
            max_retries: 0,
            attach_timeout_ms: 1000,
            token_timeout_ms: 1000,
            _pad2: 0,
            codecs: core::ptr::null(),
            codecs_len: 0,
        };
        // SAFETY: `cfg` is a valid initialized struct for the call duration.
        let h = unsafe { qa_signal_new(&cfg) };
        let url = CString::new("wss://sfu.example:443").unwrap();
        let cid = CString::new("default:snap-delta").unwrap();
        let tok = b"jwt";
        // SAFETY: `h` and all arguments remain live for the duration of each FFI call.
        unsafe {
            assert_eq!(
                qa_signal_join(
                    h,
                    url.as_ptr(),
                    cid.as_ptr(),
                    tok.as_ptr(),
                    tok.len(),
                    core::ptr::null(),
                    0
                ),
                0
            );
            let mut cmd = core::mem::MaybeUninit::<QASignalCommand>::uninit();
            let mut link_id = 0u32;
            while qa_signal_poll_command(h, cmd.as_mut_ptr()) != QA_SIGNAL_CMD_NONE {
                let c = cmd.assume_init_ref();
                if c.kind == QA_SIGNAL_CMD_DIAL {
                    link_id = c.link_id;
                }
            }
            qa_signal_on_link_connected(h, link_id, 5);
            let mut att = Vec::new();
            media_signal::proto::SfuEvent::Attached(media_signal::proto::Attached {
                session_id: "s-sd".into(),
                self_participant_id: 1,
                epoch: 1,
                ..Default::default()
            })
            .encode_frame_into(&mut att)
            .unwrap();
            qa_signal_on_ws_message(h, link_id, att.as_ptr(), att.len(), 10);

            // Fill event_queue to capacity with regular deltas.
            let st = &mut *h;
            st.event_queue.clear();
            for i in 0..MAX_PENDING_EVENTS {
                push_event(
                    &mut st.event_queue,
                    EventPriority::Delta,
                    alloc::format!("{{\"type\":\"state_delta\",\"version\":{i}}}"),
                );
            }

            // Deliver a CallState snapshot (snapshot: None, delta: Some(d) with d.is_snapshot == true).
            let mut cs = Vec::new();
            media_signal::proto::SfuEvent::CallState(media_signal::proto::CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                ..Default::default()
            })
            .encode_frame_into(&mut cs)
            .unwrap();
            qa_signal_on_ws_message(h, link_id, cs.as_ptr(), cs.len(), 20);

            let st = &*h;
            assert_eq!(st.event_queue.len(), MAX_PENDING_EVENTS);
            assert!(
                st.event_queue
                    .iter()
                    .any(|(p, e)| *p == EventPriority::Snapshot
                        && e.contains("\"is_snapshot\":true")),
                "is_snapshot state_delta must be classified as EventPriority::Snapshot and evict a Delta"
            );
            qa_signal_free(h);
        }
    }
}
