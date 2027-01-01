//! Flat `#![no_std]` linear-memory WASM ABI over `media_signal::SignalEngine`.
//!
//! Single-owner per handle. Zero JSON parser in WASM: JS encodes structured inputs
//! (`publish`, `subscribe`, config) as compact little-endian binary records and
//! reads emitted events as JSON (formatted by the shared `media_signal::json` module)
//! or raw binary frames via `mw_signal_out_ptr` / `mw_signal_meta_ptr`.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem::size_of;
use core::str;

use media_signal::engine::{
    EngineCommand, EngineConfig, EngineEvent, InboundDatagram, SignalEngine, TransportKind,
    TransportMode,
};
use media_signal::json;
use media_signal::proto::{
    CloseCode, CodecId, Encoding, Layer, Track, TrackSubscription, TrackType,
};
use media_signal::ClientState;

use crate::{opt_slice, opt_slice_mut, ranges_overlap, MAX_ALLOC_BYTES, MW_ERR_INVALID_ARG, MW_OK};

pub const MW_SIG_CMD_NONE: i32 = 0;
pub const MW_SIG_CMD_DIAL: i32 = 1;
pub const MW_SIG_CMD_SEND_STREAM: i32 = 2;
pub const MW_SIG_CMD_SEND_UNI_STREAM: i32 = 3;
pub const MW_SIG_CMD_SEND_DATAGRAM: i32 = 4;
pub const MW_SIG_CMD_CLOSE_LINK: i32 = 5;
pub const MW_SIG_CMD_REQUEST_TOKEN: i32 = 6;

pub const MW_SIG_EV_NONE: i32 = 0;
pub const MW_SIG_EV_JSON: i32 = 1;
pub const MW_SIG_EV_CUSTOM_EVENT: i32 = 2;

pub const MW_SIG_DGRAM_NONE: i32 = 0;
pub const MW_SIG_DGRAM_RTP: i32 = 1;
pub const MW_SIG_DGRAM_RTCP: i32 = 2;
pub const MW_SIG_DGRAM_STATS: i32 = 3;
pub const MW_SIG_DGRAM_CUSTOM_EVENT: i32 = 4;

const META_SLOTS: usize = 16;

pub struct MwSignal {
    eng: SignalEngine,
    out_buf: Vec<u8>,
    flow_buf: Vec<u8>,
    meta: [u32; META_SLOTS],
}

#[inline]
fn read_u8(buf: &[u8], off: &mut usize) -> Option<u8> {
    let b = *buf.get(*off)?;
    *off += 1;
    Some(b)
}

#[inline]
fn read_u16(buf: &[u8], off: &mut usize) -> Option<u16> {
    let end = off.checked_add(2)?;
    let s = buf.get(*off..end)?;
    *off = end;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn read_u32(buf: &[u8], off: &mut usize) -> Option<u32> {
    let end = off.checked_add(4)?;
    let s = buf.get(*off..end)?;
    *off = end;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_u64(buf: &[u8], off: &mut usize) -> Option<u64> {
    let end = off.checked_add(8)?;
    let s = buf.get(*off..end)?;
    *off = end;
    Some(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

#[inline]
fn read_str<'a>(buf: &'a [u8], off: &mut usize) -> Option<&'a str> {
    let n = read_u16(buf, off)? as usize;
    let end = off.checked_add(n)?;
    let s = buf.get(*off..end)?;
    *off = end;
    str::from_utf8(s).ok()
}

#[inline]
unsafe fn in_bytes<'a>(h: *const MwSignal, ptr: *const u8, len: usize) -> Option<&'a [u8]> {
    if len > MAX_ALLOC_BYTES || ranges_overlap(ptr, len, h.cast::<u8>(), size_of::<MwSignal>()) {
        return None;
    }
    // SAFETY: Caller guarantees `ptr` is valid for `len` initialized bytes and disjoint from `h`.
    unsafe { opt_slice(ptr, len) }
}

#[inline]
unsafe fn in_utf8<'a>(h: *const MwSignal, ptr: *const u8, len: usize) -> Option<&'a str> {
    // SAFETY: Validated non-overlapping, bounded slice.
    let bytes = unsafe { in_bytes(h, ptr, len) }?;
    str::from_utf8(bytes).ok()
}

#[inline]
unsafe fn out_u32s<'a>(h: *const MwSignal, ptr: *mut u32, len: usize) -> Option<&'a mut [u32]> {
    let bytes = len.checked_mul(size_of::<u32>())?;
    if ranges_overlap(
        ptr.cast::<u8>(),
        bytes,
        h.cast::<u8>(),
        size_of::<MwSignal>(),
    ) {
        return None;
    }
    // SAFETY: Caller guarantees `ptr` is valid for `len` aligned writable `u32`s and disjoint from `h`.
    unsafe { opt_slice_mut(ptr, len) }
}

#[inline]
fn transport_mode_from_u32(v: u32) -> TransportMode {
    match v {
        1 => TransportMode::Quic,
        2 => TransportMode::Tcp,
        3 => TransportMode::Ws,
        _ => TransportMode::Auto,
    }
}

#[inline]
fn transport_kind_to_u32(k: TransportKind) -> u32 {
    match k {
        TransportKind::Quic => 1,
        TransportKind::Tcp => 2,
        TransportKind::Ws => 3,
    }
}

#[inline]
fn state_to_u32(s: ClientState) -> i32 {
    match s {
        ClientState::Idle => 0,
        ClientState::Connecting => 1,
        ClientState::Attached => 2,
        ClientState::Handover => 3,
        ClientState::Reconnecting => 4,
        ClientState::Closed => 5,
    }
}

#[inline]
fn close_code_from_u32(v: u32) -> CloseCode {
    CloseCode::from_u32(v)
}

#[inline]
fn codec_from_u32(v: u32) -> CodecId {
    match v {
        1 => CodecId::Opus,
        2 => CodecId::Pcmu,
        3 => CodecId::Pcma,
        4 => CodecId::H264,
        5 => CodecId::Vp8,
        6 => CodecId::Vp9,
        7 => CodecId::Av1,
        _ => CodecId::Unspecified,
    }
}

#[inline]
fn codec_to_u32(c: CodecId) -> u32 {
    match c {
        CodecId::Opus => 1,
        CodecId::Pcmu => 2,
        CodecId::Pcma => 3,
        CodecId::H264 => 4,
        CodecId::Vp8 => 5,
        CodecId::Vp9 => 6,
        CodecId::Av1 => 7,
        _ => 0,
    }
}

#[inline]
fn track_type_from_u32(v: u32) -> TrackType {
    match v {
        1 => TrackType::Audio,
        2 => TrackType::Video,
        3 => TrackType::ScreenShare,
        4 => TrackType::ScreenShareAudio,
        _ => TrackType::Unspecified,
    }
}

#[inline]
fn track_type_to_u32(t: TrackType) -> u32 {
    match t {
        TrackType::Audio => 1,
        TrackType::Video => 2,
        TrackType::ScreenShare => 3,
        TrackType::ScreenShareAudio => 4,
        _ => 0,
    }
}

/// Binary layout for `mw_signal_new`:
/// - `u32` flags (bit 0=include_metadata, 1=e2ee, 2=allow_cross_host_migrate,
///   3=has_token_provider, 4=wants_state_snapshots, 5=wants_state_deltas,
///   6=host_selects_transport)
/// - `u32` transport_mode (0=Auto, 1=Quic, 2=Tcp, 3=Ws)
/// - `u32` reconnect_backoff_ms
/// - `u32` max_backoff_ms
/// - `u32` max_retries
/// - `u32` attach_timeout_ms
/// - `u32` token_timeout_ms
/// - `u32` handover_overlap_ms
/// - `u64` jitter_seed
/// - `str16` url
/// - `str16` call_cid
/// - `str16` unified_session_id
/// - `u8` codec_count, followed by `codec_count * u8` CodecId values
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_new(cfg_ptr: *const u8, cfg_len: usize) -> *mut MwSignal {
    if cfg_len > MAX_ALLOC_BYTES {
        return core::ptr::null_mut();
    }
    let Some(buf) = (unsafe { opt_slice(cfg_ptr, cfg_len) }) else {
        return core::ptr::null_mut();
    };
    let mut off = 0usize;
    let (
        Some(flags),
        Some(tmode),
        Some(reconnect_backoff_ms),
        Some(max_backoff_ms),
        Some(max_retries),
        Some(attach_timeout_ms),
        Some(token_timeout_ms),
        Some(handover_overlap_ms),
        Some(jitter_seed),
        Some(url),
        Some(call_cid),
        Some(usid),
        Some(codec_cnt),
    ) = (
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u32(buf, &mut off),
        read_u64(buf, &mut off),
        read_str(buf, &mut off),
        read_str(buf, &mut off),
        read_str(buf, &mut off),
        read_u8(buf, &mut off),
    )
    else {
        return core::ptr::null_mut();
    };
    let mut codecs = Vec::with_capacity(codec_cnt as usize);
    for _ in 0..codec_cnt {
        let Some(c) = read_u8(buf, &mut off) else {
            return core::ptr::null_mut();
        };
        codecs.push(codec_from_u32(c as u32));
    }
    let cfg = EngineConfig {
        url: String::from(url),
        call_cid: String::from(call_cid),
        unified_session_id: String::from(usid),
        transport_mode: transport_mode_from_u32(tmode),
        include_metadata: (flags & (1 << 0)) != 0,
        e2ee: (flags & (1 << 1)) != 0,
        allow_cross_host_migrate: (flags & (1 << 2)) != 0,
        has_token_provider: (flags & (1 << 3)) != 0,
        wants_state_snapshots: (flags & (1 << 4)) != 0,
        wants_state_deltas: (flags & (1 << 5)) != 0,
        reconnect_backoff_ms: reconnect_backoff_ms as u64,
        max_backoff_ms: max_backoff_ms as u64,
        max_retries,
        attach_timeout_ms: attach_timeout_ms as u64,
        token_timeout_ms: token_timeout_ms as u64,
        handover_overlap_ms: handover_overlap_ms as u64,
        jitter_seed,
        host_selects_transport: (flags & (1 << 6)) != 0,
        codecs,
    };
    let Ok(eng) = SignalEngine::new(cfg) else {
        return core::ptr::null_mut();
    };
    Box::into_raw(Box::new(MwSignal {
        eng,
        out_buf: Vec::with_capacity(4096),
        flow_buf: Vec::with_capacity(1500),
        meta: [0u32; META_SLOTS],
    }))
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_free(h: *mut MwSignal) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Caller passes a live handle returned by mw_signal_new exactly once.
    drop(unsafe { Box::from_raw(h) });
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_out_ptr(h: *const MwSignal) -> *const u8 {
    if h.is_null() || !h.is_aligned() {
        return core::ptr::null();
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (*h).out_buf.as_ptr() }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_out_len(h: *const MwSignal) -> usize {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (*h).out_buf.len() }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_meta_ptr(h: *const MwSignal) -> *const u32 {
    if h.is_null() || !h.is_aligned() {
        return core::ptr::null();
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (*h).meta.as_ptr() }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_state(h: *const MwSignal) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: Non-null, aligned, live handle.
    state_to_u32(unsafe { (*h).eng.state() })
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_generation(h: *const MwSignal) -> u32 {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (*h).eng.generation() }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_active_transport(h: *const MwSignal) -> u32 {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (*h).eng.active_transport() }.map_or(0, transport_kind_to_u32)
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_active_link_id(h: *const MwSignal) -> u32 {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (*h).eng.active_media_link_id() }.unwrap_or(0)
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_media_capable(h: *const MwSignal) -> u32 {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    u32::from(unsafe { (*h).eng.media_capable() })
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_next_deadline_ms(h: *const MwSignal, out_ms: *mut u64) -> i32 {
    if h.is_null()
        || !h.is_aligned()
        || out_ms.is_null()
        || !out_ms.is_aligned()
        || ranges_overlap(
            out_ms.cast::<u8>(),
            size_of::<u64>(),
            h.cast::<u8>(),
            size_of::<MwSignal>(),
        )
    {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: Non-null, aligned, live handle and disjoint output slot.
    match unsafe { (*h).eng.next_deadline_ms() } {
        Some(ms) => {
            unsafe { *out_ms = ms };
            1
        }
        None => 0,
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_join(
    h: *mut MwSignal,
    tok_ptr: *const u8,
    tok_len: usize,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let init_tok = if tok_len == 0 {
        None
    } else {
        let Some(bytes) = (unsafe { in_bytes(h, tok_ptr, tok_len) }) else {
            return MW_ERR_INVALID_ARG;
        };
        Some(bytes.to_vec())
    };
    // SAFETY: Valid unique handle.
    match unsafe { (*h).eng.join(init_tok, now_ms) } {
        Ok(()) => MW_OK,
        Err(media_signal::SignalError::ClientClosed) => -2,
        Err(_) => MW_ERR_INVALID_ARG,
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_supply_token(
    h: *mut MwSignal,
    req_id_lo: u32,
    req_id_hi: u32,
    tok_ptr: *const u8,
    tok_len: usize,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(bytes) = (unsafe { in_bytes(h, tok_ptr, tok_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    let req_id = u64::from(req_id_lo) | (u64::from(req_id_hi) << 32);
    // SAFETY: Valid unique handle.
    i32::from(unsafe { (*h).eng.supply_token(req_id, bytes.to_vec(), now_ms) })
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_fail_token(
    h: *mut MwSignal,
    req_id_lo: u32,
    req_id_hi: u32,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let req_id = u64::from(req_id_lo) | (u64::from(req_id_hi) << 32);
    // SAFETY: Valid unique handle.
    i32::from(unsafe { (*h).eng.fail_token(req_id, now_ms) })
}

/// Binary layout for `mw_signal_publish`:
/// - `u16` track_count
/// - For each track:
///   - `u32` track_id, `u8` track_type, `u8` flags (bit 0=muted, bit 1=paused)
///   - `u8` encoding_count, each: `u8` codec, `u8` payload_type, `u8` rtx_pt, `u8` red_pt,
///     `u32` clock_rate, `u8` channels, `u8` dtx, `str16` fmtp
///   - `u8` layer_count, each: `u32` ssrc, `u32` rtx_ssrc, `u32` width, `u32` height, `u32` fps,
///     `u32` max_bitrate, `u8` inactive, `str16` rid
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_publish(h: *mut MwSignal, ptr: *const u8, len: usize) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(buf) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    let mut off = 0usize;
    let Some(cnt) = read_u16(buf, &mut off) else {
        return MW_ERR_INVALID_ARG;
    };
    let mut tracks = Vec::with_capacity(cnt as usize);
    for _ in 0..cnt {
        let (Some(track_id), Some(tt), Some(flags), Some(enc_cnt)) = (
            read_u32(buf, &mut off),
            read_u8(buf, &mut off),
            read_u8(buf, &mut off),
            read_u8(buf, &mut off),
        ) else {
            return MW_ERR_INVALID_ARG;
        };
        let mut encodings = Vec::with_capacity(enc_cnt as usize);
        for _ in 0..enc_cnt {
            let (
                Some(codec),
                Some(pt),
                Some(rtx_pt),
                Some(red_pt),
                Some(clock_rate),
                Some(channels),
                Some(dtx),
                Some(fmtp),
            ) = (
                read_u8(buf, &mut off),
                read_u8(buf, &mut off),
                read_u8(buf, &mut off),
                read_u8(buf, &mut off),
                read_u32(buf, &mut off),
                read_u8(buf, &mut off),
                read_u8(buf, &mut off),
                read_str(buf, &mut off),
            )
            else {
                return MW_ERR_INVALID_ARG;
            };
            encodings.push(Encoding {
                codec: codec_from_u32(codec as u32),
                payload_type: pt as u32,
                rtx_payload_type: rtx_pt as u32,
                red_payload_type: red_pt as u32,
                clock_rate,
                channels: channels as u32,
                dtx: dtx != 0,
                fmtp: String::from(fmtp),
            });
        }
        let Some(lay_cnt) = read_u8(buf, &mut off) else {
            return MW_ERR_INVALID_ARG;
        };
        let mut layers = Vec::with_capacity(lay_cnt as usize);
        for _ in 0..lay_cnt {
            let (
                Some(ssrc),
                Some(rtx_ssrc),
                Some(width),
                Some(height),
                Some(fps_bits),
                Some(max_bitrate),
                Some(inactive),
                Some(rid),
            ) = (
                read_u32(buf, &mut off),
                read_u32(buf, &mut off),
                read_u32(buf, &mut off),
                read_u32(buf, &mut off),
                read_u32(buf, &mut off),
                read_u32(buf, &mut off),
                read_u8(buf, &mut off),
                read_str(buf, &mut off),
            )
            else {
                return MW_ERR_INVALID_ARG;
            };
            layers.push(Layer {
                ssrc,
                rtx_ssrc,
                width,
                height,
                fps: fps_bits,
                max_bitrate_bps: max_bitrate,
                inactive: inactive != 0,
                rid: String::from(rid),
            });
        }
        let t = Track {
            track_id,
            track_type: track_type_from_u32(tt as u32),
            muted: (flags & 1) != 0,
            paused: (flags & 2) != 0,
            encodings,
            layers,
        };
        tracks.push(t);
    }
    // SAFETY: Valid unique handle.
    match unsafe { (*h).eng.publish(tracks) } {
        Ok(()) => MW_OK,
        Err(_) => MW_ERR_INVALID_ARG,
    }
}

/// Binary layout for `mw_signal_subscribe`:
/// - `u16` sub_count
/// - For each subscription:
///   - `u8` mode (0=participant, 1=session)
///   - `u32` participant_id, `u32` track_id, `u8` track_type,
///     `u32` width, `u32` height, `u32` max_fps, `str16` session_id, `str16` rid
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_subscribe(h: *mut MwSignal, ptr: *const u8, len: usize) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(buf) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    let mut off = 0usize;
    let Some(cnt) = read_u16(buf, &mut off) else {
        return MW_ERR_INVALID_ARG;
    };
    let mut subs = Vec::with_capacity(cnt as usize);
    for _ in 0..cnt {
        let (
            Some(mode),
            Some(pid),
            Some(tid),
            Some(tt),
            Some(width),
            Some(height),
            Some(max_fps),
            Some(sid),
            Some(rid),
        ) = (
            read_u8(buf, &mut off),
            read_u32(buf, &mut off),
            read_u32(buf, &mut off),
            read_u8(buf, &mut off),
            read_u32(buf, &mut off),
            read_u32(buf, &mut off),
            read_u32(buf, &mut off),
            read_str(buf, &mut off),
            read_str(buf, &mut off),
        )
        else {
            return MW_ERR_INVALID_ARG;
        };
        let mut s = TrackSubscription {
            track_type: track_type_from_u32(tt as u32),
            width,
            height,
            max_fps,
            rid: String::from(rid),
            ..TrackSubscription::default()
        };
        if mode == 1 {
            s.session_id = String::from(sid);
        } else {
            s.participant_id = pid;
            s.track_id = tid;
        }
        subs.push(s);
    }
    // SAFETY: Valid unique handle.
    match unsafe { (*h).eng.subscribe(subs) } {
        Ok(()) => MW_OK,
        Err(_) => MW_ERR_INVALID_ARG,
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_url(h: *mut MwSignal) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: Valid unique handle.
    let s = unsafe { &mut *h };
    s.out_buf.clear();
    s.out_buf.extend_from_slice(s.eng.active_url().as_bytes());
    s.out_buf.len() as i32
}

/// Send QST1 stats through `SignalEngine::send_stats`.
/// Each track record is 32 bytes LE: 8 x `u32` (track_id, source_epoch, played_ms,
/// concealed_ms, underruns, buffer_ms, packets_lost, packets_recovered).
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_send_stats(
    h: *mut MwSignal,
    seq: u64,
    is_final: u32,
    tracks_ptr: *const u8,
    tracks_len: usize,
    max_glitch_ms: u32,
    uplink_drops: u32,
) -> i32 {
    if h.is_null() || !h.is_aligned() || tracks_len % 32 != 0 {
        return MW_ERR_INVALID_ARG;
    }
    let Some(bytes) = (unsafe { in_bytes(h, tracks_ptr, tracks_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    let count = tracks_len / 32;
    let mut tracks = Vec::with_capacity(count);
    let mut off = 0usize;
    for _ in 0..count {
        let (
            Some(track_id),
            Some(source_epoch),
            Some(played_ms),
            Some(concealed_ms),
            Some(underruns),
            Some(buffer_ms),
            Some(packets_lost),
            Some(packets_recovered),
        ) = (
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
            read_u32(bytes, &mut off),
        )
        else {
            return MW_ERR_INVALID_ARG;
        };
        tracks.push(media_protocol::framing::TrackRxStats {
            track_id,
            source_epoch,
            played_ms,
            concealed_ms,
            underruns,
            buffer_ms,
            packets_lost,
            packets_recovered,
        });
    }
    let health = media_protocol::framing::AudioHealthStats {
        max_glitch_ms,
        uplink_drops,
    };
    // SAFETY: Valid unique handle.
    match unsafe { (*h).eng.send_stats(seq, is_final != 0, &tracks, health) } {
        Ok(()) => MW_OK,
        Err(_) => MW_ERR_INVALID_ARG,
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_send_event(
    h: *mut MwSignal,
    name_ptr: *const u8,
    name_len: usize,
    data_ptr: *const u8,
    data_len: usize,
    reliable: u32,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(name) = (unsafe { in_utf8(h, name_ptr, name_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    let Some(data) = (unsafe { in_bytes(h, data_ptr, data_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle.
    match unsafe { (*h).eng.send_event(name, data, reliable != 0) } {
        Ok(()) => MW_OK,
        Err(_) => MW_ERR_INVALID_ARG,
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_send_rtp(h: *mut MwSignal, ptr: *const u8, len: usize) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(pkt) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle.
    i32::from(unsafe { (*h).eng.send_rtp(pkt) })
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_send_rtcp(h: *mut MwSignal, ptr: *const u8, len: usize) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(pkt) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle.
    i32::from(unsafe { (*h).eng.send_rtcp(pkt) })
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_on_link_connected_transport(
    h: *mut MwSignal,
    link_id: u32,
    transport: u32,
    now_ms: u64,
) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    let tk = match transport {
        1 => TransportKind::Quic,
        2 => TransportKind::Tcp,
        _ => TransportKind::Ws,
    };
    // SAFETY: Valid unique handle.
    unsafe {
        (*h).eng
            .on_link_connected_with_transport(link_id, tk, now_ms);
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_on_link_failed(
    h: *mut MwSignal,
    link_id: u32,
    code: u32,
    now_ms: u64,
) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe {
        (*h).eng
            .on_link_failed(link_id, close_code_from_u32(code), now_ms);
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_on_link_message(
    h: *mut MwSignal,
    link_id: u32,
    ptr: *const u8,
    len: usize,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(bytes) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.on_link_message(link_id, bytes, now_ms) };
    MW_OK
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_on_link_uni_frame(
    h: *mut MwSignal,
    link_id: u32,
    ptr: *const u8,
    len: usize,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(bytes) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.on_link_uni_frame(link_id, bytes, now_ms) };
    MW_OK
}

/// Classify an inbound flow payload without requiring the host to prepend the flow byte.
/// Updates draining overlap counters and advances due timers (such as early draining retire).
/// Returns `MW_SIG_DGRAM_*`. On `MW_SIG_DGRAM_STATS`, `out_buf` contains compact UTF-8 JSON.
/// On `MW_SIG_DGRAM_CUSTOM_EVENT`, `out_buf` contains `[u8 name_len][name][data]`.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_on_flow(
    h: *mut MwSignal,
    link_id: u32,
    flow: u8,
    ptr: *const u8,
    len: usize,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(body) = (unsafe { in_bytes(h, ptr, len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle and non-overlapping bounded body slice.
    let s = unsafe { &mut *h };
    s.out_buf.clear();
    s.flow_buf.clear();
    s.flow_buf.push(flow);
    s.flow_buf.extend_from_slice(body);
    let kind = match s.eng.classify_datagram_no_event(link_id, &s.flow_buf) {
        Some(InboundDatagram::Rtp { .. }) => MW_SIG_DGRAM_RTP,
        Some(InboundDatagram::Rtcp { .. }) => MW_SIG_DGRAM_RTCP,
        Some(InboundDatagram::Stats {
            seq,
            is_final,
            tracks,
            health,
            ..
        }) => {
            let mut w = json::JsonWriter::with_capacity(128 + tracks.len() * 128);
            w.begin_obj();
            w.kv_u64("seq", seq);
            w.kv_bool("is_final", is_final);
            w.key("tracks");
            w.begin_arr();
            for tr in &tracks {
                w.begin_obj();
                w.kv_u32("track_id", tr.track_id);
                w.kv_u32("source_epoch", tr.source_epoch);
                w.kv_u32("played_ms", tr.played_ms);
                w.kv_u32("concealed_ms", tr.concealed_ms);
                w.kv_u32("underruns", tr.underruns);
                w.kv_u32("buffer_ms", tr.buffer_ms);
                w.kv_u32("packets_lost", tr.packets_lost);
                w.kv_u32("packets_recovered", tr.packets_recovered);
                w.end_obj();
            }
            w.end_arr();
            w.key("health");
            w.begin_obj();
            w.kv_u32("max_glitch_ms", health.max_glitch_ms);
            w.kv_u32("uplink_drops", health.uplink_drops);
            w.end_obj();
            w.end_obj();
            s.out_buf.extend_from_slice(w.finish().as_bytes());
            MW_SIG_DGRAM_STATS
        }
        Some(InboundDatagram::CustomEvent { event, .. }) => {
            let name = event.name.as_bytes();
            if name.len() <= 255 {
                s.out_buf.push(name.len() as u8);
                s.out_buf.extend_from_slice(name);
                s.out_buf.extend_from_slice(&event.data);
                MW_SIG_DGRAM_CUSTOM_EVENT
            } else {
                MW_SIG_DGRAM_NONE
            }
        }
        None => MW_SIG_DGRAM_NONE,
    };
    if s.eng.next_deadline_ms().is_some_and(|dl| now_ms >= dl) {
        s.eng.poll_timers(now_ms);
    }
    kind
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_network_changed(h: *mut MwSignal, now_ms: u64) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.network_changed(now_ms) };
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_network_path(
    h: *mut MwSignal,
    online: u32,
    net_ptr: *const u8,
    net_len: usize,
    now_ms: u64,
) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    let net = unsafe { in_utf8(h, net_ptr, net_len) }.unwrap_or("");
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.network_path(online != 0, net, None, now_ms) };
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_poll_timers(h: *mut MwSignal, now_ms: u64) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.poll_timers(now_ms) };
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_leave(
    h: *mut MwSignal,
    reason_ptr: *const u8,
    reason_len: usize,
) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    let reason = if reason_len == 0 {
        None
    } else {
        unsafe { in_utf8(h, reason_ptr, reason_len) }
    };
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.leave(reason) };
}

/// Pop next `EngineCommand`. Returns `MW_SIG_CMD_*`.
/// `meta`: `[link_id, transport_kind, req_id_lo, req_id_hi]`.
/// `out_buf`: Dial URL, wire bytes, or token reason UTF-8 bytes.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_poll_command(h: *mut MwSignal) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: Valid unique handle.
    let s = unsafe { &mut *h };
    s.meta.fill(0);
    s.out_buf.clear();
    let Some(cmd) = s.eng.pop_command() else {
        return MW_SIG_CMD_NONE;
    };
    match cmd {
        EngineCommand::Dial {
            link_id,
            transport,
            url,
        } => {
            s.meta[0] = link_id;
            s.meta[1] = transport_kind_to_u32(transport);
            s.out_buf.extend_from_slice(url.as_bytes());
            MW_SIG_CMD_DIAL
        }
        EngineCommand::SendStream {
            link_id,
            transport,
            bytes,
        } => {
            s.meta[0] = link_id;
            s.meta[1] = transport_kind_to_u32(transport);
            s.out_buf.extend_from_slice(&bytes);
            MW_SIG_CMD_SEND_STREAM
        }
        EngineCommand::SendUniStream { link_id, bytes } => {
            s.meta[0] = link_id;
            s.out_buf.extend_from_slice(&bytes);
            MW_SIG_CMD_SEND_UNI_STREAM
        }
        EngineCommand::SendDatagram { link_id, bytes } => {
            s.meta[0] = link_id;
            s.out_buf.extend_from_slice(&bytes);
            MW_SIG_CMD_SEND_DATAGRAM
        }
        EngineCommand::CloseLink { link_id } => {
            s.meta[0] = link_id;
            MW_SIG_CMD_CLOSE_LINK
        }
        EngineCommand::RequestToken {
            req_id,
            link_id,
            reason,
        } => {
            s.meta[0] = link_id;
            s.meta[2] = req_id as u32;
            s.meta[3] = (req_id >> 32) as u32;
            s.out_buf.extend_from_slice(reason.as_bytes());
            MW_SIG_CMD_REQUEST_TOKEN
        }
    }
}

/// Pop next `EngineEvent`.
/// `MW_SIG_EV_JSON`: `out_buf` contains UTF-8 JSON formatted by `media_signal::json`.
/// `MW_SIG_EV_CUSTOM_EVENT`: `out_buf` contains `[u8 name_len][name][data]`.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_poll_event(h: *mut MwSignal) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: Valid unique handle.
    let s = unsafe { &mut *h };
    s.meta.fill(0);
    s.out_buf.clear();
    let Some(ev) = s.eng.pop_event() else {
        return MW_SIG_EV_NONE;
    };
    let json_s = match ev {
        EngineEvent::Attached(info) => json::format_attached_full(&info),
        EngineEvent::CallState { snapshot, delta } => {
            if let Some(d) = delta {
                json::format_state_delta(&d)
            } else if let Some(snap) = snapshot {
                json::format_snapshot(&snap, "state_snapshot")
            } else {
                return MW_SIG_EV_NONE;
            }
        }
        EngineEvent::SessionUpdate(dir) => json::format_session_update(&dir),
        EngineEvent::ConnectionState { from, to } => {
            json::format_state_changed(from.as_str(), to.as_str())
        }
        EngineEvent::Closed(code) => json::format_closed(code),
        EngineEvent::Error { code, message } => json::format_error(code, &message),
        EngineEvent::CustomEvent(ce) => {
            let name = ce.name.as_bytes();
            if name.len() <= 255 {
                s.out_buf.push(name.len() as u8);
                s.out_buf.extend_from_slice(name);
                s.out_buf.extend_from_slice(&ce.data);
                return MW_SIG_EV_CUSTOM_EVENT;
            }
            return MW_SIG_EV_NONE;
        }
    };
    s.out_buf.extend_from_slice(json_s.as_bytes());
    MW_SIG_EV_JSON
}

/// Resolve basic track route for `ssrc` regardless of payload type.
/// Returns `1` on hit (`out[0..5]`: receiver_id, participant_id, track_id, is_rtx, layer_index), `0` on miss.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_resolve_ssrc_basic(
    h: *const MwSignal,
    ssrc: u32,
    out_ptr: *mut u32,
    out_len: usize,
) -> i32 {
    if h.is_null() || !h.is_aligned() || out_len < 5 {
        return MW_ERR_INVALID_ARG;
    }
    let Some(out) = (unsafe { out_u32s(h, out_ptr, 5) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Non-null, aligned, live handle.
    let Some(r) = (unsafe { (*h).eng.resolve_ssrc(ssrc) }) else {
        return 0;
    };
    out[0] = r.receiver_id;
    out[1] = r.participant_id;
    out[2] = r.track_id;
    out[3] = u32::from(r.is_rtx);
    out[4] = r.layer_index;
    1
}

/// Resolve media route for `(ssrc, payload_type)`.
/// Returns `1` on hit (`out[0..8]`: receiver_id, participant_id, track_id, is_rtx, is_red, track_type, codec, layer_index), `0` on miss.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_signal_resolve_ssrc(
    h: *const MwSignal,
    ssrc: u32,
    payload_type: u8,
    out_ptr: *mut u32,
    out_len: usize,
) -> i32 {
    if h.is_null() || !h.is_aligned() || out_len < 8 {
        return MW_ERR_INVALID_ARG;
    }
    let Some(out) = (unsafe { out_u32s(h, out_ptr, 8) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Non-null, aligned, live handle.
    let Some(r) = (unsafe { (*h).eng.resolve_ssrc_media(ssrc, payload_type) }) else {
        return 0;
    };
    out[0] = r.receiver_id;
    out[1] = r.participant_id;
    out[2] = r.track_id;
    out[3] = u32::from(r.is_rtx);
    out[4] = u32::from(r.is_red);
    out[5] = track_type_to_u32(r.track_type);
    out[6] = codec_to_u32(r.codec);
    out[7] = r.layer_index;
    1
}
