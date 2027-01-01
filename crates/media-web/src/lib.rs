//! Tiny `#![no_std]` WebAssembly DSP shim over `media-base`:
//! - Per-source adaptive NetEq-style [`JitterBuffer`] with catch-up mode
//! - WSOLA pitch-synchronous time-scale modification (`compress` / `expand`)
//! - RFC 6464 / PCM RMS [`LevelTracker`] with asymmetric smoothing and speaking hysteresis
//!
//! Threading: every handle is single-owner and not thread-safe. Call all functions
//! for a handle from one serial context.
//!
//! Errors/panics: the `bare` wasm32 build is `#![no_std]` with `dlmalloc` and traps
//! on panic (`core::arch::wasm32::unreachable`). Every entry point validates nulls,
//! alignment, bounds, and overlap before creating slices or mutating state.
#![cfg_attr(all(feature = "bare", target_arch = "wasm32"), no_std)]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::alloc::Layout;
use core::mem::size_of;

use media_base::engine::{compute_rms_finite, SeqUnwrapper, TsUnwrapper};
use media_base::jitter::{JitterBuffer, JitterConfig, Packet, Playout, PlayoutDelay, TimeScale};
use media_base::level::LevelTracker;
use media_base::{tsm, SAMPLE_RATE};

#[cfg(all(feature = "bare", target_arch = "wasm32"))]
mod bare {
    #[global_allocator]
    static ALLOC: dlmalloc::GlobalDlmalloc = dlmalloc::GlobalDlmalloc;

    #[panic_handler]
    fn panic(_: &core::panic::PanicInfo) -> ! {
        core::arch::wasm32::unreachable()
    }
}

pub const MW_ABI_VERSION: u32 = 1;

pub const MW_OK: i32 = 0;
pub const MW_ERR_INVALID_ARG: i32 = -1;
pub const MW_ERR_BUFFER_TOO_SMALL: i32 = -2;

pub const MW_PLAYOUT_NOT_STARTED: i32 = 0;
pub const MW_PLAYOUT_FRAME: i32 = 1;
pub const MW_PLAYOUT_LOST: i32 = 2;
pub const MW_PLAYOUT_SILENCE: i32 = 3;
pub const MW_PLAYOUT_STRETCH: i32 = 4;
pub const MW_PLAYOUT_HOLD: i32 = 5;

pub const MW_TSM_NORMAL: u32 = 0;
pub const MW_TSM_EXPAND: u32 = 1;
pub const MW_TSM_COMPRESS: u32 = 2;

pub const MW_PUSH_PRIMARY: u32 = 0;
pub const MW_PUSH_RETRANSMIT: u32 = 1;
pub const MW_PUSH_REDUNDANT: u32 = 2;

const MAX_ALLOC_BYTES: usize = 65_536;
const ALLOC_ALIGN: usize = 4;
const MAX_PAYLOAD_BYTES: usize = 1_500;
const MAX_TSM_SAMPLES: usize = 4_096;
const MAX_LEVEL_SAMPLES: usize = 4_096;
const MAX_FLOOR_MS: u32 = 2_000;
const MAX_FIFO_MS: u32 = 5_000;
const MAX_TS_JUMP_SAMPLES: u64 = 5 * SAMPLE_RATE as u64;
const META_LEN: usize = 6;
const STATS_LEN: usize = 9;
const SPARE_PAYLOAD_CAP: usize = 16;

#[inline]
fn ranges_overlap(a: *const u8, a_len: usize, b: *const u8, b_len: usize) -> bool {
    if a_len == 0 || b_len == 0 {
        return false;
    }
    let (a_start, b_start) = (a.addr(), b.addr());
    let Some(a_end) = a_start.checked_add(a_len) else {
        return true;
    };
    let Some(b_end) = b_start.checked_add(b_len) else {
        return true;
    };
    a_start < b_end && b_start < a_end
}

#[inline]
unsafe fn opt_slice<'a, T>(p: *const T, len: usize) -> Option<&'a [T]> {
    if len == 0 {
        return Some(&[]);
    }
    if p.is_null() || !p.is_aligned() {
        return None;
    }
    if len
        .checked_mul(size_of::<T>())
        .is_none_or(|b| b > isize::MAX as usize)
    {
        return None;
    }
    // SAFETY: p is non-null, aligned for T, and total byte length fits in isize.
    // Caller guarantees p is valid for len elements for lifetime 'a.
    Some(unsafe { core::slice::from_raw_parts(p, len) })
}

#[inline]
unsafe fn opt_slice_mut<'a, T>(p: *mut T, len: usize) -> Option<&'a mut [T]> {
    if len == 0 {
        return Some(&mut []);
    }
    if p.is_null() || !p.is_aligned() {
        return None;
    }
    if len
        .checked_mul(size_of::<T>())
        .is_none_or(|b| b > isize::MAX as usize)
    {
        return None;
    }
    // SAFETY: p is non-null, aligned for T, and total byte length fits in isize.
    // Caller guarantees p is exclusively valid for len elements for lifetime 'a.
    Some(unsafe { core::slice::from_raw_parts_mut(p, len) })
}

pub struct MwJitter {
    jb: JitterBuffer,
    seq: SeqUnwrapper,
    ts: TsUnwrapper,
    out_payload: Vec<u8>,
    spare_payloads: Vec<Vec<u8>>,
    tsm_scratch: Vec<f32>,
}

pub struct MwLevel {
    tracker: LevelTracker,
}

#[no_mangle]
pub extern "C" fn mw_abi_version() -> u32 {
    MW_ABI_VERSION
}

/// Allocates zero-initialized memory of `len` bytes (`1..=65536`) aligned to 4 bytes.
#[no_mangle]
pub extern "C" fn mw_alloc(len: usize) -> *mut u8 {
    if len == 0 || len > MAX_ALLOC_BYTES {
        return core::ptr::null_mut();
    }
    let Ok(layout) = Layout::from_size_align(len, ALLOC_ALIGN) else {
        return core::ptr::null_mut();
    };
    // SAFETY: layout has non-zero size (1..=MAX_ALLOC_BYTES) and power-of-two align (4).
    unsafe { alloc::alloc::alloc_zeroed(layout) }
}

/// Frees a buffer returned by [`mw_alloc`].
///
/// # Safety
/// `ptr` must be null or a live allocation returned by [`mw_alloc`] with the exact same `len`,
/// and must not be freed more than once.
#[no_mangle]
pub unsafe extern "C" fn mw_free(ptr: *mut u8, len: usize) {
    if ptr.is_null() || len == 0 || len > MAX_ALLOC_BYTES {
        return;
    }
    let Ok(layout) = Layout::from_size_align(len, ALLOC_ALIGN) else {
        return;
    };
    // SAFETY: caller passes the pointer and matching len returned by mw_alloc.
    unsafe { alloc::alloc::dealloc(ptr, layout) };
}

#[no_mangle]
pub extern "C" fn mw_jitter_new(
    min_delay_ms: u32,
    max_delay_ms: u32,
    start_delay_ms: u32,
    catchup: u32,
) -> *mut MwJitter {
    let range = PlayoutDelay {
        min_ms: min_delay_ms,
        max_ms: max_delay_ms,
    }
    .clamped();
    let cfg = JitterConfig {
        min_delay_ms: range.min_ms,
        max_delay_ms: range.max_ms,
        start_delay_ms: start_delay_ms.clamp(range.min_ms, range.max_ms),
        max_packets: 64,
        max_plc_frames: 8,
        catchup: catchup != 0,
        max_catchup_ms: 600,
        max_hold_ms: 300,
    };
    Box::into_raw(Box::new(MwJitter {
        jb: JitterBuffer::new(cfg),
        seq: SeqUnwrapper::default(),
        ts: TsUnwrapper::default(),
        out_payload: Vec::with_capacity(MAX_PAYLOAD_BYTES),
        spare_payloads: Vec::with_capacity(SPARE_PAYLOAD_CAP),
        tsm_scratch: Vec::with_capacity(MAX_TSM_SAMPLES),
    }))
}

/// Frees a handle returned by [`mw_jitter_new`].
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_jitter_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_free(h: *mut MwJitter) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: caller transfers ownership of a live handle returned by mw_jitter_new.
    drop(unsafe { Box::from_raw(h) });
}

/// Resets jitter, sequence/timestamp unwrappers, and cached output payload.
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_jitter_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_reset(h: *mut MwJitter) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    let state = unsafe { &mut *h };
    state.jb.reset();
    state.seq = SeqUnwrapper::default();
    state.ts = TsUnwrapper::default();
    state.out_payload.clear();
}

/// Sets the minimum playout delay floor, clamped to `0..=2000` ms.
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_jitter_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_set_floor_ms(h: *mut MwJitter, floor_ms: u32) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    let state = unsafe { &mut *h };
    state.jb.set_floor_ms(floor_ms.min(MAX_FLOOR_MS));
}

/// Returns a pointer to the last popped frame payload buffer.
///
/// # Safety
/// `h` must be null or a live handle returned by [`mw_jitter_new`]. The returned pointer is
/// invalidated by the next call to `mw_jitter_pop`, `mw_jitter_reset`, or `mw_jitter_free`.
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_payload_ptr(h: *const MwJitter) -> *const u8 {
    if h.is_null() || !h.is_aligned() {
        return core::ptr::null();
    }
    // SAFETY: h is non-null, aligned, and valid for shared read.
    unsafe { (*h).out_payload.as_ptr() }
}

/// Pushes an encoded packet into the jitter buffer. Returns `1` if accepted, `0` if dropped,
/// or negative on invalid arguments.
///
/// # Safety
/// `h` must be a unique, live handle returned by [`mw_jitter_new`]. If `payload_len > 0`,
/// `payload_ptr` must be valid for `payload_len` initialized bytes and must not overlap `h`.
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_push(
    h: *mut MwJitter,
    seq16: u32,
    ts32: u32,
    dtx: u32,
    kind: u32,
    payload_ptr: *const u8,
    payload_len: usize,
    arrival_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() || kind > MW_PUSH_REDUNDANT || payload_len > MAX_PAYLOAD_BYTES
    {
        return MW_ERR_INVALID_ARG;
    }
    if ranges_overlap(
        payload_ptr,
        payload_len,
        h.cast::<u8>(),
        size_of::<MwJitter>(),
    ) {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: overlap with h and pointer validity are checked before creating the slice.
    let Some(payload_slice) = (unsafe { opt_slice(payload_ptr, payload_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    let state = unsafe { &mut *h };

    if kind == MW_PUSH_PRIMARY {
        if let Some(prev_ts) = state.ts.last {
            let diff = ts32.wrapping_sub(prev_ts as u32) as i32 as i64;
            if diff.unsigned_abs() > MAX_TS_JUMP_SAMPLES {
                state.jb.reset();
                state.seq = SeqUnwrapper::default();
                state.ts = TsUnwrapper::default();
                state.out_payload.clear();
            }
        }
    }

    let mut payload = state.spare_payloads.pop().unwrap_or_default();
    payload.clear();
    payload.extend_from_slice(payload_slice);
    let ext_seq = state.seq.unwrap(seq16 as u16);
    let timestamp = state.ts.unwrap(ts32);
    let pkt = Packet {
        ext_seq,
        timestamp,
        payload,
        dtx: dtx != 0,
    };
    let prev_late = state.jb.stats.late;
    let prev_dup = state.jb.stats.duplicate;
    match kind {
        MW_PUSH_PRIMARY => {
            state.jb.push(pkt, arrival_ms);
            i32::from(
                state.jb.stats.late == prev_late
                    && state.jb.stats.duplicate == prev_dup
                    && state.jb.has(timestamp),
            )
        }
        MW_PUSH_RETRANSMIT => {
            state.jb.push_retransmit(pkt, arrival_ms);
            i32::from(
                state.jb.stats.late == prev_late
                    && state.jb.stats.duplicate == prev_dup
                    && state.jb.has(timestamp),
            )
        }
        MW_PUSH_REDUNDANT => i32::from(state.jb.push_redundant(pkt)),
        _ => MW_ERR_INVALID_ARG,
    }
}

/// Pops the next 20 ms playout slot and writes `[payload_len, ts32, ts_action, dtx, target_ms, current_ms]`
/// into `out_meta_ptr` (`[u32; 6]`). Copy frame payload bytes from `mw_jitter_payload_ptr(h)` before the
/// next call to `mw_jitter_pop`, `mw_jitter_reset`, or `mw_jitter_free`.
///
/// # Safety
/// `h` must be a unique, live handle returned by [`mw_jitter_new`]. `out_meta_ptr` must be
/// aligned, initialized for 6 `u32` values, and must not overlap `h`.
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_pop(
    h: *mut MwJitter,
    now_ms: u64,
    pcm_fifo_ms: u32,
    out_meta_ptr: *mut u32,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(meta_bytes) = META_LEN.checked_mul(size_of::<u32>()) else {
        return MW_ERR_INVALID_ARG;
    };
    if ranges_overlap(
        out_meta_ptr.cast::<u8>(),
        meta_bytes,
        h.cast::<u8>(),
        size_of::<MwJitter>(),
    ) {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: overlap with h checked; out_meta_ptr is validated for null, alignment, and length.
    let Some(meta) = (unsafe { opt_slice_mut(out_meta_ptr, META_LEN) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    let state = unsafe { &mut *h };
    state.out_payload.clear();

    let (playout, scale) = state.jb.pop_tsm(now_ms, pcm_fifo_ms.min(MAX_FIFO_MS));
    let ts_action = match scale {
        TimeScale::Normal => MW_TSM_NORMAL,
        TimeScale::Expand => MW_TSM_EXPAND,
        TimeScale::Compress => MW_TSM_COMPRESS,
    };
    let (status, payload_len, ts32, dtx) = match playout {
        Playout::NotStarted => (MW_PLAYOUT_NOT_STARTED, 0u32, 0u32, 0u32),
        Playout::Frame(pkt) => {
            let take = pkt.payload.len().min(MAX_PAYLOAD_BYTES);
            state.out_payload.extend_from_slice(&pkt.payload[..take]);
            let dtx = u32::from(pkt.dtx);
            let ts32 = pkt.timestamp as u32;
            if state.spare_payloads.len() < SPARE_PAYLOAD_CAP
                && pkt.payload.capacity() <= MAX_PAYLOAD_BYTES * 2
            {
                state.spare_payloads.push(pkt.payload);
            }
            (MW_PLAYOUT_FRAME, take as u32, ts32, dtx)
        }
        Playout::Lost { timestamp, .. } => (MW_PLAYOUT_LOST, 0, timestamp as u32, 0),
        Playout::Silence => (MW_PLAYOUT_SILENCE, 0, 0, 0),
        Playout::Stretch => (MW_PLAYOUT_STRETCH, 0, 0, 0),
        Playout::Hold => (MW_PLAYOUT_HOLD, 0, 0, 0),
    };
    meta[0] = payload_len;
    meta[1] = ts32;
    meta[2] = ts_action;
    meta[3] = dtx;
    meta[4] = state.jb.stats.target_ms;
    meta[5] = state.jb.stats.current_ms;
    status
}

/// Writes `[target_ms, current_ms, received, late, lost, trimmed, resyncs, held, frames]`
/// into `out_ptr` (`[u32; 9]`).
///
/// # Safety
/// `h` must be a live handle returned by [`mw_jitter_new`]. `out_ptr` must be aligned,
/// initialized for 9 `u32` values, and must not overlap `h`.
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_stats(h: *const MwJitter, out_ptr: *mut u32) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(out_bytes) = STATS_LEN.checked_mul(size_of::<u32>()) else {
        return MW_ERR_INVALID_ARG;
    };
    if ranges_overlap(
        out_ptr.cast::<u8>(),
        out_bytes,
        h.cast::<u8>(),
        size_of::<MwJitter>(),
    ) {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: overlap with h checked; out_ptr is validated for null, alignment, and length.
    let Some(out) = (unsafe { opt_slice_mut(out_ptr, STATS_LEN) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: h is non-null, aligned, and valid for shared read.
    let s = unsafe { &(*h).jb.stats };
    out[0] = s.target_ms;
    out[1] = s.current_ms;
    out[2] = s.received as u32;
    out[3] = s.late as u32;
    out[4] = s.lost as u32;
    out[5] = s.trimmed as u32;
    out[6] = s.resyncs as u32;
    out[7] = s.held as u32;
    out[8] = s.frames as u32;
    MW_OK
}

/// Runs WSOLA time-scale modification (`1 = Expand`, `2 = Compress`) into `out_ptr`.
/// Returns the number of output samples written, or negative on error.
///
/// # Safety
/// `h` must be a unique, live handle returned by [`mw_jitter_new`]. `in_ptr` must be valid for
/// `in_len` initialized `f32` values, `out_ptr` must be valid for `out_cap` initialized `f32`
/// values, and `in_ptr`, `out_ptr`, and `h` must all be mutually disjoint.
#[no_mangle]
pub unsafe extern "C" fn mw_jitter_tsm(
    h: *mut MwJitter,
    action: u32,
    in_ptr: *const f32,
    in_len: usize,
    max_delta: usize,
    out_ptr: *mut f32,
    out_cap: usize,
) -> i32 {
    if h.is_null()
        || !h.is_aligned()
        || (action != MW_TSM_EXPAND && action != MW_TSM_COMPRESS)
        || in_len > MAX_TSM_SAMPLES
        || out_cap > MAX_TSM_SAMPLES
    {
        return MW_ERR_INVALID_ARG;
    }
    let Some(in_bytes) = in_len.checked_mul(size_of::<f32>()) else {
        return MW_ERR_INVALID_ARG;
    };
    let Some(out_bytes) = out_cap.checked_mul(size_of::<f32>()) else {
        return MW_ERR_INVALID_ARG;
    };
    if ranges_overlap(
        in_ptr.cast::<u8>(),
        in_bytes,
        out_ptr.cast::<u8>(),
        out_bytes,
    ) || ranges_overlap(
        in_ptr.cast::<u8>(),
        in_bytes,
        h.cast::<u8>(),
        size_of::<MwJitter>(),
    ) || ranges_overlap(
        out_ptr.cast::<u8>(),
        out_bytes,
        h.cast::<u8>(),
        size_of::<MwJitter>(),
    ) {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: overlap checked above; both pointers are validated for alignment and size.
    let Some(input) = (unsafe { opt_slice(in_ptr, in_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: overlap checked above; out_ptr is validated for alignment and size.
    let Some(output) = (unsafe { opt_slice_mut(out_ptr, out_cap) }) else {
        return MW_ERR_INVALID_ARG;
    };
    if input.len() < 2 * tsm::MAX_PERIOD {
        if input.len() > output.len() {
            return MW_ERR_BUFFER_TOO_SMALL;
        }
        output[..input.len()].copy_from_slice(input);
        return input.len() as i32;
    }
    if action == MW_TSM_EXPAND {
        if max_delta > tsm::MAX_PERIOD * 2 {
            return MW_ERR_BUFFER_TOO_SMALL;
        }
        // Compute exact worst-case insertion across valid pitch periods (120..=480).
        let max_insert = (tsm::MIN_PERIOD..=tsm::MAX_PERIOD)
            .map(|p| max_delta.div_ceil(p).max(1) * p)
            .max()
            .unwrap_or(tsm::MAX_PERIOD);
        if input.len().saturating_add(max_insert) > output.len().min(MAX_TSM_SAMPLES) {
            return MW_ERR_BUFFER_TOO_SMALL;
        }
    } else if input.len() > output.len() {
        return MW_ERR_BUFFER_TOO_SMALL;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    let state = unsafe { &mut *h };
    state.tsm_scratch.clear();
    match action {
        MW_TSM_EXPAND => {
            tsm::expand(input, max_delta, &mut state.tsm_scratch);
        }
        MW_TSM_COMPRESS => {
            tsm::compress(
                input,
                max_delta.min(tsm::MAX_PERIOD),
                &mut state.tsm_scratch,
            );
        }
        _ => return MW_ERR_INVALID_ARG,
    }
    let n = state.tsm_scratch.len();
    if n > output.len() {
        return MW_ERR_BUFFER_TOO_SMALL;
    }
    output[..n].copy_from_slice(&state.tsm_scratch);
    n as i32
}

#[no_mangle]
pub extern "C" fn mw_level_new() -> *mut MwLevel {
    Box::into_raw(Box::new(MwLevel {
        tracker: LevelTracker::new(),
    }))
}

/// Frees a handle returned by [`mw_level_new`].
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_level_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_level_free(h: *mut MwLevel) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: caller transfers ownership of a live handle returned by mw_level_new.
    drop(unsafe { Box::from_raw(h) });
}

/// Resets accumulated level and speaking state.
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_level_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_level_reset(h: *mut MwLevel) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    unsafe { (*h).tracker.reset() };
}

/// Records an RFC 6464 audio-level header extension sample.
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_level_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_level_record_ext(h: *mut MwLevel, dbov: u32, voice: u32, now_ms: u64) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    unsafe {
        (*h).tracker
            .record_ext(dbov.min(127) as u8, voice != 0, now_ms)
    };
}

/// Records mono float PCM RMS energy when no recent RFC 6464 extension is active.
///
/// # Safety
/// `h` must be a unique, live handle returned by [`mw_level_new`]. If `pcm_len > 0`,
/// `pcm_ptr` must be aligned, valid for `pcm_len` initialized `f32` values, and disjoint from `h`.
#[no_mangle]
pub unsafe extern "C" fn mw_level_record_pcm(
    h: *mut MwLevel,
    pcm_ptr: *const f32,
    pcm_len: usize,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() || pcm_len > MAX_LEVEL_SAMPLES {
        return MW_ERR_INVALID_ARG;
    }
    let Some(pcm_bytes) = pcm_len.checked_mul(size_of::<f32>()) else {
        return MW_ERR_INVALID_ARG;
    };
    if ranges_overlap(
        pcm_ptr.cast::<u8>(),
        pcm_bytes,
        h.cast::<u8>(),
        size_of::<MwLevel>(),
    ) {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: overlap with h checked; pcm_ptr is validated for null, alignment, and length.
    let Some(pcm) = (unsafe { opt_slice(pcm_ptr, pcm_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    let tracker = unsafe { &mut (*h).tracker };
    if tracker.using_ext(now_ms) || pcm.is_empty() {
        return MW_OK;
    }
    tracker.record_rms(compute_rms_finite(pcm));
    MW_OK
}

/// Forces silence for the current interval.
///
/// # Safety
/// `h` must be null or a unique, live handle returned by [`mw_level_new`].
#[no_mangle]
pub unsafe extern "C" fn mw_level_force_silence(h: *mut MwLevel) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed on one serial context.
    unsafe { (*h).tracker.force_silence() };
}

/// Flushes smoothed level and speaking flag over `dt_ms` milliseconds.
///
/// # Safety
/// `h` must be a unique, live handle returned by [`mw_level_new`]. `out_level_ptr` and
/// `out_voice_ptr` must be non-null, aligned, writable, mutually disjoint, and disjoint from `h`.
#[no_mangle]
pub unsafe extern "C" fn mw_level_flush(
    h: *mut MwLevel,
    dt_ms: u32,
    out_level_ptr: *mut f32,
    out_voice_ptr: *mut u32,
) -> i32 {
    if h.is_null()
        || !h.is_aligned()
        || out_level_ptr.is_null()
        || !out_level_ptr.is_aligned()
        || out_voice_ptr.is_null()
        || !out_voice_ptr.is_aligned()
    {
        return MW_ERR_INVALID_ARG;
    }
    if ranges_overlap(
        out_level_ptr.cast::<u8>(),
        size_of::<f32>(),
        out_voice_ptr.cast::<u8>(),
        size_of::<u32>(),
    ) || ranges_overlap(
        out_level_ptr.cast::<u8>(),
        size_of::<f32>(),
        h.cast::<u8>(),
        size_of::<MwLevel>(),
    ) || ranges_overlap(
        out_voice_ptr.cast::<u8>(),
        size_of::<u32>(),
        h.cast::<u8>(),
        size_of::<MwLevel>(),
    ) {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: h is non-null, aligned, and uniquely accessed; outputs are non-null, aligned, and disjoint.
    let Some(out) = (unsafe { (*h).tracker.flush(dt_ms) }) else {
        return 0;
    };
    // SAFETY: validated above.
    unsafe {
        *out_level_ptr = out.level;
        *out_voice_ptr = u32::from(out.is_speaking);
    }
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alloc_and_free_bounds() {
        assert!(mw_alloc(0).is_null());
        assert!(mw_alloc(MAX_ALLOC_BYTES + 1).is_null());
        let p = mw_alloc(64);
        assert!(!p.is_null());
        assert_eq!(p.addr() % ALLOC_ALIGN, 0);
        // SAFETY: freeing the valid allocation returned by mw_alloc, and null is ignored.
        unsafe { mw_free(p, 64) };
        // SAFETY: null pointer is a no-op.
        unsafe { mw_free(core::ptr::null_mut(), 64) };
    }

    #[test]
    fn jitter_reorder_red_rtx_and_dtx() {
        let h = mw_jitter_new(40, 200, 40, 0);
        assert!(!h.is_null());
        let mut meta = [0u32; META_LEN];
        let mut stats = [0u32; STATS_LEN];
        let p0 = [0x10u8, 0x11, 0x12];
        let p1 = [0x20u8, 0x21, 0x22];
        let p2 = [0x30u8, 0x31, 0x32];
        let dtx = [0x01u8];

        // SAFETY: h is a live handle and all stack buffers are initialized, aligned, and disjoint from h.
        unsafe {
            assert_eq!(
                mw_jitter_push(h, 1, 960, 0, MW_PUSH_PRIMARY, p0.as_ptr(), p0.len(), 0),
                1
            );
            // Skip seq 2 initially, deliver seq 3.
            assert_eq!(
                mw_jitter_push(h, 3, 2880, 0, MW_PUSH_PRIMARY, p2.as_ptr(), p2.len(), 40),
                1
            );
            // Recover seq 2 via RED redundant insertion.
            assert_eq!(
                mw_jitter_push(h, 2, 1920, 0, MW_PUSH_REDUNDANT, p1.as_ptr(), p1.len(), 40),
                1
            );
            // Duplicate RED copy is dropped.
            assert_eq!(
                mw_jitter_push(h, 2, 1920, 0, MW_PUSH_REDUNDANT, p1.as_ptr(), p1.len(), 40),
                0
            );
            // DTX packet after seq 3.
            assert_eq!(
                mw_jitter_push(h, 4, 3840, 1, MW_PUSH_PRIMARY, dtx.as_ptr(), dtx.len(), 60),
                1
            );

            assert_eq!(mw_jitter_pop(h, 60, 0, meta.as_mut_ptr()), MW_PLAYOUT_FRAME);
            let out0 = core::slice::from_raw_parts(mw_jitter_payload_ptr(h), meta[0] as usize);
            assert_eq!(out0, &p0);

            assert_eq!(mw_jitter_pop(h, 80, 0, meta.as_mut_ptr()), MW_PLAYOUT_FRAME);
            let out1 = core::slice::from_raw_parts(mw_jitter_payload_ptr(h), meta[0] as usize);
            assert_eq!(out1, &p1);

            assert_eq!(
                mw_jitter_pop(h, 100, 0, meta.as_mut_ptr()),
                MW_PLAYOUT_FRAME
            );
            let out2 = core::slice::from_raw_parts(mw_jitter_payload_ptr(h), meta[0] as usize);
            assert_eq!(out2, &p2);

            assert_eq!(
                mw_jitter_pop(h, 120, 0, meta.as_mut_ptr()),
                MW_PLAYOUT_FRAME
            );
            assert_eq!(meta[3], 1);

            assert_eq!(
                mw_jitter_pop(h, 140, 0, meta.as_mut_ptr()),
                MW_PLAYOUT_SILENCE
            );
            assert_eq!(mw_jitter_stats(h, stats.as_mut_ptr()), MW_OK);
            assert_eq!(stats[8], 4);
            mw_jitter_free(h);
        }
    }

    #[test]
    fn jitter_catchup_and_tsm_roundtrip() {
        let h = mw_jitter_new(40, 200, 40, 1);
        let mut meta = [0u32; META_LEN];
        let p0 = [0x0au8; 20];
        let mut wave = [0.0f32; 960];
        for (i, s) in wave.iter_mut().enumerate() {
            let phase = (i as f32) * core::f32::consts::TAU / 240.0;
            *s = phase.sin() * 0.25;
        }
        let mut out = [0.0f32; 1600];
        // SAFETY: h is a live handle and all stack buffers are initialized, aligned, and disjoint from h.
        unsafe {
            assert_eq!(
                mw_jitter_push(h, 10, 9600, 0, MW_PUSH_PRIMARY, p0.as_ptr(), p0.len(), 0),
                1
            );
            assert_eq!(mw_jitter_pop(h, 60, 0, meta.as_mut_ptr()), MW_PLAYOUT_FRAME);
            // Next slot missing in catch-up mode yields Hold.
            assert_eq!(mw_jitter_pop(h, 80, 0, meta.as_mut_ptr()), MW_PLAYOUT_HOLD);

            let compressed = mw_jitter_tsm(
                h,
                MW_TSM_COMPRESS,
                wave.as_ptr(),
                wave.len(),
                240,
                out.as_mut_ptr(),
                out.len(),
            );
            assert!(compressed > 0 && (compressed as usize) < wave.len());

            let expanded = mw_jitter_tsm(
                h,
                MW_TSM_EXPAND,
                wave.as_ptr(),
                wave.len(),
                240,
                out.as_mut_ptr(),
                out.len(),
            );
            assert!(expanded > wave.len() as i32);

            // Reject overlapping input/output pointers using single provenance.
            let overlap = mw_jitter_tsm(
                h,
                MW_TSM_COMPRESS,
                out.as_ptr(),
                960,
                240,
                out.as_mut_ptr().add(16),
                960,
            );
            assert_eq!(overlap, MW_ERR_INVALID_ARG);
            mw_jitter_free(h);
        }
    }

    #[test]
    fn jitter_rejects_bad_args() {
        let h = mw_jitter_new(40, 200, 40, 0);
        let mut meta = [0u32; META_LEN];
        let mut stats = [0u32; STATS_LEN];
        let p = [1u8; 4];
        // SAFETY: h is a live handle; null/out-of-range inputs are rejected before dereferencing.
        unsafe {
            assert_eq!(
                mw_jitter_push(core::ptr::null_mut(), 0, 0, 0, 0, p.as_ptr(), 4, 0),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_push(h, 0, 0, 0, 9, p.as_ptr(), 4, 0),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_push(h, 0, 0, 0, 0, core::ptr::null(), 4, 0),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_push(h, 0, 0, 0, 0, p.as_ptr(), MAX_PAYLOAD_BYTES + 1, 0),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_pop(h, 0, 0, core::ptr::null_mut()),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_stats(h, core::ptr::null_mut()),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_pop(core::ptr::null_mut(), 0, 0, meta.as_mut_ptr()),
                MW_ERR_INVALID_ARG
            );
            assert_eq!(
                mw_jitter_stats(core::ptr::null(), stats.as_mut_ptr()),
                MW_ERR_INVALID_ARG
            );
            mw_jitter_free(h);
        }
    }

    #[test]
    fn level_ext_hold_and_pcm_fallback() {
        let h = mw_level_new();
        let mut lvl = 0.0f32;
        let mut voice = 0u32;
        let quiet = [0.0f32; 960];
        let loud = [0.3f32; 960];
        // SAFETY: h is a live handle and all stack buffers are initialized, aligned, and disjoint from h.
        unsafe {
            mw_level_record_ext(h, 15, 1, 100);
            // Within 500ms hold window, quiet PCM is ignored.
            assert_eq!(
                mw_level_record_pcm(h, quiet.as_ptr(), quiet.len(), 200),
                MW_OK
            );
            assert_eq!(mw_level_flush(h, 100, &mut lvl, &mut voice), 1);
            assert!(lvl > 0.2);

            // After 500ms hold window, PCM RMS drives the level.
            assert_eq!(
                mw_level_record_pcm(h, loud.as_ptr(), loud.len(), 1_000),
                MW_OK
            );
            assert_eq!(mw_level_flush(h, 100, &mut lvl, &mut voice), 1);
            assert!(lvl > 0.2);

            // Reject overlapping outputs.
            let mut slot = [0u32; 1];
            let bad = mw_level_flush(h, 100, slot.as_mut_ptr().cast::<f32>(), slot.as_mut_ptr());
            assert_eq!(bad, MW_ERR_INVALID_ARG);
            mw_level_free(h);
        }
    }

    #[test]
    fn level_pcm_ignores_non_finite_and_handles_tail() {
        let h = mw_level_new();
        let mut lvl = 0.0f32;
        let mut voice = 0u32;
        // 7 samples: exercises both 4-wide loop and 3-sample remainder, plus NaN/Inf.
        let samples = [
            0.5f32,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            0.5,
            0.5,
            0.5,
        ];
        // SAFETY: h is a live handle and samples/outputs are initialized, aligned, and disjoint.
        unsafe {
            assert_eq!(
                mw_level_record_pcm(h, samples.as_ptr(), samples.len(), 0),
                MW_OK
            );
            assert_eq!(mw_level_flush(h, 100, &mut lvl, &mut voice), 1);
            assert!(lvl.is_finite() && lvl > 0.1, "lvl={lvl}");
            mw_level_free(h);
        }
    }

    #[test]
    fn tsm_bounds_max_delta_and_rejects_handle_overlap() {
        let h = mw_jitter_new(40, 200, 40, 1);
        let wave = [0.1f32; 960];
        let mut out = [0.0f32; 1600];
        // SAFETY: h is live; out/wave are initialized; extreme max_delta is rejected before expanding.
        unsafe {
            assert_eq!(
                mw_jitter_tsm(
                    h,
                    MW_TSM_EXPAND,
                    wave.as_ptr(),
                    wave.len(),
                    usize::MAX,
                    out.as_mut_ptr(),
                    out.len(),
                ),
                MW_ERR_BUFFER_TOO_SMALL
            );
            assert_eq!(mw_jitter_stats(h, h.cast::<u32>()), MW_ERR_INVALID_ARG);
            mw_jitter_free(h);
        }
    }

    #[test]
    fn level_pcm_clamps_extreme_finite_samples() {
        let h = mw_level_new();
        let mut lvl = 0.0f32;
        let mut voice = 0u32;
        let huge = [1e20f32; 8];
        // SAFETY: h is live and stack buffers are initialized, aligned, and disjoint.
        unsafe {
            assert_eq!(mw_level_record_pcm(h, huge.as_ptr(), huge.len(), 0), MW_OK);
            assert_eq!(mw_level_flush(h, 100, &mut lvl, &mut voice), 1);
            assert!(lvl > 0.5 && lvl.is_finite(), "lvl={lvl}");
            mw_level_free(h);
        }
    }

    #[test]
    fn alloc_returns_zeroed_memory() {
        let p = mw_alloc(64);
        assert!(!p.is_null());
        // SAFETY: p is valid for 64 zero-initialized bytes from mw_alloc.
        unsafe {
            let s = core::slice::from_raw_parts(p, 64);
            assert!(s.iter().all(|&b| b == 0));
            mw_free(p, 64);
        }
    }
}
