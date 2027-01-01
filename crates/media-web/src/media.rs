//! Flat `#![no_std]` linear-memory WASM ABI over `media_base::engine::MediaEngine<NoopCodec>`.
//!
//! Single-owner per handle. Keeps RTP packetization, RFC 2198 RED, RFC 4588 RTX,
//! RTCP SR/RR/NACK feedback, and BWE in shared Rust while browsers run async WebCodecs Opus.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::mem::size_of;

use media_base::engine::{MediaEngine, NoopCodec, TxConfig};

use crate::{opt_slice, ranges_overlap, MAX_ALLOC_BYTES, MW_ERR_INVALID_ARG};

#[inline]
unsafe fn in_bytes<'a>(h: *const MwMedia, ptr: *const u8, len: usize) -> Option<&'a [u8]> {
    if len > MAX_ALLOC_BYTES || ranges_overlap(ptr, len, h.cast::<u8>(), size_of::<MwMedia>()) {
        return None;
    }
    // SAFETY: Caller guarantees `ptr` is valid for `len` initialized bytes and disjoint from `h`.
    unsafe { opt_slice(ptr, len) }
}

const MAX_OUT_PACKETS: usize = 64;
const META_SLOTS: usize = 16;

pub struct MwMedia {
    eng: MediaEngine<NoopCodec>,
    out_buf: Vec<u8>,
    packet_offsets: Vec<(u32, u32)>,
    meta: [u32; META_SLOTS],
    sent_first_sr: bool,
}

impl MwMedia {
    fn reset_out(&mut self) {
        self.out_buf.clear();
        self.packet_offsets.clear();
    }
}

#[no_mangle]
pub extern "C" fn mw_media_new(
    ssrc: u32,
    rtx_ssrc: u32,
    pt: u8,
    rtx_pt: u8,
    red_pt: u8,
) -> *mut MwMedia {
    let tx = TxConfig {
        ssrc,
        rtx_ssrc,
        payload_type: pt,
        rtx_pt,
        red_pt,
        ..TxConfig::default()
    };
    Box::into_raw(Box::new(MwMedia {
        eng: MediaEngine::new(NoopCodec, tx),
        out_buf: Vec::with_capacity(4096),
        packet_offsets: Vec::with_capacity(16),
        meta: [0u32; META_SLOTS],
        sent_first_sr: false,
    }))
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_free(h: *mut MwMedia) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Caller passes a live handle returned by mw_media_new exactly once.
    drop(unsafe { Box::from_raw(h) });
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_out_ptr(h: *const MwMedia) -> *const u8 {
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
pub unsafe extern "C" fn mw_media_meta_ptr(h: *const MwMedia) -> *const u32 {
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
pub unsafe extern "C" fn mw_media_packet_offset(h: *const MwMedia, idx: usize) -> u32 {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (&*h).packet_offsets.get(idx).map_or(0, |x| x.0) }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_packet_len(h: *const MwMedia, idx: usize) -> u32 {
    if h.is_null() || !h.is_aligned() {
        return 0;
    }
    // SAFETY: Non-null, aligned, live handle.
    unsafe { (&*h).packet_offsets.get(idx).map_or(0, |x| x.1) }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_configure_tx(
    h: *mut MwMedia,
    ssrc: u32,
    rtx_ssrc: u32,
    pt: u8,
    rtx_pt: u8,
    red_pt: u8,
    flags: u32,
    bitrate_bps: u32,
    initial_seq: u16,
    initial_rtx_seq: u16,
    initial_ts: u32,
) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    let tx = TxConfig {
        ssrc,
        rtx_ssrc,
        payload_type: pt,
        rtx_pt,
        red_pt,
        red: (flags & (1 << 0)) != 0,
        rtx: (flags & (1 << 1)) != 0,
        publish: (flags & (1 << 2)) != 0,
        dtx: (flags & (1 << 3)) != 0,
        preserve_clock: (flags & (1 << 4)) != 0,
        bitrate_bps,
        initial_seq,
        initial_rtx_seq,
        initial_ts,
    };
    // SAFETY: Valid unique handle.
    let m = unsafe { &mut *h };
    let prev_ssrc = m.eng.packetizer_ssrc();
    m.eng.configure_tx(tx);
    if !tx.publish || !tx.preserve_clock || (tx.ssrc != 0 && tx.ssrc != prev_ssrc) {
        m.sent_first_sr = false;
    }
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_set_muted(h: *mut MwMedia, muted: u32) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.set_muted(muted != 0) };
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_on_path_changed(h: *mut MwMedia) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.on_path_changed() };
}

/// Return the current BWE/RED rate advice without advancing the TX clock or sequence.
/// Returns `1` (`meta = [opus_bitrate_bps, red_depth, loss_hint_pct]`).
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_rate_advice(h: *mut MwMedia, is_quic: u32, now_ms: u64) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    // SAFETY: Valid unique handle.
    let m = unsafe { &mut *h };
    let adv = m.eng.rate_advice(is_quic != 0, now_ms);
    m.meta[0] = adv.opus_bitrate_bps;
    m.meta[1] = adv.red_depth as u32;
    m.meta[2] = adv.loss_hint_pct as u32;
    1
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_pause_tx_clock(h: *mut MwMedia) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.pause_tx_clock() };
}

/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_skip_tx_samples(h: *mut MwMedia, samples: u32) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe { (*h).eng.skip_tx_samples(samples) };
}

/// Adjust TX counters when the caller fell back from a RED datagram to the plain
/// primary packet (or dropped the frame entirely after send refusal).
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_note_tx_fallback(
    h: *mut MwMedia,
    red_wire_len: u32,
    primary_wire_len: u32,
    dropped: u32,
) {
    if h.is_null() || !h.is_aligned() {
        return;
    }
    // SAFETY: Valid unique handle.
    unsafe {
        (*h).eng.undo_last_tx_for_fallback(
            red_wire_len as usize,
            primary_wire_len as usize,
            dropped != 0,
        );
    }
}

/// Packetize one externally encoded Opus frame into RTP or RFC 2198 RED in `out_buf`.
/// When RED is produced, packet 0 is the RED packet and packet 1 is the plain primary
/// fallback (`meta[0] = sent_red`, `meta[1] = primary_len`).
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_push_encoded_opus_ext(
    h: *mut MwMedia,
    pkt_ptr: *const u8,
    pkt_len: usize,
    red_depth: u32,
    max_datagram_bytes: u32,
    duration_samples: u32,
    force_marker: u32,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(primary) = (unsafe { in_bytes(h, pkt_ptr, pkt_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    // SAFETY: Valid unique handle.
    let m = unsafe { &mut *h };
    m.reset_out();
    m.meta[0] = 0;
    m.meta[1] = 0;
    let cap = (max_datagram_bytes != 0).then_some(max_datagram_bytes as usize);
    let out_buf = &mut m.out_buf;
    let offs = &mut m.packet_offsets;
    let (sent, sent_red, primary_len) = m.eng.push_encoded_opus_ext(
        primary,
        red_depth as usize,
        cap,
        duration_samples,
        force_marker != 0,
        now_ms,
        |pkt| {
            if offs.len() >= MAX_OUT_PACKETS {
                return false;
            }
            let off = out_buf.len() as u32;
            out_buf.extend_from_slice(pkt);
            offs.push((off, pkt.len() as u32));
            true
        },
    );
    if !sent {
        return 0;
    }
    m.meta[0] = u32::from(sent_red);
    m.meta[1] = primary_len as u32;
    if sent_red && primary_len > 0 && offs.len() < MAX_OUT_PACKETS {
        let plain = m.eng.last_primary_rtp(primary_len);
        let off = out_buf.len() as u32;
        out_buf.extend_from_slice(plain);
        offs.push((off, plain.len() as u32));
    }
    offs.len() as i32
}

/// Ingest an inbound RTCP compound. Any emitted RTX packets are placed in `out_buf`.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_ingest_rtcp(
    h: *mut MwMedia,
    pkt_ptr: *const u8,
    pkt_len: usize,
    is_quic: u32,
    rtt_ms: u32,
    now_ms: u64,
) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let Some(raw) = (unsafe { in_bytes(h, pkt_ptr, pkt_len) }) else {
        return MW_ERR_INVALID_ARG;
    };
    let rtt = (rtt_ms != 0).then_some(rtt_ms);
    // SAFETY: Valid unique handle.
    let m = unsafe { &mut *h };
    m.reset_out();
    let out_buf = &mut m.out_buf;
    let offs = &mut m.packet_offsets;
    m.eng.ingest_rtcp(raw, is_quic != 0, rtt, now_ms, |rtx| {
        if offs.len() >= MAX_OUT_PACKETS {
            return false;
        }
        let off = out_buf.len() as u32;
        out_buf.extend_from_slice(rtx);
        offs.push((off, rtx.len() as u32));
        true
    });
    offs.len() as i32
}

/// Emit periodic RTCP SR/RR compounds into `out_buf`. Returns packet count.
/// # Safety
/// `h` must be null or a unique, live handle returned by the matching `*_new` constructor.
/// Any non-empty input/output buffer pointer must be valid, aligned, and disjoint from `h` for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn mw_media_tick_rtcp(h: *mut MwMedia, now_ms: u64, rtt_ms: u32) -> i32 {
    if h.is_null() || !h.is_aligned() {
        return MW_ERR_INVALID_ARG;
    }
    let rtt = (rtt_ms != 0).then_some(rtt_ms);
    // SAFETY: Valid unique handle.
    let m = unsafe { &mut *h };
    m.reset_out();
    let tick_now = if !m.sent_first_sr && m.eng.tx_packets > 0 && now_ms < 500 {
        m.eng.last_sr_ms = 0;
        500
    } else {
        now_ms
    };
    let out_buf = &mut m.out_buf;
    let offs = &mut m.packet_offsets;
    m.eng.tick_rtcp(tick_now, rtt, |pkt| {
        if offs.len() >= MAX_OUT_PACKETS {
            return false;
        }
        let off = out_buf.len() as u32;
        out_buf.extend_from_slice(pkt);
        offs.push((off, pkt.len() as u32));
        true
    });
    if !offs.is_empty() && !m.sent_first_sr && m.eng.tx_packets > 0 {
        m.sent_first_sr = true;
        if tick_now != now_ms {
            m.eng.last_sr_ms = now_ms;
        }
    }
    offs.len() as i32
}
