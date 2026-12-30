//! Unified `#![no_std]` C ABI (`QAMedia`) wrapping `media_base::engine::MediaEngine`
//! over a caller-supplied `QAMediaCodecVTable` (e.g. `qa_opus_*` from `PiccoloOpusCore`).
//!
//! Single-owner: call all functions for one handle from one serial context (e.g. one
//! DispatchQueue). Zero duplicate codec bytes, zero duplicate media logic on iOS.

use super::{opt_cstr, opt_slice, ranges_overlap, valid_range};
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::{Cell, UnsafeCell};
use core::ffi::c_char;
use core::mem::size_of;

use media_base::engine::{
    AudioCodec, HealthStats, MediaEngine, RxMeta, TrackStats, TxConfig, MAX_AUDIO_LEVEL_ENTRIES,
    MAX_RX_TRACKS,
};
use media_base::level::TrackAudioLevel;
use media_base::FRAME_SAMPLES;

pub type QAMediaEncoderCreateFn =
    Option<unsafe extern "C" fn(sample_rate: i32, channels: i32, bitrate_bps: i32) -> *mut ()>;
pub type QAMediaEncoderDestroyFn = Option<unsafe extern "C" fn(enc: *mut ())>;
pub type QAMediaEncoderCtlIntFn = Option<unsafe extern "C" fn(enc: *mut (), val: i32) -> i32>;
pub type QAMediaEncodeFloatFn = Option<
    unsafe extern "C" fn(
        enc: *mut (),
        pcm: *const f32,
        frame_size: i32,
        out: *mut u8,
        max_out_bytes: i32,
    ) -> i32,
>;
pub type QAMediaDecoderCreateFn =
    Option<unsafe extern "C" fn(sample_rate: i32, channels: i32) -> *mut ()>;
pub type QAMediaDecoderDestroyFn = Option<unsafe extern "C" fn(dec: *mut ())>;
pub type QAMediaDecodeFloatFn = Option<
    unsafe extern "C" fn(
        dec: *mut (),
        packet: *const u8,
        packet_len: i32,
        out_pcm: *mut f32,
        frame_size: i32,
        decode_fec: i32,
    ) -> i32,
>;
pub type QAMediaDecoderResetFn = Option<unsafe extern "C" fn(dec: *mut ()) -> i32>;
pub type QAMediaEmitFn =
    Option<unsafe extern "C" fn(ctx: *mut (), data: *const u8, len: usize) -> bool>;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct QAMediaCodecVTable {
    pub struct_size: u32,
    pub _pad: u32,
    pub encoder_create: QAMediaEncoderCreateFn,
    pub encoder_destroy: QAMediaEncoderDestroyFn,
    pub encoder_set_bitrate: QAMediaEncoderCtlIntFn,
    pub encoder_set_dtx: QAMediaEncoderCtlIntFn,
    pub encoder_set_packet_loss_perc: QAMediaEncoderCtlIntFn,
    pub encode_float: QAMediaEncodeFloatFn,
    pub decoder_create: QAMediaDecoderCreateFn,
    pub decoder_destroy: QAMediaDecoderDestroyFn,
    pub decode_float: QAMediaDecodeFloatFn,
    pub decoder_reset: QAMediaDecoderResetFn,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct QAMediaTxConfig {
    pub struct_size: u32,
    pub ssrc: u32,
    pub rtx_ssrc: u32,
    pub payload_type: u8,
    pub rtx_pt: u8,
    pub red_pt: u8,
    pub red: bool,
    pub rtx: bool,
    pub publish: bool,
    pub dtx: bool,
    pub preserve_clock: bool,
    pub bitrate_bps: u32,
    pub initial_seq: u16,
    pub initial_rtx_seq: u16,
    pub initial_ts: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct QAMediaRxMeta {
    pub struct_size: u32,
    pub receiver_id: u32,
    pub participant_id: u32,
    pub track_id: u32,
    pub generation: u32,
    pub current_gen: u32,
    pub is_rtx: bool,
    pub is_red: bool,
    pub is_quic: bool,
    pub _pad: u8,
    pub rtt_ms: u32,
    pub fallback_rtx_primary_ssrc: u32,
    pub session_key: *const c_char,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct QAMediaTrackStats {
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
pub struct QAMediaHealthStats {
    pub max_glitch_ms: u32,
    pub uplink_drops: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct QAMediaAudioLevel {
    pub participant_id: u32,
    pub track_id: u32,
    pub ssrc: u32,
    pub level: f32,
    pub dbov: u8,
    pub is_speaking: bool,
    pub is_local: bool,
    pub from_extension: bool,
}

struct FfiCodec {
    vt: QAMediaCodecVTable,
    enc: *mut (),
    decs: Vec<(u32, *mut ())>,
}

impl FfiCodec {
    fn new(vt: QAMediaCodecVTable) -> Self {
        Self {
            vt,
            enc: core::ptr::null_mut(),
            decs: Vec::with_capacity(MAX_RX_TRACKS),
        }
    }

    fn ensure_encoder(&mut self, bitrate_bps: u32, dtx: bool, loss_hint: u8) {
        if !self.enc.is_null() {
            return;
        }
        let Some(create) = self.vt.encoder_create else {
            return;
        };
        // SAFETY: The copied vtable is live for the handle lifetime.
        let ptr = unsafe { create(48_000, 1, bitrate_bps.clamp(6_000, 510_000) as i32) };
        if !ptr.is_null() {
            self.enc = ptr;
            if let Some(f) = self.vt.encoder_set_dtx {
                // SAFETY: The newly created encoder is non-null and exclusively owned.
                unsafe { f(ptr, i32::from(dtx)) };
            }
            if let Some(f) = self.vt.encoder_set_packet_loss_perc {
                // SAFETY: The encoder is live and the loss hint is bounded.
                unsafe { f(ptr, loss_hint.min(50) as i32) };
            }
        }
    }

    fn destroy_encoder(&mut self) {
        if !self.enc.is_null() {
            if let Some(destroy) = self.vt.encoder_destroy {
                // SAFETY: This is the sole owner and the pointer is cleared after destruction.
                unsafe { destroy(self.enc) };
            }
            self.enc = core::ptr::null_mut();
        }
    }

    fn decode_packet(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32], fec: i32) -> bool {
        let (Some(dec), Some(decode_fn)) = (self.find_decoder(id), self.vt.decode_float) else {
            return false;
        };
        if out.is_empty() {
            return false;
        }
        let (ptr, len) = match packet {
            Some(p) if !p.is_empty() => (p.as_ptr(), p.len().min(i32::MAX as usize) as i32),
            Some(_) => return false,
            None => (core::ptr::null(), 0),
        };
        // SAFETY: The decoder is live, packet is valid or null for PLC, and output is exclusive.
        let n = unsafe { decode_fn(dec, ptr, len, out.as_mut_ptr(), out.len() as i32, fec) };
        if n <= 0 || n as usize > out.len() {
            return false;
        }
        out[n as usize..].fill(0.0);
        true
    }

    fn find_decoder(&self, id: u32) -> Option<*mut ()> {
        self.decs.iter().find(|&&(k, _)| k == id).map(|&(_, p)| p)
    }
}

impl Drop for FfiCodec {
    fn drop(&mut self) {
        self.destroy_encoder();
        if let Some(destroy) = self.vt.decoder_destroy {
            for &(_, dec) in &self.decs {
                // SAFETY: Only live non-null decoders enter this list.
                unsafe { destroy(dec) };
            }
        }
    }
}

impl AudioCodec for FfiCodec {
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize> {
        if self.enc.is_null() || pcm.len() != FRAME_SAMPLES || out.is_empty() {
            return None;
        }
        let enc_fn = self.vt.encode_float?;
        let max_out = out.len().min(i32::MAX as usize) as i32;
        // SAFETY: The encoder is live and the checked slices cover both callback lengths.
        let n = unsafe {
            enc_fn(
                self.enc,
                pcm.as_ptr(),
                FRAME_SAMPLES as i32,
                out.as_mut_ptr(),
                max_out,
            )
        };
        (n > 0 && (n as usize) <= out.len()).then_some(n as usize)
    }

    fn open_decoder(&mut self, id: u32) {
        if self.find_decoder(id).is_some() {
            self.reset_decoder(id);
            return;
        }
        if self.decs.len() >= MAX_RX_TRACKS {
            return;
        }
        let Some(create) = self.vt.decoder_create else {
            return;
        };
        // SAFETY: The vtable stays valid until the handle is freed.
        let dec = unsafe { create(48_000, 1) };
        if !dec.is_null() {
            self.decs.push((id, dec));
        }
    }

    fn close_decoder(&mut self, id: u32) {
        if let Some(pos) = self.decs.iter().position(|&(k, _)| k == id) {
            let (_, dec) = self.decs.swap_remove(pos);
            if let Some(destroy) = self.vt.decoder_destroy {
                // SAFETY: Removal transferred sole ownership of this live decoder.
                unsafe { destroy(dec) };
            }
        }
    }

    fn reset_decoder(&mut self, id: u32) {
        if let (Some(dec), Some(reset)) = (self.find_decoder(id), self.vt.decoder_reset) {
            // SAFETY: The decoder belongs to this exclusively borrowed codec.
            unsafe { reset(dec) };
        }
    }

    fn decode(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool {
        self.decode_packet(id, packet, out, 0)
    }

    fn decode_fec(&mut self, id: u32, next: &[u8], out: &mut [f32]) -> bool {
        self.decode_packet(id, Some(next), out, 1)
    }

    fn set_bitrate(&mut self, bps: i32) {
        if !self.enc.is_null() {
            if let Some(f) = self.vt.encoder_set_bitrate {
                // SAFETY: The encoder is live and exclusively borrowed.
                unsafe { f(self.enc, bps.clamp(6_000, 510_000)) };
            }
        }
    }

    fn set_loss_hint(&mut self, pct: u8) {
        if !self.enc.is_null() {
            if let Some(f) = self.vt.encoder_set_packet_loss_perc {
                // SAFETY: The encoder is live and exclusively borrowed.
                unsafe { f(self.enc, pct.min(50) as i32) };
            }
        }
    }

    fn set_dtx(&mut self, dtx: bool) {
        if !self.enc.is_null() {
            if let Some(f) = self.vt.encoder_set_dtx {
                // SAFETY: The encoder is live and exclusively borrowed.
                unsafe { f(self.enc, i32::from(dtx)) };
            }
        }
    }
}

struct CallbackGuard<'a> {
    busy: &'a Cell<bool>,
    engine: &'a mut MediaEngine<FfiCodec>,
    scratch: &'a mut Vec<TrackStats>,
    levels_scratch: &'a mut Vec<TrackAudioLevel>,
}

unsafe fn enter<'a>(m: *mut QAMedia) -> Option<CallbackGuard<'a>> {
    if !valid_range(m, 1) {
        return None;
    }
    // SAFETY: The caller keeps this aligned handle live on one serial queue.
    // Check and set the reentrancy flag through a raw pointer before creating references.
    if unsafe { (*core::ptr::addr_of!((*m).in_callback)).replace(true) } {
        return None;
    }
    // SAFETY: The flag excludes reentry until all exclusive borrows expire.
    let m = unsafe { &*m };
    let (engine, scratch, levels_scratch) = unsafe {
        (
            &mut *m.engine.get(),
            &mut *m.stats_scratch.get(),
            &mut *m.levels_scratch.get(),
        )
    };
    Some(CallbackGuard {
        busy: &m.in_callback,
        engine,
        scratch,
        levels_scratch,
    })
}

impl Drop for CallbackGuard<'_> {
    fn drop(&mut self) {
        self.busy.set(false);
    }
}

pub struct QAMedia {
    engine: UnsafeCell<MediaEngine<FfiCodec>>,
    stats_scratch: UnsafeCell<Vec<TrackStats>>,
    levels_scratch: UnsafeCell<Vec<TrackAudioLevel>>,
    in_callback: Cell<bool>,
}

// SAFETY: p must point to a readable u32 size prefix and, if large enough,
// a valid instance of the corresponding repr(C) media struct for the call.
unsafe fn media_config<'a, T>(p: *const T) -> Option<&'a T> {
    if !valid_range(p, 1) {
        return None;
    }
    // SAFETY: all three media structs start with struct_size.
    if (unsafe { p.cast::<u32>().read() } as usize) < size_of::<T>() {
        return None;
    }
    // SAFETY: the caller guarantees the advertised layout and lifetime.
    Some(unsafe { &*p })
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_new(
    vtable: *const QAMediaCodecVTable,
    base_bitrate_bps: u32,
) -> *mut QAMedia {
    // SAFETY: The caller provides a readable size prefix and the advertised vtable.
    let Some(vt) = (unsafe { media_config(vtable) }) else {
        return core::ptr::null_mut();
    };
    if vt.encoder_create.is_none()
        || vt.encoder_destroy.is_none()
        || vt.encode_float.is_none()
        || vt.decoder_create.is_none()
        || vt.decoder_destroy.is_none()
        || vt.decode_float.is_none()
    {
        return core::ptr::null_mut();
    }
    let tx = TxConfig {
        bitrate_bps: if base_bitrate_bps > 0 {
            base_bitrate_bps
        } else {
            32_000
        },
        ..TxConfig::default()
    };
    Box::into_raw(Box::new(QAMedia {
        engine: UnsafeCell::new(MediaEngine::new(FfiCodec::new(*vt), tx)),
        stats_scratch: UnsafeCell::new(Vec::with_capacity(MAX_RX_TRACKS)),
        levels_scratch: UnsafeCell::new(Vec::with_capacity(MAX_AUDIO_LEVEL_ENTRIES)),
        in_callback: Cell::new(false),
    }))
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_free(m: *mut QAMedia) {
    // SAFETY: A live handle cannot be destroyed from its own callback.
    if valid_range(m, 1) && !unsafe { (*m).in_callback.replace(true) } {
        // SAFETY: The caller transfers the unique handle returned by media_new.
        drop(unsafe { Box::from_raw(m) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_configure_tx(
    m: *mut QAMedia,
    cfg: *const QAMediaTxConfig,
) -> bool {
    // SAFETY: Caller passes an exclusive live handle and a size-prefixed config.
    let (Some(m), Some(c)) = (unsafe { (enter(m), media_config(cfg)) }) else {
        return false;
    };
    let engine = &mut *m.engine;
    if c.payload_type > 127 || c.red_pt > 127 || c.rtx_pt > 127 {
        return false;
    }
    let tx = TxConfig {
        ssrc: c.ssrc,
        payload_type: c.payload_type,
        rtx_ssrc: c.rtx_ssrc,
        rtx_pt: c.rtx_pt,
        red_pt: c.red_pt,
        red: c.red,
        rtx: c.rtx,
        publish: c.publish,
        dtx: c.dtx,
        bitrate_bps: c.bitrate_bps,
        initial_seq: c.initial_seq,
        initial_ts: c.initial_ts,
        initial_rtx_seq: c.initial_rtx_seq,
        preserve_clock: c.preserve_clock,
    };
    if c.publish {
        engine.codec.ensure_encoder(
            if tx.bitrate_bps == 0 {
                engine.applied_bitrate_bps
            } else {
                tx.bitrate_bps.clamp(12_000, 64_000)
            },
            tx.dtx,
            engine.applied_loss_hint_pct,
        );
        if engine.codec.enc.is_null() {
            return false;
        }
    } else {
        engine.codec.destroy_encoder();
    }
    engine.configure_tx(tx);
    true
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_set_muted(m: *mut QAMedia, muted: bool) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.set_muted(muted);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_set_bitrate(m: *mut QAMedia, bps: u32) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.set_base_bitrate(bps);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_set_dtx(m: *mut QAMedia, enabled: bool) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.set_dtx(enabled);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_set_loss_hint(m: *mut QAMedia, pct: u8) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.set_loss_hint(pct);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_on_path_changed(m: *mut QAMedia) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.on_path_changed();
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_reset_rebuffer(m: *mut QAMedia) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.reset_rebuffer();
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_drop_session(m: *mut QAMedia, session_key: *const c_char) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        // SAFETY: the caller supplies a terminated string or NULL.
        let Some(key) = (unsafe { opt_cstr(session_key) }) else {
            return;
        };
        m.engine.drop_session(key);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_clear_receivers(m: *mut QAMedia) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.clear_receivers();
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_note_uplink_drops(m: *mut QAMedia, count: u32) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.note_uplink_drops(count);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_encode_frame(
    m_ptr: *mut QAMedia,
    pcm: *const f32,
    pcm_len: usize,
    is_quic: bool,
    max_datagram_bytes: usize,
    now_ms: u64,
    emit_ctx: *mut (),
    emit_rtp: QAMediaEmitFn,
) -> f32 {
    // SAFETY: Single-owner live handle or NULL.
    let Some(m) = (unsafe { enter(m_ptr) }) else {
        return 0.0;
    };
    if pcm_len != FRAME_SAMPLES {
        return 0.0;
    }
    // SAFETY: The caller supplies one readable, aligned PCM frame.
    let Some(slice) = (unsafe { opt_slice(pcm, pcm_len) }) else {
        return 0.0;
    };
    let cap = (max_datagram_bytes > 0).then_some(max_datagram_bytes);
    let engine = &mut *m.engine;
    engine.encode_frame(slice, is_quic, cap, now_ms, |pkt| {
        if let Some(f) = emit_rtp {
            // SAFETY: The caller owns the context and the packet lives through the callback.
            unsafe { f(emit_ctx, pkt.as_ptr(), pkt.len()) }
        } else {
            false
        }
    });
    engine.last_tx_rms
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_ingest_rtp(
    m_ptr: *mut QAMedia,
    pkt: *const u8,
    pkt_len: usize,
    meta: *const QAMediaRxMeta,
    arrival_ms: u64,
    now_ms: u64,
    emit_ctx: *mut (),
    emit_rtcp: QAMediaEmitFn,
) {
    // SAFETY: Caller passes an exclusive live handle and a size-prefixed meta struct.
    let (Some(m), Some(meta_ref)) = (unsafe { (enter(m_ptr), media_config(meta)) }) else {
        return;
    };
    if !(1..=u16::MAX as usize).contains(&pkt_len) {
        return;
    }
    // SAFETY: The caller lends the checked packet range for this call.
    let Some(raw) = (unsafe { opt_slice(pkt, pkt_len) }) else {
        return;
    };
    let session_key = if meta_ref.session_key.is_null() {
        ""
    } else {
        // SAFETY: the caller keeps the terminated session string live during ingest.
        let Some(key) = (unsafe { opt_cstr(meta_ref.session_key) }) else {
            return;
        };
        key
    };
    let rx_meta = RxMeta {
        receiver_id: meta_ref.receiver_id,
        participant_id: meta_ref.participant_id,
        track_id: meta_ref.track_id,
        generation: meta_ref.generation,
        is_rtx: meta_ref.is_rtx,
        is_red: meta_ref.is_red,
        session_key,
    };
    let rtt = (meta_ref.rtt_ms > 0).then_some(meta_ref.rtt_ms);
    let fb =
        (meta_ref.fallback_rtx_primary_ssrc != 0).then_some(meta_ref.fallback_rtx_primary_ssrc);
    m.engine.ingest_rtp(
        raw,
        rx_meta,
        meta_ref.current_gen,
        meta_ref.is_quic,
        rtt,
        arrival_ms,
        now_ms,
        fb,
        |rtcp| {
            if let Some(f) = emit_rtcp {
                // SAFETY: The caller owns the context and the packet lives through the callback.
                unsafe { f(emit_ctx, rtcp.as_ptr(), rtcp.len()) }
            } else {
                false
            }
        },
    );
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_ingest_rtcp(
    m_ptr: *mut QAMedia,
    pkt: *const u8,
    pkt_len: usize,
    is_quic: bool,
    rtt_ms: u32,
    now_ms: u64,
    emit_ctx: *mut (),
    emit_rtp: QAMediaEmitFn,
) {
    // SAFETY: Single-owner live handle or NULL.
    let Some(m) = (unsafe { enter(m_ptr) }) else {
        return;
    };
    if !(1..=u16::MAX as usize).contains(&pkt_len) {
        return;
    }
    // SAFETY: The caller lends the checked packet range for this call.
    let Some(raw) = (unsafe { opt_slice(pkt, pkt_len) }) else {
        return;
    };
    let rtt = (rtt_ms > 0).then_some(rtt_ms);
    m.engine.ingest_rtcp(raw, is_quic, rtt, now_ms, |rtp| {
        if let Some(f) = emit_rtp {
            // SAFETY: The caller owns the context and the packet lives through the callback.
            unsafe { f(emit_ctx, rtp.as_ptr(), rtp.len()) }
        } else {
            false
        }
    });
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_tick_rtcp(
    m: *mut QAMedia,
    now_ms: u64,
    rtt_ms: u32,
    emit_ctx: *mut (),
    emit_rtcp: QAMediaEmitFn,
) {
    // SAFETY: Single-owner live handle or NULL.
    let Some(m) = (unsafe { enter(m) }) else {
        return;
    };
    let rtt = (rtt_ms > 0).then_some(rtt_ms);
    m.engine.tick_rtcp(now_ms, rtt, |rtcp| {
        if let Some(f) = emit_rtcp {
            // SAFETY: The caller owns the context and the packet lives through the callback.
            unsafe { f(emit_ctx, rtcp.as_ptr(), rtcp.len()) }
        } else {
            false
        }
    });
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_render_frame(
    m_ptr: *mut QAMedia,
    now_ms: u64,
    out_pcm: *mut f32,
    out_len: usize,
) -> f32 {
    // SAFETY: Single-owner live handle or NULL.
    let Some(m) = (unsafe { enter(m_ptr) }) else {
        return 0.0;
    };
    if out_len != FRAME_SAMPLES || !valid_range(out_pcm, out_len) {
        return 0.0;
    }
    // SAFETY: initialize the caller's aligned frame before borrowing its samples.
    unsafe { out_pcm.write_bytes(0, FRAME_SAMPLES) };
    // SAFETY: The output is now initialized and exclusive for this call.
    let dst = unsafe { &mut *(out_pcm as *mut [f32; FRAME_SAMPLES]) };
    // The host filters muted sessions before ingest. set_muted controls capture only.
    m.engine.render_frame(now_ms, dst, |_| false)
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_stats(
    m_ptr: *mut QAMedia,
    out_tracks: *mut QAMediaTrackStats,
    out_cap: usize,
    out_health: *mut QAMediaHealthStats,
) -> usize {
    // SAFETY: Single-owner live handle or NULL.
    let Some(m) = (unsafe { enter(m_ptr) }) else {
        return 0;
    };
    if (!out_health.is_null() && !valid_range(out_health, 1))
        || (!out_tracks.is_null()
            && out_cap > 0
            && (!valid_range(out_tracks, out_cap)
                || (!out_health.is_null()
                    && ranges_overlap(
                        out_health.cast(),
                        size_of::<QAMediaHealthStats>(),
                        out_tracks.cast(),
                        out_cap.saturating_mul(size_of::<QAMediaTrackStats>()),
                    ))))
    {
        return 0;
    }
    let engine = &mut *m.engine;
    let scratch = &mut *m.scratch;
    let health: HealthStats = engine.stats_snapshot(0, scratch);
    if !out_health.is_null() {
        // SAFETY: The checked health output is writable and disjoint from the track array.
        unsafe {
            *out_health = QAMediaHealthStats {
                max_glitch_ms: health.max_glitch_ms,
                uplink_drops: health.uplink_drops,
            };
        }
    }
    if out_tracks.is_null() || out_cap == 0 {
        return scratch.len();
    }
    let take = scratch.len().min(out_cap);
    for (i, s) in scratch.iter().take(take).enumerate() {
        // SAFETY: The index is below the checked caller capacity.
        unsafe {
            out_tracks.add(i).write(QAMediaTrackStats {
                track_id: s.track_id,
                source_epoch: s.source_epoch,
                played_ms: s.played_ms,
                concealed_ms: s.concealed_ms,
                underruns: s.underruns,
                buffer_ms: s.buffer_ms,
                packets_lost: s.packets_lost,
                packets_recovered: s.packets_recovered,
            });
        }
    }
    scratch.len()
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_set_audio_level_interval_ms(
    m: *mut QAMedia,
    interval_ms: u32,
) {
    // SAFETY: Single-owner live handle or NULL.
    if let Some(m) = unsafe { enter(m) } {
        m.engine.set_audio_level_interval_ms(interval_ms);
    }
}

#[no_mangle]
pub unsafe extern "C" fn qa_signal_media_poll_audio_levels(
    m_ptr: *mut QAMedia,
    now_ms: u64,
    force: bool,
    out_levels: *mut QAMediaAudioLevel,
    out_cap: usize,
) -> usize {
    // SAFETY: Single-owner live handle or NULL.
    let Some(m) = (unsafe { enter(m_ptr) }) else {
        return 0;
    };
    if out_levels.is_null() || out_cap == 0 || !valid_range(out_levels, out_cap) {
        return 0;
    }
    let engine = &mut *m.engine;
    let scratch = &mut *m.levels_scratch;
    let total = engine.poll_audio_levels_with_force(now_ms, force, scratch);
    let take = total.min(out_cap);
    for (i, lv) in scratch.iter().take(take).enumerate() {
        // SAFETY: The index is below the checked caller capacity and struct has no padding.
        unsafe {
            out_levels.add(i).write(QAMediaAudioLevel {
                participant_id: lv.participant_id,
                track_id: lv.track_id,
                ssrc: lv.ssrc,
                level: lv.level,
                dbov: lv.dbov,
                is_speaking: lv.is_speaking,
                is_local: lv.is_local,
                from_extension: lv.from_extension,
            });
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use media_rtp::rtcp::write_nack_compound;

    struct DummyState;

    unsafe extern "C" fn enc_create(_sr: i32, _ch: i32, _bps: i32) -> *mut () {
        Box::into_raw(Box::new(DummyState)) as *mut ()
    }
    unsafe extern "C" fn enc_destroy(p: *mut ()) {
        if !p.is_null() {
            // SAFETY: The paired test constructor transferred this box to the codec.
            drop(unsafe { Box::from_raw(p as *mut DummyState) });
        }
    }
    unsafe extern "C" fn enc_ctl(_p: *mut (), _v: i32) -> i32 {
        0
    }
    unsafe extern "C" fn enc_float(
        _p: *mut (),
        _pcm: *const f32,
        _n: i32,
        out: *mut u8,
        cap: i32,
    ) -> i32 {
        if cap < 40 {
            return -1;
        }
        // SAFETY: The test encoder checked that the caller supplied at least 40 bytes.
        let s = unsafe { core::slice::from_raw_parts_mut(out, 40) };
        s[0] = 0x68;
        s[1..].fill(0x42);
        40
    }
    unsafe extern "C" fn dec_create(_sr: i32, _ch: i32) -> *mut () {
        Box::into_raw(Box::new(DummyState)) as *mut ()
    }
    unsafe extern "C" fn dec_destroy(p: *mut ()) {
        if !p.is_null() {
            // SAFETY: The paired test constructor transferred this box to the codec.
            drop(unsafe { Box::from_raw(p as *mut DummyState) });
        }
    }
    unsafe extern "C" fn dec_float(
        _p: *mut (),
        pkt: *const u8,
        _plen: i32,
        out: *mut f32,
        n: i32,
        _fec: i32,
    ) -> i32 {
        // SAFETY: The test decoder receives n writable samples.
        let s = unsafe { core::slice::from_raw_parts_mut(out, n as usize) };
        s.fill(if pkt.is_null() { 0.05 } else { 0.25 });
        n
    }
    unsafe extern "C" fn dec_reset(_p: *mut ()) -> i32 {
        0
    }
    unsafe extern "C" fn emit_push(ctx: *mut (), data: *const u8, len: usize) -> bool {
        // SAFETY: The test passes an exclusive packet vector as the context.
        let out = unsafe { &mut *(ctx as *mut Vec<Vec<u8>>) };
        // SAFETY: The engine lends len readable bytes until this callback returns.
        out.push(unsafe { core::slice::from_raw_parts(data, len) }.to_vec());
        true
    }

    #[test]
    fn qa_media_end_to_end_tx_nack_rtx_rx_render_and_stats() {
        let vt = QAMediaCodecVTable {
            struct_size: core::mem::size_of::<QAMediaCodecVTable>() as u32,
            _pad: 0,
            encoder_create: Some(enc_create),
            encoder_destroy: Some(enc_destroy),
            encoder_set_bitrate: Some(enc_ctl),
            encoder_set_dtx: Some(enc_ctl),
            encoder_set_packet_loss_perc: Some(enc_ctl),
            encode_float: Some(enc_float),
            decoder_create: Some(dec_create),
            decoder_destroy: Some(dec_destroy),
            decode_float: Some(dec_float),
            decoder_reset: Some(dec_reset),
        };
        // SAFETY: All live buffers and callbacks outlast the test handle. Invalid inputs must be rejected before dereference.
        unsafe {
            assert!(qa_signal_media_new(core::ptr::null(), 32_000).is_null());
            let m = qa_signal_media_new(&vt, 32_000);
            assert!(!m.is_null());

            let short = [4u32];
            assert!(!qa_signal_media_configure_tx(m, short.as_ptr().cast()));
            let mut frame = [0f32; FRAME_SAMPLES + 1];
            let misaligned = frame.as_mut_ptr().byte_add(1);
            assert_eq!(
                qa_signal_media_render_frame(m, 0, misaligned, FRAME_SAMPLES),
                0.0
            );
            qa_signal_media_ingest_rtcp(
                m,
                frame.as_ptr().cast(),
                usize::MAX,
                false,
                0,
                0,
                core::ptr::null_mut(),
                None,
            );
            let tx = QAMediaTxConfig {
                struct_size: core::mem::size_of::<QAMediaTxConfig>() as u32,
                ssrc: 0x1001,
                rtx_ssrc: 0x1002,
                payload_type: 111,
                rtx_pt: 112,
                red_pt: 63,
                red: true,
                rtx: true,
                publish: true,
                dtx: true,
                preserve_clock: false,
                bitrate_bps: 32_000,
                initial_seq: 1,
                initial_rtx_seq: 10,
                initial_ts: 960,
            };
            assert!(qa_signal_media_configure_tx(m, &tx));

            let pcm = [0.25f32; FRAME_SAMPLES];
            let mut sent: Vec<Vec<u8>> = Vec::new();
            let rms = qa_signal_media_encode_frame(
                m,
                pcm.as_ptr(),
                pcm.len(),
                true,
                1200,
                1_000,
                (&mut sent as *mut Vec<Vec<u8>>).cast(),
                Some(emit_push),
            );
            assert!(rms > 0.2);
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0][1] & 0x7f, 111);

            let mut nack = Vec::new();
            write_nack_compound(0x9999, 0x1001, &[1], &mut nack);
            let mut rtx_out: Vec<Vec<u8>> = Vec::new();
            qa_signal_media_ingest_rtcp(
                m,
                nack.as_ptr(),
                nack.len(),
                true,
                40,
                1_020,
                (&mut rtx_out as *mut Vec<Vec<u8>>).cast(),
                Some(emit_push),
            );
            assert_eq!(rtx_out.len(), 1);
            assert_eq!(rtx_out[0][1] & 0x7f, 112);

            let meta = QAMediaRxMeta {
                struct_size: core::mem::size_of::<QAMediaRxMeta>() as u32,
                receiver_id: 42,
                participant_id: 2,
                track_id: 1,
                generation: 1,
                current_gen: 1,
                is_rtx: false,
                is_red: false,
                is_quic: false,
                _pad: 0,
                rtt_ms: 0,
                fallback_rtx_primary_ssrc: 0,
                session_key: c"peer-1".as_ptr(),
            };
            let mut pkt = sent[0].clone();
            pkt[8..12].copy_from_slice(&0x5555u32.to_be_bytes());
            for i in 0..3u16 {
                pkt[2..4].copy_from_slice(&i.to_be_bytes());
                pkt[4..8].copy_from_slice(&(i as u32 * 960).to_be_bytes());
                qa_signal_media_ingest_rtp(
                    m,
                    pkt.as_ptr(),
                    pkt.len(),
                    &meta,
                    i as u64 * 20,
                    i as u64 * 20,
                    core::ptr::null_mut(),
                    None,
                );
            }
            let mut out = [0.0f32; FRAME_SAMPLES];
            let rx_rms = qa_signal_media_render_frame(m, 60, out.as_mut_ptr(), out.len());
            assert!(rx_rms > 0.1);

            let mut stats = [QAMediaTrackStats::default(); 4];
            let mut health = QAMediaHealthStats::default();
            let count = qa_signal_media_stats(m, stats.as_mut_ptr(), stats.len(), &mut health);
            assert_eq!(count, 1);
            assert_eq!(stats[0].track_id, 42);
            assert_eq!(stats[0].played_ms, 20);

            qa_signal_media_free(m);
        }
    }

    #[test]
    fn qa_media_audio_levels_validation_tx_rx_and_removal() {
        assert_eq!(core::mem::size_of::<QAMediaAudioLevel>(), 20);
        let vt = QAMediaCodecVTable {
            struct_size: core::mem::size_of::<QAMediaCodecVTable>() as u32,
            _pad: 0,
            encoder_create: Some(enc_create),
            encoder_destroy: Some(enc_destroy),
            encoder_set_bitrate: Some(enc_ctl),
            encoder_set_dtx: Some(enc_ctl),
            encoder_set_packet_loss_perc: Some(enc_ctl),
            encode_float: Some(enc_float),
            decoder_create: Some(dec_create),
            decoder_destroy: Some(dec_destroy),
            decode_float: Some(dec_float),
            decoder_reset: Some(dec_reset),
        };
        // SAFETY: All live buffers and callbacks outlast the test handle.
        unsafe {
            let mut levels = [QAMediaAudioLevel::default(); 4];
            qa_signal_media_set_audio_level_interval_ms(core::ptr::null_mut(), 100);
            assert_eq!(
                qa_signal_media_poll_audio_levels(
                    core::ptr::null_mut(),
                    100,
                    false,
                    levels.as_mut_ptr(),
                    levels.len()
                ),
                0
            );
            let m = qa_signal_media_new(&vt, 32_000);
            assert!(!m.is_null());
            let tx = QAMediaTxConfig {
                struct_size: core::mem::size_of::<QAMediaTxConfig>() as u32,
                ssrc: 0x1001,
                rtx_ssrc: 0,
                payload_type: 111,
                rtx_pt: 0,
                red_pt: 0,
                red: false,
                rtx: false,
                publish: true,
                dtx: false,
                preserve_clock: false,
                bitrate_bps: 32_000,
                initial_seq: 1,
                initial_rtx_seq: 0,
                initial_ts: 960,
            };
            assert!(qa_signal_media_configure_tx(m, &tx));
            qa_signal_media_set_audio_level_interval_ms(m, 100);

            let pcm = [0.5f32; FRAME_SAMPLES];
            let mut sent: Vec<Vec<u8>> = Vec::new();
            let _ = qa_signal_media_encode_frame(
                m,
                pcm.as_ptr(),
                pcm.len(),
                false,
                0,
                100,
                (&mut sent as *mut Vec<Vec<u8>>).cast(),
                Some(emit_push),
            );
            // Invalid output args must not flush pending levels.
            assert_eq!(
                qa_signal_media_poll_audio_levels(m, 100, false, core::ptr::null_mut(), 4),
                0
            );
            assert_eq!(
                qa_signal_media_poll_audio_levels(m, 100, false, levels.as_mut_ptr(), 0),
                0
            );
            let mut aligned = [QAMediaAudioLevel::default(); 2];
            let misaligned = aligned
                .as_mut_ptr()
                .cast::<u8>()
                .add(1)
                .cast::<QAMediaAudioLevel>();
            assert_eq!(
                qa_signal_media_poll_audio_levels(m, 100, false, misaligned, 1),
                0
            );

            let meta = QAMediaRxMeta {
                struct_size: core::mem::size_of::<QAMediaRxMeta>() as u32,
                receiver_id: 7,
                participant_id: 3,
                track_id: 2,
                generation: 1,
                current_gen: 1,
                is_rtx: false,
                is_red: false,
                is_quic: false,
                _pad: 0,
                rtt_ms: 0,
                fallback_rtx_primary_ssrc: 0,
                session_key: c"peer-lvl".as_ptr(),
            };
            let mut pkt = sent[0].clone();
            pkt[8..12].copy_from_slice(&0x7777u32.to_be_bytes());
            for i in 0..3u16 {
                pkt[2..4].copy_from_slice(&i.to_be_bytes());
                pkt[4..8].copy_from_slice(&(i as u32 * 960).to_be_bytes());
                qa_signal_media_ingest_rtp(
                    m,
                    pkt.as_ptr(),
                    pkt.len(),
                    &meta,
                    i as u64 * 20,
                    i as u64 * 20,
                    core::ptr::null_mut(),
                    None,
                );
            }
            let mut out = [0.0f32; FRAME_SAMPLES];
            let _ = qa_signal_media_render_frame(m, 60, out.as_mut_ptr(), out.len());

            let count =
                qa_signal_media_poll_audio_levels(m, 100, false, levels.as_mut_ptr(), levels.len());
            assert_eq!(count, 2);
            assert!(levels[..count].iter().any(|l| l.is_local && l.level > 0.0));
            assert!(levels[..count]
                .iter()
                .any(|l| !l.is_local && l.participant_id == 3 && l.track_id == 2 && l.level > 0.0));

            qa_signal_media_drop_session(m, c"peer-lvl".as_ptr());
            let count =
                qa_signal_media_poll_audio_levels(m, 120, true, levels.as_mut_ptr(), levels.len());
            assert!(levels[..count]
                .iter()
                .any(|l| !l.is_local && l.participant_id == 3 && l.level == 0.0));

            qa_signal_media_set_audio_level_interval_ms(m, 0);
            assert_eq!(
                qa_signal_media_poll_audio_levels(m, 400, true, levels.as_mut_ptr(), levels.len()),
                0
            );
            qa_signal_media_free(m);
        }
    }
}
