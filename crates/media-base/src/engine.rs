//! Shared `#![no_std]` + `alloc` sans-IO audio media engine for Rust, Android, and iOS.
//!
//! Owns RTP packetization, RFC 2198 RED (`0..=3` adaptive depth), RFC 4588 RTX
//! history/wrapping/unwrapping, RTCP SR/RR/NACK feedback and RTT calculation,
//! RED-coupled [`BitrateController`], per-source [`JitterBuffer`] (with WSOLA TSM
//! when feature `tsm` is enabled) and [`VarJitter`] (10/40/60 ms Opus), hitless
//! handover receiver aliasing, multi-speaker [`Mixer`], RMS metering, and QST1
//! stats counters. Platforms supply only an [`AudioCodec`] adapter and I/O closures.

use alloc::borrow::ToOwned;
use alloc::collections::{BTreeMap, VecDeque};
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use media_rtp::bwe::{BitrateController, DEFAULT_OPUS_BPS, MAX_OPUS_BPS, MIN_OPUS_BPS};
use media_rtp::rtcp::{
    for_each_feedback, ntp_from_monotonic_ms, rtt_ms_from_rr, write_nack_compound,
    write_receiver_report, write_sender_report, ReportBlock,
};
use media_rtp::rtp::{parse_audio_level_ext, RtpPacket};
use media_rtp::rtx::{
    pack_red_multi_into, pack_rtx_into, unpack_red, unwrap_rtx, AdaptiveRed, NackTracker,
    RtxHistory, NACK_MAX_BATCH, NACK_WINDOW_CAP, RED_MAX_REDUNDANT_BLOCKS, RTX_HISTORY_CAP,
};
use media_rtp::source::{SeqUpdate, SourceStats};

use crate::jitter::{JitterBuffer, JitterConfig, Packet, Playout, PlayoutDelay};
use crate::level::{
    sqrt_f32, LevelTracker, TrackAudioLevel, DEFAULT_AUDIO_LEVEL_EXT_ID,
    MAX_AUDIO_LEVEL_INTERVAL_MS, MIN_AUDIO_LEVEL_INTERVAL_MS,
};
use crate::mixer::Mixer;
use crate::packetizer::Packetizer;
use crate::{FRAME_SAMPLES, FRAME_TS, SAMPLE_RATE};

#[cfg(feature = "tsm")]
use crate::jitter::TimeScale;
#[cfg(feature = "tsm")]
use crate::tsm;

/// 20 ms frame period in milliseconds.
pub const FRAME_MS: u64 = 20;
/// Periodic RTCP SR/RR emission interval (ms).
pub const RTCP_INTERVAL_MS: u64 = 500;
/// Upper bound on simultaneous decoded remote audio tracks.
pub const MAX_RX_TRACKS: usize = 16;
/// Upper bound on entries returned by one audio level flush (active + removed + local).
pub const MAX_AUDIO_LEVEL_ENTRIES: usize = 2 * MAX_RX_TRACKS + 1;
/// Upper bound on tracked remote RTCP reporter SSRCs for cumulative-loss outage detection.
const MAX_RTCP_REPORTERS: usize = 64;
/// Maximum RFC 6716 Opus packet duration at 48 kHz (120 ms).
pub const MAX_OPUS_PACKET_SAMPLES: usize = 5_760;
/// Maximum RFC 6716 Opus encoded frame size in bytes (1,275 + TOC headroom).
pub const MAX_OPUS_FRAME_BYTES: usize = 1_276;
/// Maximum outbound RFC 2198 RED datagram size in bytes.
pub const MAX_RED_DATAGRAM: usize = 1_400;
/// Baseline expected packet loss hint passed to Opus LBRR (0% on clean links).
pub const BASE_LOSS_HINT_PCT: u8 = 0;
/// Maximum adaptive expected packet loss hint passed to Opus LBRR.
pub const MAX_LOSS_HINT_PCT: u8 = 50;
/// Tail fade-out length (5 ms at 48 kHz) when flushing a partial FIFO into silence.
const SILENCE_FADE_SAMPLES: usize = 240;

fn fade_tail_to_zero(samples: &mut [f32]) {
    let fade = samples.len().min(SILENCE_FADE_SAMPLES);
    if fade == 0 {
        return;
    }
    let start = samples.len() - fade;
    for (i, sample) in samples[start..].iter_mut().enumerate() {
        *sample *= (fade - 1 - i) as f32 / fade as f32;
    }
}

/// What a repair takes on top of the round trip: spotting the gap (one frame) plus the
/// reorder wait and pacing.
const REPAIR_MARGIN_MS: u32 = 40;
pub const VAR_JITTER_MAX_BUFFERED_SAMPLES: usize = 20 * FRAME_SAMPLES;
const VAR_JITTER_MAX_PACKETS: usize = 128;
const VAR_JITTER_MAX_PLC_RUN: u32 = 8;
const VAR_JITTER_MAX_HOLD_FRAMES: u32 = 40;
const MAX_TS_JUMP_SAMPLES: u32 = 5 * SAMPLE_RATE;
const LATE_REANCHOR_THRESHOLD: u8 = 8;

/// Zero-sized no-op [`AudioCodec`] for hosts that run Opus asynchronously outside
/// Rust (for example WebCodecs in browsers).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopCodec;

impl AudioCodec for NoopCodec {
    fn encode(&mut self, _pcm: &[f32], _out: &mut [u8]) -> Option<usize> {
        None
    }
    fn open_decoder(&mut self, _id: u32) {}
    fn close_decoder(&mut self, _id: u32) {}
    fn reset_decoder(&mut self, _id: u32) {}
    fn decode(&mut self, _id: u32, _packet: Option<&[u8]>, _out: &mut [f32]) -> bool {
        false
    }
    fn decode_fec(&mut self, _id: u32, _next: &[u8], _out: &mut [f32]) -> bool {
        false
    }
    fn set_bitrate(&mut self, _bps: i32) {}
    fn set_loss_hint(&mut self, _pct: u8) {}
    fn set_dtx(&mut self, _dtx: bool) {}
}

/// Bitrate, RED, and loss-hint advice returned by [`MediaEngine::rate_advice`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TxRateAdvice {
    pub opus_bitrate_bps: u32,
    pub red_depth: u8,
    pub loss_hint_pct: u8,
}

/// Minimal codec contract implemented by `media-android`'s `OpusCodec` and the iOS
/// C function-pointer vtable over `PiccoloOpusCore`.
pub trait AudioCodec {
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize>;
    fn open_decoder(&mut self, id: u32);
    fn close_decoder(&mut self, id: u32);
    fn reset_decoder(&mut self, id: u32);
    fn decode(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool;
    fn decode_fec(&mut self, id: u32, next: &[u8], out: &mut [f32]) -> bool;
    fn set_bitrate(&mut self, bps: i32);
    fn set_loss_hint(&mut self, pct: u8);
    fn set_dtx(&mut self, dtx: bool);
}

/// Outbound RTP/RED/RTX/Opus configuration for [`MediaEngine::configure_tx`].
#[derive(Debug, Clone, Copy)]
pub struct TxConfig {
    pub ssrc: u32,
    pub payload_type: u8,
    pub rtx_ssrc: u32,
    pub rtx_pt: u8,
    pub red_pt: u8,
    pub red: bool,
    pub rtx: bool,
    pub publish: bool,
    pub dtx: bool,
    pub bitrate_bps: u32,
    pub initial_seq: u16,
    pub initial_ts: u32,
    pub initial_rtx_seq: u16,
    pub preserve_clock: bool,
}

impl Default for TxConfig {
    fn default() -> Self {
        Self {
            ssrc: 0,
            payload_type: 111,
            rtx_ssrc: 0,
            rtx_pt: 112,
            red_pt: 63,
            red: true,
            rtx: true,
            publish: false,
            dtx: true,
            bitrate_bps: DEFAULT_OPUS_BPS,
            initial_seq: 0,
            initial_ts: 0,
            initial_rtx_seq: 0,
            preserve_clock: false,
        }
    }
}

/// Routing metadata passed alongside each inbound RTP packet to [`MediaEngine::ingest_rtp`].
#[derive(Debug, Clone, Copy)]
pub struct RxMeta<'a> {
    pub receiver_id: u32,
    pub participant_id: u32,
    pub track_id: u32,
    pub generation: u32,
    pub is_rtx: bool,
    pub is_red: bool,
    pub session_key: &'a str,
}

/// Per-track QST1 receive counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TrackStats {
    pub track_id: u32,
    pub source_epoch: u32,
    pub played_ms: u32,
    pub concealed_ms: u32,
    pub underruns: u32,
    pub buffer_ms: u32,
    pub packets_lost: u32,
    pub packets_recovered: u32,
}

/// Aggregate QST1 audio health counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HealthStats {
    pub max_glitch_ms: u32,
    pub uplink_drops: u32,
}

/// Canonical Opus DTX / silence packet check.
pub fn opus_silence(payload: &[u8]) -> bool {
    matches!(payload.len(), 1 | 2) || payload == [0xf8, 0xff, 0xfe]
}

/// Compute the 48 kHz sample count of an Opus packet from its RFC 6716 TOC byte.
pub fn opus_packet_samples(pkt: &[u8]) -> Option<usize> {
    let toc = *pkt.first()?;
    let config = toc >> 3;
    let frame_samples: usize = if config < 12 {
        match config & 3 {
            0 => 480,
            1 => 960,
            2 => 1920,
            _ => 2880,
        }
    } else if config < 16 {
        if (config & 1) == 0 {
            480
        } else {
            960
        }
    } else {
        match config & 3 {
            0 => 120,
            1 => 240,
            2 => 480,
            _ => 960,
        }
    };
    let frames = match toc & 3 {
        0 => 1,
        1 | 2 => 2,
        _ => {
            let count = (*pkt.get(1)? & 0x3f) as usize;
            if count == 0 {
                return None;
            }
            count
        }
    };
    let total = frame_samples.checked_mul(frames)?;
    (total > 0 && total <= MAX_OPUS_PACKET_SAMPLES).then_some(total)
}

/// Validate that an Opus payload carries a supported 2.5 ms-multiple duration <= 120 ms.
pub fn valid_opus_samples(payload: &[u8]) -> Option<usize> {
    let samples = opus_packet_samples(payload)?;
    (samples % 120 == 0 && (samples != FRAME_SAMPLES || payload.len() <= MAX_OPUS_FRAME_BYTES))
        .then_some(samples)
}

/// Write a standard 12-byte RFC 3550 RTP header followed by `payload` into `out`.
pub fn encode_rtp_into(
    pt: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
    payload: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    let total = 12usize.checked_add(payload.len())?;
    if out.len() < total {
        return None;
    }
    out[0] = 0x80;
    out[1] = (u8::from(marker) << 7) | (pt & 0x7f);
    out[2..4].copy_from_slice(&seq.to_be_bytes());
    out[4..8].copy_from_slice(&ts.to_be_bytes());
    out[8..12].copy_from_slice(&ssrc.to_be_bytes());
    out[12..total].copy_from_slice(payload);
    Some(total)
}

#[inline]
fn compute_rms_impl<const FINITE_ONLY: bool>(pcm: &[f32]) -> f32 {
    if pcm.is_empty() {
        return 0.0;
    }
    #[inline]
    fn sample(x: f32, finite_only: bool) -> f32 {
        if finite_only && !x.is_finite() {
            0.0
        } else {
            x
        }
    }
    let mut acc = [0.0f32; 4];
    let chunks = pcm.chunks_exact(4);
    let rem = chunks.remainder();
    for c in chunks {
        let v0 = sample(c[0], FINITE_ONLY);
        let v1 = sample(c[1], FINITE_ONLY);
        let v2 = sample(c[2], FINITE_ONLY);
        let v3 = sample(c[3], FINITE_ONLY);
        acc[0] += v0 * v0;
        acc[1] += v1 * v1;
        acc[2] += v2 * v2;
        acc[3] += v3 * v3;
    }
    let mut sum = (acc[0] + acc[1]) + (acc[2] + acc[3]);
    for &s in rem {
        let v = sample(s, FINITE_ONLY);
        sum += v * v;
    }
    let mean = sum / pcm.len() as f32;
    if mean.is_infinite() {
        return 1.0;
    }
    sqrt_f32(mean).min(1.0)
}

/// Compute clamped RMS `[0.0, 1.0]` over mono float PCM.
pub fn compute_rms(pcm: &[f32]) -> f32 {
    compute_rms_impl::<false>(pcm)
}

/// Compute clamped RMS `[0.0, 1.0]` over mono float PCM, ignoring NaN and Inf samples.
pub fn compute_rms_finite(pcm: &[f32]) -> f32 {
    compute_rms_impl::<true>(pcm)
}

/// Extends 16-bit RTP sequence numbers to 64 bits with wraparound headroom.
#[derive(Default)]
pub struct SeqUnwrapper {
    pub last: Option<u64>,
}

impl SeqUnwrapper {
    pub fn unwrap(&mut self, seq: u16) -> u64 {
        let ext = match self.last {
            None => (seq as u64) + (1u64 << 16),
            Some(prev) => {
                let diff = seq.wrapping_sub(prev as u16) as i16 as i64;
                (prev as i64 + diff) as u64
            }
        };
        if self.last.is_none_or(|prev| ext > prev) {
            self.last = Some(ext);
        }
        ext
    }
}

/// Extends 32-bit RTP timestamps to 64 bits with wraparound headroom.
#[derive(Default)]
pub struct TsUnwrapper {
    pub last: Option<u64>,
}

impl TsUnwrapper {
    pub fn unwrap(&mut self, ts: u32) -> u64 {
        let ext = match self.last {
            None => (ts as u64) + (1u64 << 32),
            Some(prev) => {
                let diff = ts.wrapping_sub(prev as u32) as i32 as i64;
                (prev as i64 + diff) as u64
            }
        };
        if self.last.is_none_or(|prev| ext > prev) {
            self.last = Some(ext);
        }
        ext
    }
}

/// Variable-duration Opus packet stored inside [`VarJitter`].
pub struct VarPacket {
    pub ext_seq: u64,
    pub timestamp: u64,
    pub samples: usize,
    pub payload: Vec<u8>,
    pub dtx: bool,
}

pub enum VarPlayout {
    Played,
    Concealed { lost: bool, underrun: bool },
    Silence,
    StarvationSilence,
}

/// Variable-duration Opus jitter/playout queue (10 / 40 / 60 ms / <= 120 ms).
pub struct VarJitter {
    pub buf: Vec<VarPacket>,
    spare_payloads: Vec<Vec<u8>>,
    pub next_ts: Option<u64>,
    pub last_seq: Option<u64>,
    pub last_played_ts: Option<u64>,
    pub started_at_ms: Option<u64>,
    pub in_silence: bool,
    pub plc_run: u32,
    pub ordered: bool,
    min_delay_ms: u32,
    max_delay_ms: u32,
    floor_ms: u32,
    pub held: u32,
    pub merged: u64,
    #[cfg(feature = "tsm")]
    last_tsm_ms: u64,
    #[cfg(feature = "tsm")]
    tsm_scratch: Vec<f32>,
    pub pending_pcm: VecDeque<f32>,
    pub last_duration_samples: usize,
}

impl VarJitter {
    pub fn new(initial_duration_samples: usize) -> Self {
        Self {
            buf: Vec::with_capacity(VAR_JITTER_MAX_PACKETS + 1),
            spare_payloads: Vec::new(),
            next_ts: None,
            last_seq: None,
            last_played_ts: None,
            started_at_ms: None,
            in_silence: false,
            plc_run: 0,
            ordered: false,
            min_delay_ms: PlayoutDelay::DEFAULT.min_ms,
            max_delay_ms: PlayoutDelay::DEFAULT.max_ms,
            floor_ms: 0,
            held: 0,
            merged: 0,
            #[cfg(feature = "tsm")]
            last_tsm_ms: 0,
            #[cfg(feature = "tsm")]
            tsm_scratch: Vec::new(),
            pending_pcm: VecDeque::with_capacity(MAX_OPUS_PACKET_SAMPLES + FRAME_SAMPLES),
            last_duration_samples: initial_duration_samples,
        }
    }

    fn buf_index(&self, ts: u64) -> Result<usize, usize> {
        self.buf.binary_search_by_key(&ts, |p| p.timestamp)
    }

    pub fn has(&self, ts: u64) -> bool {
        self.buf_index(ts).is_ok()
    }

    fn recycle(&mut self, bytes: Vec<u8>) {
        if self.spare_payloads.len() <= VAR_JITTER_MAX_PACKETS {
            self.spare_payloads.push(bytes);
        }
    }

    fn take_spare(&mut self) -> Vec<u8> {
        self.spare_payloads
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(MAX_OPUS_FRAME_BYTES))
    }

    fn discard_front(&mut self) -> bool {
        if self.buf.is_empty() {
            return false;
        }
        let p = self.buf.remove(0);
        self.recycle(p.payload);
        true
    }

    pub fn set_ordered(&mut self, ordered: bool) {
        self.ordered = ordered;
    }

    fn max_stall_advance_frames(&self) -> u32 {
        if self.ordered {
            VAR_JITTER_MAX_PLC_RUN.max(VAR_JITTER_MAX_HOLD_FRAMES)
        } else {
            VAR_JITTER_MAX_PLC_RUN
        }
    }

    fn max_buffered_samples(&self, newest_samples: usize) -> usize {
        if self.ordered {
            (self.max_delay_ms.max(260) as usize + 800) * (SAMPLE_RATE as usize / 1000)
        } else {
            (self.max_delay_ms.max(self.target_delay_ms()) as usize * (SAMPLE_RATE as usize / 1000))
                .max(self.target_samples() + newest_samples)
        }
    }

    fn target_delay_ms(&self) -> u32 {
        let base = if self.ordered {
            self.min_delay_ms.max(60)
        } else {
            self.min_delay_ms
        };
        base.max(self.floor_ms)
    }

    fn target_samples(&self) -> usize {
        self.target_delay_ms() as usize * (SAMPLE_RATE as usize / 1000)
    }

    pub fn buffered_samples(&self) -> usize {
        self.pending_pcm.len() + self.buf.iter().map(|p| p.samples).sum::<usize>()
    }

    pub fn level_ms(&self) -> u32 {
        (self.buffered_samples() / (SAMPLE_RATE as usize / 1000)) as u32
    }

    pub fn push(&mut self, pkt: VarPacket, arrival_ms: u64) {
        if self.last_played_ts.is_some_and(|l| pkt.timestamp <= l) {
            self.recycle(pkt.payload);
            return;
        }
        if let Some(next_ts) = self.next_ts {
            if pkt.timestamp < next_ts {
                self.recycle(pkt.payload);
                return;
            }
        } else if self.started_at_ms.is_none() {
            self.started_at_ms = Some(arrival_ms);
        }
        let Err(insert_idx) = self.buf_index(pkt.timestamp) else {
            self.recycle(pkt.payload);
            return;
        };
        let mut evicted = false;
        while self.buf.len() >= VAR_JITTER_MAX_PACKETS {
            if self.discard_front() {
                evicted = true;
            } else {
                break;
            }
        }
        let newest_samples = pkt.samples;
        self.last_duration_samples = newest_samples;
        let idx = if evicted {
            self.buf_index(pkt.timestamp).unwrap_or_else(|i| i)
        } else {
            insert_idx
        };
        self.buf.insert(idx, pkt);
        if evicted {
            if let (Some(nt), Some(front)) = (self.next_ts, self.buf.first()) {
                if front.timestamp > nt {
                    self.next_ts = Some(front.timestamp);
                    self.in_silence = false;
                    self.plc_run = 0;
                }
            }
        }
        self.trim_excess(newest_samples);
    }

    fn trim_excess(&mut self, newest_samples: usize) {
        if self.buffered_samples() <= self.max_buffered_samples(newest_samples) {
            return;
        }
        let target = self.target_samples() + newest_samples;
        let mut trimmed = false;
        while self.buffered_samples() > target && self.buf.len() > 1 {
            if self.discard_front() {
                trimmed = true;
            } else {
                break;
            }
        }
        if trimmed && self.next_ts.is_some() {
            self.next_ts = self.buf.first().map(|p| p.timestamp);
            self.in_silence = false;
            self.plc_run = 0;
        }
    }

    fn conceal<C: AudioCodec>(
        &mut self,
        codec: &mut C,
        id: u32,
        dec_scratch: &mut [f32],
        next_ts: u64,
        step: usize,
    ) {
        let step = (step / 120).max(1) * 120;
        let buf = &mut dec_scratch[..step];
        buf.fill(0.0);
        let _ = codec.decode(id, None, buf);
        self.pending_pcm.extend(buf.iter().copied());
        self.next_ts = Some(next_ts + step as u64);
        self.plc_run += 1;
    }

    pub fn render_20ms<C: AudioCodec>(
        &mut self,
        now_ms: u64,
        id: u32,
        codec: &mut C,
        dec_scratch: &mut [f32],
        out: &mut [f32],
    ) -> VarPlayout {
        let mut played_any = false;
        let mut concealed_any = false;
        let mut lost_any = false;
        let mut underrun_any = false;

        while self.pending_pcm.len() < FRAME_SAMPLES {
            if let Some(next_ts) = self.next_ts {
                while self.buf.first().is_some_and(|p| p.timestamp < next_ts) {
                    self.discard_front();
                }
            } else {
                let Some(first_pkt) = self.buf.first() else {
                    break;
                };
                let first_ts = first_pkt.timestamp;
                let mut contig = 0usize;
                let mut expected = first_ts;
                for p in &self.buf {
                    if p.timestamp != expected {
                        break;
                    }
                    contig += p.samples;
                    expected += p.samples as u64;
                }
                let ready = contig >= self.target_samples()
                    || self.started_at_ms.is_some_and(|s| {
                        now_ms.saturating_sub(s) >= u64::from(self.target_delay_ms())
                    });
                if !ready {
                    break;
                }
                self.next_ts = Some(first_ts);
            }

            let mut next_ts = self.next_ts.unwrap();
            if let Ok(idx) = self.buf_index(next_ts) {
                let p = self.buf.remove(idx);
                self.held = 0;
                let n = p.samples.min(dec_scratch.len());
                let buf = &mut dec_scratch[..n];
                if codec.decode(id, Some(&p.payload), buf) {
                    #[cfg(feature = "tsm")]
                    let compressed = if self.ordered
                        && !p.dtx
                        && n >= FRAME_SAMPLES
                        && self.buffered_samples() > self.target_samples() + 2 * FRAME_SAMPLES
                        && now_ms.saturating_sub(self.last_tsm_ms) >= 60
                    {
                        self.tsm_scratch.clear();
                        let cut = tsm::compress(
                            &buf[..FRAME_SAMPLES],
                            tsm::MAX_PERIOD,
                            &mut self.tsm_scratch,
                        );
                        if cut > 0 {
                            self.last_tsm_ms = now_ms;
                            self.pending_pcm.extend(self.tsm_scratch.iter().copied());
                            self.pending_pcm
                                .extend(buf[FRAME_SAMPLES..].iter().copied());
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    #[cfg(not(feature = "tsm"))]
                    let compressed = false;
                    if !compressed {
                        self.pending_pcm.extend(buf.iter().copied());
                    }
                    played_any = true;
                    self.plc_run = 0;
                } else {
                    buf.fill(0.0);
                    let _ = codec.decode(id, None, buf);
                    self.pending_pcm.extend(buf.iter().copied());
                    concealed_any = true;
                }
                self.next_ts = Some(next_ts + p.samples as u64);
                let end_ts = next_ts.saturating_add(p.samples.saturating_sub(1) as u64);
                if self.last_played_ts.is_none_or(|l| end_ts > l) {
                    self.last_played_ts = Some(end_ts);
                }
                self.last_seq = Some(p.ext_seq);
                self.last_duration_samples = p.samples;
                self.in_silence = p.dtx;
                self.recycle(p.payload);
                continue;
            }

            if let Some(first_pkt) = self.buf.first() {
                let first_ts = first_pkt.timestamp;
                let contiguous = self
                    .last_seq
                    .is_some_and(|s| first_pkt.ext_seq == s.saturating_add(1));
                if self.held > 0 && !contiguous && !self.in_silence {
                    let skip =
                        ((first_ts.saturating_sub(next_ts)) / FRAME_TS).min(self.held as u64);
                    let carried_plc = self.held.min(VAR_JITTER_MAX_PLC_RUN);
                    self.held = 0;
                    self.plc_run = self.plc_run.saturating_add(carried_plc);
                    self.merged = self.merged.saturating_add(skip);
                    next_ts = next_ts.saturating_add(skip * FRAME_TS);
                    self.next_ts = Some(next_ts);
                    if first_ts == next_ts {
                        continue;
                    }
                }
                if contiguous || self.in_silence || self.plc_run >= VAR_JITTER_MAX_PLC_RUN {
                    self.in_silence = true;
                    self.next_ts = None;
                    self.started_at_ms = Some(now_ms);
                    self.plc_run = 0;
                    self.held = 0;
                    break;
                }
                let gap = usize::try_from(first_ts.saturating_sub(next_ts)).unwrap_or(usize::MAX);
                let step = self
                    .last_duration_samples
                    .min(gap)
                    .min(dec_scratch.len())
                    .min(FRAME_SAMPLES);
                self.conceal(codec, id, dec_scratch, next_ts, step);
                self.next_ts = Some(self.next_ts.unwrap_or(first_ts).min(first_ts));
                concealed_any = true;
                lost_any = true;
                underrun_any = true;
                continue;
            }

            if self.in_silence {
                self.next_ts = None;
                self.started_at_ms = None;
                self.plc_run = 0;
                self.held = 0;
                break;
            }
            if self.ordered && self.held < VAR_JITTER_MAX_HOLD_FRAMES {
                self.held += 1;
                if self.held <= VAR_JITTER_MAX_PLC_RUN {
                    let buf = &mut dec_scratch[..FRAME_SAMPLES];
                    buf.fill(0.0);
                    let _ = codec.decode(id, None, buf);
                    self.pending_pcm.extend(buf.iter().copied());
                    concealed_any = true;
                    underrun_any = true;
                }
                break;
            }
            if self.plc_run >= VAR_JITTER_MAX_PLC_RUN || self.held > 0 {
                let consumed = if self.held > 0 {
                    next_ts.saturating_add(self.held.saturating_sub(1) as u64 * FRAME_TS)
                } else {
                    next_ts.saturating_sub(1)
                };
                if (next_ts > 0 || self.held > 0)
                    && self.last_played_ts.is_none_or(|l| consumed > l)
                {
                    self.last_played_ts = Some(consumed);
                }
                self.in_silence = true;
                self.next_ts = None;
                self.started_at_ms = None;
                self.plc_run = 0;
                self.held = 0;
                break;
            }
            let step = self
                .last_duration_samples
                .clamp(120, FRAME_SAMPLES)
                .min(dec_scratch.len());
            self.conceal(codec, id, dec_scratch, next_ts, step);
            concealed_any = true;
            lost_any = true;
            underrun_any = true;
        }

        if self.pending_pcm.is_empty() && !played_any && !concealed_any {
            return if self.next_ts.is_some() && !self.in_silence {
                VarPlayout::StarvationSilence
            } else {
                VarPlayout::Silence
            };
        }
        let avail = self.pending_pcm.len().min(FRAME_SAMPLES);
        for slot in out.iter_mut().take(avail) {
            *slot = self.pending_pcm.pop_front().unwrap_or(0.0);
        }
        if avail < FRAME_SAMPLES {
            if avail > 0 {
                fade_tail_to_zero(&mut out[..avail]);
            }
            out[avail..FRAME_SAMPLES].fill(0.0);
        }
        if concealed_any {
            VarPlayout::Concealed {
                lost: lost_any,
                underrun: underrun_any,
            }
        } else {
            VarPlayout::Played
        }
    }
}

/// Kind of inbound media frame fed to [`RxTrack`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RxFrameKind {
    Primary,
    Retransmit,
    Redundant,
}

/// Per-source receive state (jitter buffer, NACK tracker, RTCP stats, QST1 counters).
pub struct RxTrack {
    pub jitter: JitterBuffer,
    pub var_jitter: Option<VarJitter>,
    pub first_20ms_arrival_ms: Option<u64>,
    pub next_20ms_ts: Option<u64>,
    pub last_20ms_seq: Option<u64>,
    pub seq_unwrap: SeqUnwrapper,
    pub ts_unwrap: TsUnwrapper,
    ts_probation: Option<(u16, u32)>,
    late_reanchor_run: u8,
    late_reanchor_last: Option<(u16, u32)>,
    pub receiver_id: u32,
    pub participant_id: u32,
    pub track_id: u32,
    pub primary_ssrc: u32,
    pub nack: NackTracker,
    pub source_stats: Option<SourceStats>,
    pub last_nack_ms: u64,
    pub last_floor_decay_ms: u64,
    pub active_floor_ms: u32,
    /// Smoothed time from NACK to retransmission. Spans the whole path to the sender, where
    /// the transport RTT stops at the SFU.
    repair_rtt_ms: Option<u32>,
    pub session_key: String,
    pub session_key_pid: u32,
    pub session_key_gen: u32,
    pub source_epoch: u32,
    pub played_ms: u32,
    pub concealed_ms: u32,
    pub underruns: u32,
    pub packets_lost: u32,
    pub packets_recovered: u32,
    pub glitch_run_ms: u32,
    pub max_glitch_ms: u32,
    pub last_used_ms: u64,
    pub pcm_fifo: VecDeque<f32>,
    pub tsm_scratch: Vec<f32>,
    pub last_tsm_ms: u64,
    pub level: LevelTracker,
}

impl RxTrack {
    fn new_jitter(range: PlayoutDelay) -> JitterBuffer {
        let cfg = JitterConfig::default();
        let capacity = cfg.max_packets;
        let mut jitter = JitterBuffer::new(cfg);
        jitter.set_range(range);
        // Keep one spare for the incoming packet before a full queue evicts its oldest.
        jitter.spare_payloads = (0..=capacity)
            .map(|_| Vec::with_capacity(MAX_OPUS_FRAME_BYTES))
            .collect();
        jitter
    }

    pub fn new(
        receiver_id: u32,
        participant_id: u32,
        track_id: u32,
        source_epoch: u32,
        now_ms: u64,
    ) -> Self {
        Self {
            jitter: Self::new_jitter(PlayoutDelay::DEFAULT),
            var_jitter: None,
            first_20ms_arrival_ms: None,
            next_20ms_ts: None,
            last_20ms_seq: None,
            seq_unwrap: SeqUnwrapper::default(),
            ts_unwrap: TsUnwrapper::default(),
            ts_probation: None,
            late_reanchor_run: 0,
            late_reanchor_last: None,
            receiver_id,
            participant_id,
            track_id,
            primary_ssrc: 0,
            nack: NackTracker::default().with_reorder_wait_ms(15),
            source_stats: None,
            last_nack_ms: 0,
            last_floor_decay_ms: 0,
            active_floor_ms: 0,
            repair_rtt_ms: None,
            session_key: String::new(),
            session_key_pid: 0,
            session_key_gen: 0,
            source_epoch,
            played_ms: 0,
            concealed_ms: 0,
            underruns: 0,
            packets_lost: 0,
            packets_recovered: 0,
            glitch_run_ms: 0,
            max_glitch_ms: 0,
            last_used_ms: now_ms,
            pcm_fifo: VecDeque::with_capacity(4 * FRAME_SAMPLES),
            tsm_scratch: Vec::with_capacity(2 * FRAME_SAMPLES),
            last_tsm_ms: 0,
            level: LevelTracker::new(),
        }
    }

    pub fn promote_to_var_jitter(&mut self, initial_duration_samples: usize) -> &mut VarJitter {
        if self.var_jitter.is_none() {
            let mut vj = VarJitter::new(initial_duration_samples);
            vj.ordered = self.jitter.is_ordered();
            vj.min_delay_ms = self.jitter.range().min_ms;
            vj.max_delay_ms = self.jitter.range().max_ms;
            vj.floor_ms = self.active_floor_ms;
            let live_next_ts = self.jitter.next_ts();
            let live_started = self.jitter.started_at_ms();
            let live_in_silence = self.jitter.in_silence();
            let live_last_played = self.jitter.last_played_ts();
            vj.next_ts = live_next_ts;
            vj.last_seq = self.last_20ms_seq;
            vj.started_at_ms = live_started;
            vj.in_silence = live_in_silence;
            vj.last_played_ts = live_last_played.map(|l| l.saturating_add(FRAME_TS - 1));
            vj.pending_pcm.extend(self.pcm_fifo.drain(..));
            let start_ms = live_started.unwrap_or(0);
            for p in self.jitter.drain_packets() {
                if live_next_ts.is_none_or(|nt| p.timestamp >= nt) {
                    vj.push(
                        VarPacket {
                            ext_seq: p.ext_seq,
                            timestamp: p.timestamp,
                            samples: FRAME_SAMPLES,
                            payload: p.payload,
                            dtx: p.dtx,
                        },
                        start_ms,
                    );
                }
            }
            self.jitter.reset();
            self.first_20ms_arrival_ms = None;
            self.next_20ms_ts = None;
            self.last_20ms_seq = None;
            self.var_jitter = Some(vj);
        }
        self.var_jitter.as_mut().unwrap()
    }

    /// Change the playout delay range without dropping buffered audio.
    pub fn set_playout_delay(&mut self, range: PlayoutDelay) {
        let range = range.clamped();
        self.jitter.set_range(range);
        if self.active_floor_ms > range.max_ms {
            self.active_floor_ms = range.max_ms;
            self.jitter.set_floor_ms(range.max_ms);
        }
        if let Some(vj) = self.var_jitter.as_mut() {
            vj.min_delay_ms = range.min_ms;
            vj.max_delay_ms = range.max_ms;
            vj.floor_ms = self.active_floor_ms;
        }
    }

    fn reserve_repair_time(&mut self, ms: u32, now_ms: u64) {
        let ms = ms.min(self.jitter.range().max_ms);
        if ms >= self.active_floor_ms {
            self.last_nack_ms = now_ms;
            if ms > self.active_floor_ms {
                self.active_floor_ms = ms;
                self.last_floor_decay_ms = now_ms;
                self.jitter.set_floor_ms(ms);
                if let Some(vj) = self.var_jitter.as_mut() {
                    vj.floor_ms = ms;
                }
            }
        }
    }

    pub fn note_played(&mut self) {
        self.played_ms = self.played_ms.saturating_add(FRAME_MS as u32);
        self.glitch_run_ms = 0;
    }

    pub fn note_fec_recovered(&mut self) {
        self.played_ms = self.played_ms.saturating_add(FRAME_MS as u32);
        self.packets_lost = self.packets_lost.saturating_add(1);
        self.packets_recovered = self.packets_recovered.saturating_add(1);
        self.glitch_run_ms = 0;
    }

    pub fn note_concealed(&mut self, lost: bool, underrun: bool) {
        self.played_ms = self.played_ms.saturating_add(FRAME_MS as u32);
        self.concealed_ms = self.concealed_ms.saturating_add(FRAME_MS as u32);
        if lost {
            self.packets_lost = self.packets_lost.saturating_add(1);
        }
        if underrun {
            self.underruns = self.underruns.saturating_add(1);
        }
        self.glitch_run_ms = self.glitch_run_ms.saturating_add(FRAME_MS as u32);
        if self.glitch_run_ms > self.max_glitch_ms {
            self.max_glitch_ms = self.glitch_run_ms;
        }
    }

    pub fn note_starvation_silence(&mut self) {
        self.underruns = self.underruns.saturating_add(1);
        self.glitch_run_ms = self.glitch_run_ms.saturating_add(FRAME_MS as u32);
        if self.glitch_run_ms > self.max_glitch_ms {
            self.max_glitch_ms = self.glitch_run_ms;
        }
    }

    pub fn stats(&self) -> TrackStats {
        TrackStats {
            track_id: self.receiver_id,
            source_epoch: self.source_epoch,
            played_ms: self.played_ms,
            concealed_ms: self.concealed_ms,
            underruns: self.underruns,
            buffer_ms: self.var_jitter.as_ref().map_or_else(
                || {
                    self.jitter
                        .level_ms()
                        .saturating_add((self.pcm_fifo.len() / 48) as u32)
                },
                VarJitter::level_ms,
            ),
            packets_lost: self.packets_lost,
            packets_recovered: self.packets_recovered,
        }
    }

    pub fn reset_rebuffer(&mut self) {
        if self.var_jitter.take().is_some() {
            // Promotion transferred the buffered payloads to the variable queue.
            self.jitter = Self::new_jitter(self.jitter.range());
        } else {
            self.jitter.reset();
        }
        self.first_20ms_arrival_ms = None;
        self.next_20ms_ts = None;
        self.last_20ms_seq = None;
        self.nack.reset();
        self.pcm_fifo.clear();
        self.last_tsm_ms = 0;
        self.active_floor_ms = 0;
        self.glitch_run_ms = 0;
        self.late_reanchor_run = 0;
        self.late_reanchor_last = None;
    }

    /// Two-packet probation for implausible primary RTP timestamp jumps.
    /// Returns `Ok(true)` when a jump was confirmed and state was re-anchored,
    /// `Ok(false)` for normal packets, and `Err(())` to drop a single suspect jump.
    fn check_primary_ts_jump(&mut self, seq: u16, ts: u32) -> Result<bool, ()> {
        let Some(last_ts) = self.ts_unwrap.last else {
            self.ts_probation = None;
            return Ok(false);
        };
        let diff = ts.wrapping_sub(last_ts as u32) as i32;
        if diff.unsigned_abs() <= MAX_TS_JUMP_SAMPLES {
            self.ts_probation = None;
            return Ok(false);
        }
        if let Some((p_seq, p_ts)) = self.ts_probation {
            let dseq = seq.wrapping_sub(p_seq);
            let dts = ts.wrapping_sub(p_ts) as i32;
            if dseq == 1 && dts > 0 && dts <= SAMPLE_RATE as i32 {
                self.ts_probation = None;
                self.ts_unwrap.last = None;
                self.reset_rebuffer();
                return Ok(true);
            }
        }
        self.ts_probation = Some((seq, ts));
        Err(())
    }

    fn push_frame_inner(
        &mut self,
        seq: u16,
        ts: u32,
        payload: &[u8],
        packet_samples: usize,
        arrival_ms: u64,
        kind: RxFrameKind,
    ) -> (bool, u64, bool) {
        let mut ext_seq = self.seq_unwrap.unwrap(seq);
        let mut ext_ts = self.ts_unwrap.unwrap(ts);
        let dtx = opus_silence(payload);
        let mut reanchored = false;
        for attempt in 0..2 {
            if packet_samples == FRAME_SAMPLES
                && matches!(kind, RxFrameKind::Primary)
                && self.var_jitter.as_ref().is_some_and(|vj| {
                    vj.next_ts.is_none()
                        && vj.buf.is_empty()
                        && vj.pending_pcm.is_empty()
                        && vj.last_played_ts.is_none_or(|l| ext_ts > l)
                })
            {
                if let Some(vj) = self.var_jitter.take() {
                    self.jitter.reset();
                    self.jitter.set_ordered(vj.ordered);
                    self.jitter.set_floor_ms(self.active_floor_ms);
                    self.jitter.set_last_played_ts(vj.last_played_ts);
                    let needed = JitterConfig::default().max_packets + 1;
                    while self.jitter.spare_payloads.len() < needed {
                        self.jitter
                            .spare_payloads
                            .push(Vec::with_capacity(MAX_OPUS_FRAME_BYTES));
                    }
                }
            }
            if packet_samples != FRAME_SAMPLES
                && self.var_jitter.is_none()
                && self.jitter.accepts(ext_ts)
                && !self.jitter.has(ext_ts)
            {
                self.promote_to_var_jitter(packet_samples);
            }
            let (kept, rejected_as_late, far_behind_concealment, buf_empty) =
                if let Some(vj) = self.var_jitter.as_mut() {
                    let late = vj.next_ts.is_some_and(|n| ext_ts < n)
                        || vj.last_played_ts.is_some_and(|l| ext_ts <= l);
                    let far_behind = vj.last_played_ts.is_some_and(|l| {
                        l.saturating_sub(ext_ts) > vj.max_stall_advance_frames() as u64 * FRAME_TS
                    });
                    let empty = vj.buf.is_empty() && vj.pending_pcm.is_empty();
                    let is_new = !late && !vj.has(ext_ts);
                    if !is_new {
                        (false, late, far_behind, empty)
                    } else {
                        let mut bytes = vj.take_spare();
                        bytes.clear();
                        bytes.extend_from_slice(payload);
                        vj.push(
                            VarPacket {
                                ext_seq,
                                timestamp: ext_ts,
                                samples: packet_samples,
                                payload: bytes,
                                dtx,
                            },
                            arrival_ms,
                        );
                        (true, false, false, empty)
                    }
                } else {
                    if self.first_20ms_arrival_ms.is_none() {
                        self.first_20ms_arrival_ms = Some(arrival_ms);
                    }
                    let late = !self.jitter.accepts(ext_ts);
                    let far_behind = self.jitter.last_played_ts().is_some_and(|l| {
                        l.saturating_sub(ext_ts)
                            > self.jitter.max_stall_advance_frames() as u64 * FRAME_TS
                    });
                    let empty = self.jitter.is_empty() && self.pcm_fifo.is_empty();
                    if matches!(kind, RxFrameKind::Redundant) && (late || self.jitter.has(ext_ts)) {
                        return (false, ext_ts, reanchored);
                    }
                    let Some(mut bytes) = self.jitter.spare_payloads.pop() else {
                        return (false, ext_ts, reanchored);
                    };
                    bytes.clear();
                    bytes.extend_from_slice(payload);
                    let pkt = Packet {
                        ext_seq,
                        timestamp: ext_ts,
                        payload: bytes,
                        dtx,
                    };
                    let kept = match kind {
                        RxFrameKind::Redundant => self.jitter.push_redundant(pkt),
                        RxFrameKind::Retransmit => {
                            let is_new = !late && !self.jitter.has(ext_ts);
                            self.jitter.push_retransmit(pkt, arrival_ms);
                            is_new
                        }
                        RxFrameKind::Primary => self.jitter.push_checked(pkt, arrival_ms),
                    };
                    (kept, late, far_behind, empty)
                };
            if matches!(kind, RxFrameKind::Primary) {
                if kept {
                    self.late_reanchor_run = 0;
                    self.late_reanchor_last = None;
                } else if attempt == 0 && rejected_as_late && far_behind_concealment && buf_empty {
                    if let Some((last_seq, last_ts)) = self.late_reanchor_last {
                        let dseq = seq.wrapping_sub(last_seq) as i16;
                        let dts = ts.wrapping_sub(last_ts) as i32;
                        if dseq > 0 && dseq <= 10 && dts > 0 && dts <= SAMPLE_RATE as i32 {
                            self.late_reanchor_run = self.late_reanchor_run.saturating_add(1);
                        } else {
                            self.late_reanchor_run = 1;
                        }
                    } else {
                        self.late_reanchor_run = 1;
                    }
                    self.late_reanchor_last = Some((seq, ts));
                    if self.late_reanchor_run >= LATE_REANCHOR_THRESHOLD {
                        self.ts_probation = None;
                        self.ts_unwrap.last = None;
                        self.reset_rebuffer();
                        ext_seq = self.seq_unwrap.unwrap(seq);
                        ext_ts = self.ts_unwrap.unwrap(ts);
                        reanchored = true;
                        continue;
                    }
                } else {
                    self.late_reanchor_run = 0;
                    self.late_reanchor_last = None;
                }
            }
            return (kept, ext_ts, reanchored);
        }
        (false, ext_ts, reanchored)
    }

    pub fn push_frame(
        &mut self,
        seq: u16,
        ts: u32,
        payload: &[u8],
        packet_samples: usize,
        arrival_ms: u64,
        kind: RxFrameKind,
    ) -> (bool, u64) {
        let (kept, ext_ts, _) =
            self.push_frame_inner(seq, ts, payload, packet_samples, arrival_ms, kind);
        (kept, ext_ts)
    }
}

struct ReporterState {
    ssrc: u32,
    cumulative_lost: i32,
    min_rtt_ms: Option<u32>,
    min_rtt_at_ms: u64,
    last_rtt_at_ms: Option<u64>,
}

/// Shared sans-IO audio media engine used by Rust, Android, and iOS.
pub struct MediaEngine<C: AudioCodec> {
    pub codec: C,
    pub packetizer: Packetizer,
    pub rx_tracks: BTreeMap<u32, RxTrack>,
    pub ssrc_alias: BTreeMap<u32, u32>,
    mixer: Mixer,
    enc_buf: Vec<u8>,
    rtp_buf: Vec<u8>,
    red_buf: Vec<u8>,
    rtx_buf: Vec<u8>,
    rtcp_buf: Vec<u8>,
    dec_buf: Vec<f32>,
    dec_scratch: Vec<f32>,
    pub publish_audio: bool,
    pub pub_dtx: bool,
    pub red: bool,
    pub rtx: bool,
    pub red_pt: u8,
    pub rtx_pt: u8,
    pub rtx_ssrc: u32,
    pub rtx_seq: u16,
    pub rtx_history: RtxHistory,
    pub adaptive_red: AdaptiveRed,
    pub bwe: BitrateController,
    pub applied_bitrate_bps: u32,
    pub tx_packets: u32,
    pub tx_octets: u32,
    pub last_sr_ms: u64,
    sent_sr: bool,
    last_sent: (u32, u64),
    last_encode_ms: Option<u64>,
    pub last_rr_ms: u64,
    last_e2e_rtt_ms: Option<u64>,
    last_report_loss: VecDeque<ReporterState>,
    playout_delay: PlayoutDelay,
    in_dtx_silence: bool,
    prev_tx_len: usize,
    pub loss_hint_pct: u8,
    pub applied_loss_hint_pct: u8,
    pub muted: bool,
    pub track_muted: bool,
    pub next_source_epoch: u32,
    pub uplink_drops: u32,
    pub tx_red_sent: u64,
    pub tx_rtx_sent: u64,
    pub rx_red_recovered: u64,
    pub rx_rtx_recovered: u64,
    pub last_tx_rms: f32,
    pub last_rx_rms: f32,
    pub audio_level_interval_ms: u32,
    pub audio_level_ext_id: u8,
    tx_level: LevelTracker,
    last_level_flush_ms: Option<u64>,
    removed_levels: Vec<TrackAudioLevel>,
}

impl<C: AudioCodec> MediaEngine<C> {
    pub fn new(mut codec: C, tx: TxConfig) -> Self {
        let base_bps = tx.bitrate_bps.clamp(MIN_OPUS_BPS, MAX_OPUS_BPS);
        codec.set_bitrate(base_bps as i32);
        codec.set_dtx(tx.dtx);
        let rtx_valid = tx.rtx && tx.rtx_pt != 0 && tx.rtx_ssrc != 0 && tx.rtx_ssrc != tx.ssrc;
        Self {
            codec,
            packetizer: Packetizer::new(tx.ssrc, tx.payload_type, 1, tx.initial_seq, tx.initial_ts),
            rx_tracks: BTreeMap::new(),
            ssrc_alias: BTreeMap::new(),
            mixer: Mixer::new(FRAME_SAMPLES),
            enc_buf: vec![0u8; MAX_OPUS_FRAME_BYTES],
            rtp_buf: vec![0u8; 12 + MAX_OPUS_FRAME_BYTES],
            red_buf: vec![0u8; MAX_RED_DATAGRAM],
            rtx_buf: vec![0u8; 12 + 2 + MAX_OPUS_FRAME_BYTES],
            rtcp_buf: Vec::with_capacity(8 + 24 * MAX_RX_TRACKS),
            dec_buf: vec![0.0f32; FRAME_SAMPLES],
            dec_scratch: vec![0.0f32; MAX_OPUS_PACKET_SAMPLES],
            publish_audio: tx.publish,
            pub_dtx: tx.dtx,
            red: tx.red && tx.red_pt != 0,
            rtx: rtx_valid,
            red_pt: if tx.red { tx.red_pt } else { 0 },
            rtx_pt: if rtx_valid { tx.rtx_pt } else { 0 },
            rtx_ssrc: if rtx_valid { tx.rtx_ssrc } else { 0 },
            rtx_seq: tx.initial_rtx_seq,
            rtx_history: RtxHistory::with_payload_capacity(MAX_OPUS_FRAME_BYTES),
            adaptive_red: AdaptiveRed::new(),
            bwe: BitrateController::new(base_bps),
            applied_bitrate_bps: base_bps,
            tx_packets: 0,
            tx_octets: 0,
            last_sr_ms: 0,
            sent_sr: false,
            last_sent: (0, 0),
            last_encode_ms: None,
            last_rr_ms: 0,
            last_e2e_rtt_ms: None,
            last_report_loss: VecDeque::with_capacity(MAX_RTCP_REPORTERS),
            playout_delay: PlayoutDelay::DEFAULT,
            in_dtx_silence: false,
            prev_tx_len: 0,
            loss_hint_pct: BASE_LOSS_HINT_PCT,
            applied_loss_hint_pct: BASE_LOSS_HINT_PCT,
            muted: false,
            track_muted: false,
            next_source_epoch: 2,
            uplink_drops: 0,
            tx_red_sent: 0,
            tx_rtx_sent: 0,
            rx_red_recovered: 0,
            rx_rtx_recovered: 0,
            last_tx_rms: 0.0,
            last_rx_rms: 0.0,
            audio_level_interval_ms: 0,
            audio_level_ext_id: DEFAULT_AUDIO_LEVEL_EXT_ID,
            tx_level: LevelTracker::new(),
            last_level_flush_ms: None,
            removed_levels: Vec::with_capacity(MAX_RX_TRACKS),
        }
    }

    pub fn alloc_source_epoch(&mut self) -> u32 {
        let e = self.next_source_epoch;
        self.next_source_epoch = self.next_source_epoch.saturating_add(1).max(1);
        e
    }

    pub fn clear_red_history(&mut self) {
        self.prev_tx_len = 0;
    }

    pub fn clear_dtx_silence(&mut self) {
        self.in_dtx_silence = false;
    }

    pub fn reset_tx_state(&mut self) {
        self.clear_red_history();
        self.in_dtx_silence = false;
        self.rtx_history.clear();
        self.adaptive_red.reset();
        self.bwe.reset();
        self.tx_packets = 0;
        self.tx_octets = 0;
        self.last_e2e_rtt_ms = None;
        self.last_report_loss.clear();
        self.last_sr_ms = 0;
        self.sent_sr = false;
        self.last_encode_ms = None;
        if !self.publish_audio {
            self.tx_level.force_silence();
        }
    }

    pub fn configure_tx(&mut self, tx: TxConfig) {
        self.publish_audio = tx.publish;
        let effective_ssrc = if tx.ssrc != 0 {
            tx.ssrc
        } else {
            self.packetizer.ssrc
        };
        if !tx.preserve_clock || !tx.publish {
            self.last_encode_ms = None;
        }
        self.red_pt = if tx.red { tx.red_pt } else { 0 };
        self.red = tx.red && tx.red_pt != 0;
        let rtx_valid =
            tx.rtx && tx.rtx_pt != 0 && tx.rtx_ssrc != 0 && tx.rtx_ssrc != effective_ssrc;
        self.rtx_pt = if rtx_valid { tx.rtx_pt } else { 0 };
        self.rtx = rtx_valid;
        self.rtx_ssrc = if rtx_valid { tx.rtx_ssrc } else { 0 };
        if self.pub_dtx != tx.dtx {
            self.pub_dtx = tx.dtx;
            self.codec.set_dtx(tx.dtx);
        }
        if tx.bitrate_bps > 0 {
            self.set_base_bitrate(tx.bitrate_bps);
        }
        if !tx.preserve_clock && tx.ssrc != 0 {
            let inc = self.alloc_source_epoch();
            self.packetizer =
                Packetizer::new(tx.ssrc, tx.payload_type, inc, tx.initial_seq, tx.initial_ts);
            self.rtx_seq = tx.initial_rtx_seq;
            self.reset_tx_state();
        } else {
            self.packetizer.payload_type = tx.payload_type;
            if tx.ssrc != 0 && self.packetizer.ssrc != tx.ssrc {
                self.packetizer.ssrc = tx.ssrc;
                self.packetizer.source_epoch = self.alloc_source_epoch();
                self.packetizer.set_silence();
                self.rtx_history.clear();
                self.clear_red_history();
                self.tx_packets = 0;
                self.tx_octets = 0;
                self.in_dtx_silence = false;
                self.last_encode_ms = None;
                self.last_report_loss.clear();
                self.last_e2e_rtt_ms = None;
                self.last_sr_ms = 0;
                self.sent_sr = false;
            }
            if !tx.publish {
                self.reset_tx_state();
                self.packetizer.set_silence();
            }
        }
    }

    pub fn set_audio_level_interval_ms(&mut self, interval_ms: u32) {
        if interval_ms == 0 {
            self.audio_level_interval_ms = 0;
            self.last_level_flush_ms = None;
            self.tx_level.reset();
            for tr in self.rx_tracks.values_mut() {
                tr.level.reset();
            }
            self.removed_levels.clear();
            return;
        }
        let clamped = interval_ms.clamp(MIN_AUDIO_LEVEL_INTERVAL_MS, MAX_AUDIO_LEVEL_INTERVAL_MS);
        if self.audio_level_interval_ms == 0 {
            self.last_level_flush_ms = None;
        }
        self.audio_level_interval_ms = clamped;
    }

    pub fn set_audio_level_ext_id(&mut self, ext_id: u8) {
        self.audio_level_ext_id = ext_id;
    }

    fn queue_removed_level(interval_ms: u32, removed: &mut Vec<TrackAudioLevel>, tr: &RxTrack) {
        if interval_ms == 0 || !tr.level.emitted_active() || removed.len() >= MAX_RX_TRACKS {
            return;
        }
        if removed
            .iter()
            .any(|e| e.participant_id == tr.participant_id && e.track_id == tr.track_id)
        {
            return;
        }
        removed.push(TrackAudioLevel {
            participant_id: tr.participant_id,
            track_id: tr.track_id,
            ssrc: tr.primary_ssrc,
            level: 0.0,
            dbov: 127,
            is_speaking: false,
            is_local: false,
            from_extension: false,
        });
    }

    pub fn set_base_bitrate(&mut self, bps: u32) {
        let clamped = bps.clamp(MIN_OPUS_BPS, MAX_OPUS_BPS);
        self.bwe.set_base_bitrate(clamped);
        self.applied_bitrate_bps = clamped;
        self.codec.set_bitrate(clamped as i32);
    }

    /// Set the playout delay range for every current and future remote track.
    /// Out-of-range values are clamped ([`PlayoutDelay::clamped`]).
    pub fn set_playout_delay(&mut self, range: PlayoutDelay) {
        self.playout_delay = range.clamped();
        for tr in self.rx_tracks.values_mut() {
            tr.set_playout_delay(self.playout_delay);
        }
    }

    pub fn playout_delay(&self) -> PlayoutDelay {
        self.playout_delay
    }

    pub fn set_dtx(&mut self, enabled: bool) {
        self.pub_dtx = enabled;
        self.codec.set_dtx(enabled);
    }

    pub fn set_loss_hint(&mut self, pct: u8) {
        let clamped = pct.min(MAX_LOSS_HINT_PCT);
        self.loss_hint_pct = clamped;
        self.applied_loss_hint_pct = clamped;
        self.codec.set_loss_hint(clamped);
    }

    pub fn set_muted(&mut self, muted: bool) {
        self.muted = muted;
        if muted {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.last_tx_rms = 0.0;
            self.tx_level.force_silence();
        }
    }

    pub fn on_path_changed(&mut self) {
        self.last_e2e_rtt_ms = None;
        self.last_report_loss.clear();
        self.bwe.on_path_changed();
        for tr in self.rx_tracks.values_mut() {
            tr.jitter.on_path_changed();
            tr.nack.on_path_changed();
            tr.active_floor_ms = 0;
            if let Some(vj) = tr.var_jitter.as_mut() {
                vj.floor_ms = 0;
            }
            tr.repair_rtt_ms = None;
        }
    }

    pub fn reset_rebuffer(&mut self) {
        self.tx_level.force_silence();
        for (&id, tr) in &mut self.rx_tracks {
            tr.reset_rebuffer();
            tr.level.force_silence();
            self.codec.reset_decoder(id);
        }
    }

    fn alloc_free_rx_key(&self, preferred: u32) -> u32 {
        let mut k = if preferred == 0 { 1 } else { preferred };
        while k == 0 || self.rx_tracks.contains_key(&k) {
            k = k.wrapping_add(1);
        }
        k
    }

    pub fn bind_alias(&mut self, ssrc: u32, key: u32) {
        // Keep only the current alias for each decoder across repeated handovers.
        self.ssrc_alias.retain(|_, v| *v != key);
        self.ssrc_alias.insert(ssrc, key);
    }

    pub fn evict_key(&mut self, key: u32) {
        self.codec.close_decoder(key);
        if let Some(tr) = self.rx_tracks.remove(&key) {
            Self::queue_removed_level(self.audio_level_interval_ms, &mut self.removed_levels, &tr);
        }
        self.ssrc_alias.retain(|_, v| *v != key);
    }

    pub fn drop_session(&mut self, session_key: &str) {
        if session_key.is_empty() {
            return;
        }
        let doomed: Vec<u32> = self
            .rx_tracks
            .iter()
            .filter(|(_, tr)| tr.session_key == session_key)
            .map(|(&k, _)| k)
            .collect();
        for k in doomed {
            self.evict_key(k);
        }
    }

    pub fn clear_receivers(&mut self) {
        for (&id, tr) in &self.rx_tracks {
            Self::queue_removed_level(self.audio_level_interval_ms, &mut self.removed_levels, tr);
            self.codec.close_decoder(id);
        }
        self.rx_tracks.clear();
        self.ssrc_alias.clear();
    }

    pub fn note_uplink_drops(&mut self, count: u32) {
        self.uplink_drops = self.uplink_drops.saturating_add(count);
    }

    fn rate_decision(&mut self, is_quic: bool, now_ms: u64) -> media_rtp::bwe::RateDecision {
        let depth = if self.red && self.red_pt != 0 && is_quic {
            // The slowest active listener decides. The peer's delay limit is not on the wire,
            // so assume the default.
            let rtt = self
                .last_report_loss
                .iter()
                .filter(|r| {
                    r.last_rtt_at_ms.is_some_and(|at| {
                        now_ms
                            .checked_sub(at)
                            .is_some_and(|age| age <= media_rtp::bwe::RTT_WINDOW_MS)
                    })
                })
                .filter_map(|r| r.min_rtt_ms)
                .max();
            let rtx_too_late = rtt
                .is_some_and(|r| r.saturating_add(REPAIR_MARGIN_MS) > PlayoutDelay::DEFAULT.max_ms);
            self.adaptive_red
                .depth_with_base(self.bwe.base_red_depth(now_ms), rtx_too_late, now_ms)
        } else {
            0
        };
        self.bwe.evaluate(depth, now_ms)
    }

    fn apply_loss_hint(&mut self, red_depth: u8) {
        // RED already carries the previous frame at full quality.
        let hint = if red_depth == 0 {
            self.loss_hint_pct
        } else {
            0
        };
        if hint != self.applied_loss_hint_pct {
            self.applied_loss_hint_pct = hint;
            self.codec.set_loss_hint(hint);
        }
    }

    /// Return the active primary TX SSRC.
    pub fn packetizer_ssrc(&self) -> u32 {
        self.packetizer.ssrc
    }

    /// Return the current BWE/RED rate advice without advancing the TX clock or sequence.
    pub fn rate_advice(&mut self, is_quic: bool, now_ms: u64) -> TxRateAdvice {
        let decision = self.rate_decision(is_quic, now_ms);
        let loss_hint_pct = if decision.red_depth == 0 {
            self.loss_hint_pct
        } else {
            0
        };
        TxRateAdvice {
            opus_bitrate_bps: decision.opus_bitrate_bps,
            red_depth: decision.red_depth,
            loss_hint_pct,
        }
    }

    /// Clear RED history and DTX state across a capture pause.
    pub fn pause_tx_clock(&mut self) {
        self.clear_red_history();
        self.in_dtx_silence = false;
    }

    /// Advance the outbound RTP timestamp by `samples` and mark the next packet.
    pub fn skip_tx_samples(&mut self, samples: u32) {
        self.packetizer.skip_samples(samples);
        self.clear_red_history();
        self.in_dtx_silence = false;
    }

    /// Borrow the last plain primary RTP packet written into the internal buffer.
    pub fn last_primary_rtp(&self, len: usize) -> &[u8] {
        &self.rtp_buf[..len.min(self.rtp_buf.len())]
    }

    /// Adjust TX counters when the caller fell back from a RED datagram to the plain
    /// primary packet (or dropped the frame entirely after send refusal).
    pub fn undo_last_tx_for_fallback(
        &mut self,
        red_wire_len: usize,
        primary_wire_len: usize,
        dropped: bool,
    ) {
        if red_wire_len >= 12 {
            self.tx_red_sent = self.tx_red_sent.saturating_sub(1);
            let red_payload = (red_wire_len - 12) as u32;
            self.tx_octets = self.tx_octets.wrapping_sub(red_payload);
            if dropped {
                self.tx_packets = self.tx_packets.wrapping_sub(1);
                self.uplink_drops = self.uplink_drops.saturating_add(1);
            } else if primary_wire_len >= 12 {
                self.tx_octets = self.tx_octets.wrapping_add((primary_wire_len - 12) as u32);
            }
        } else if dropped {
            self.tx_packets = self.tx_packets.wrapping_sub(1);
            if primary_wire_len >= 12 {
                self.tx_octets = self.tx_octets.wrapping_sub((primary_wire_len - 12) as u32);
            }
            self.uplink_drops = self.uplink_drops.saturating_add(1);
        }
    }

    /// Advance the outbound RTP clock across a capture pause, clearing RED and DTX state.
    pub fn skip_frames(&mut self, count: u64) {
        let n = count.min(500);
        for _ in 0..n {
            self.packetizer.skip_frame();
        }
        self.clear_red_history();
        self.in_dtx_silence = false;
        self.last_encode_ms = self.last_encode_ms.map(|m| m.saturating_add(n * FRAME_MS));
    }

    /// Packetize and emit one externally encoded Opus frame using the engine's
    /// sequence/timestamp clock, DTX suppression, RTX history, and RFC 2198 RED,
    /// supporting explicit sample duration and marker bit.
    /// Returns `(sent, sent_red, primary_rtp_len)`.
    #[allow(clippy::too_many_arguments)]
    pub fn push_encoded_opus_ext(
        &mut self,
        primary: &[u8],
        target_depth: usize,
        max_datagram_bytes: Option<usize>,
        duration_samples: u32,
        force_marker: bool,
        now_ms: u64,
        emit_rtp: impl FnMut(&[u8]) -> bool,
    ) -> (bool, bool, usize) {
        if !self.publish_audio || self.muted || self.track_muted {
            return (false, false, 0);
        }
        let step_samples = if duration_samples != 0 {
            duration_samples
        } else {
            FRAME_SAMPLES as u32
        };
        if primary.is_empty() || primary.len() > MAX_OPUS_FRAME_BYTES {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.packetizer.skip_samples(step_samples);
            return (false, false, 0);
        }
        let n = primary.len();
        self.enc_buf[..n].copy_from_slice(primary);
        self.packetize_enc_buf(
            n,
            target_depth,
            max_datagram_bytes,
            step_samples,
            force_marker,
            now_ms,
            emit_rtp,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn packetize_enc_buf(
        &mut self,
        n: usize,
        target_depth: usize,
        max_datagram_bytes: Option<usize>,
        duration_samples: u32,
        force_marker: bool,
        now_ms: u64,
        mut emit_rtp: impl FnMut(&[u8]) -> bool,
    ) -> (bool, bool, usize) {
        let primary = &self.enc_buf[..n];
        let dtx = opus_silence(primary);
        let step_samples = if duration_samples != 0 {
            duration_samples
        } else {
            FRAME_SAMPLES as u32
        };
        if dtx && self.in_dtx_silence && n <= 1 {
            self.packetizer.skip_samples(step_samples);
            return (false, false, 0);
        }
        let mut hdr = self.packetizer.next_header();
        hdr.marker |= force_marker;
        let Some(pkt_len) = encode_rtp_into(
            hdr.payload_type,
            hdr.marker,
            hdr.sequence,
            hdr.timestamp,
            hdr.ssrc,
            primary,
            &mut self.rtp_buf,
        ) else {
            self.packetizer.skip_samples(step_samples);
            return (false, false, 0);
        };
        if dtx {
            let dtx_fits = max_datagram_bytes.is_none_or(|m| pkt_len < m);
            let sent = dtx_fits && emit_rtp(&self.rtp_buf[..pkt_len]);
            if sent {
                self.last_sent = (hdr.timestamp, now_ms);
                self.tx_packets = self.tx_packets.wrapping_add(1);
                self.tx_octets = self.tx_octets.wrapping_add(n as u32);
                self.packetizer.commit_samples(step_samples, true);
                self.in_dtx_silence = true;
            } else {
                self.uplink_drops = self.uplink_drops.saturating_add(1);
                self.packetizer.skip_samples(step_samples);
            }
            self.clear_red_history();
            return (sent, false, pkt_len);
        }

        self.in_dtx_silence = false;
        self.rtx_history
            .push(hdr.sequence, hdr.timestamp, hdr.marker, primary);

        let mut wire_pkt: &[u8] = &self.rtp_buf[..pkt_len];
        let mut sent_red = false;
        let depth = target_depth.min(RED_MAX_REDUNDANT_BLOCKS);
        if depth > 0 {
            let mut prev = [(0, &[][..]); 3];
            let mut count = 0;
            for back in 1..=depth.min(self.prev_tx_len) {
                let Some(f) = self.rtx_history.get(hdr.sequence.wrapping_sub(back as u16)) else {
                    break;
                };
                count += 1;
                prev[3 - count] = (f.timestamp, f.payload);
            }
            if count > 0 {
                let cap = max_datagram_bytes.map_or(self.red_buf.len(), |m| {
                    m.saturating_sub(1).min(self.red_buf.len())
                });
                if let Some(red_len) = pack_red_multi_into(
                    self.red_pt,
                    hdr.payload_type,
                    hdr.marker,
                    hdr.sequence,
                    hdr.timestamp,
                    hdr.ssrc,
                    &prev[3 - count..],
                    primary,
                    &mut self.red_buf[..cap],
                ) {
                    wire_pkt = &self.red_buf[..red_len];
                    sent_red = true;
                }
            }
        }

        let plain_fits = max_datagram_bytes.is_none_or(|m| pkt_len < m);
        let sent = if sent_red {
            if emit_rtp(wire_pkt) {
                true
            } else if plain_fits {
                sent_red = false;
                emit_rtp(&self.rtp_buf[..pkt_len])
            } else {
                sent_red = false;
                false
            }
        } else if plain_fits {
            emit_rtp(wire_pkt)
        } else {
            false
        };
        if sent {
            self.last_sent = (hdr.timestamp, now_ms);
            self.tx_packets = self.tx_packets.wrapping_add(1);
            let payload_len = if sent_red { wire_pkt.len() - 12 } else { n };
            self.tx_octets = self.tx_octets.wrapping_add(payload_len as u32);
            if sent_red {
                self.tx_red_sent = self.tx_red_sent.saturating_add(1);
            }
        } else {
            self.uplink_drops = self.uplink_drops.saturating_add(1);
        }
        self.packetizer.commit_samples(step_samples, false);
        self.prev_tx_len = (self.prev_tx_len + 1).min(3);
        (sent, sent_red, pkt_len)
    }

    /// Encode one 20 ms mono 48 kHz PCM frame, adapting Opus bitrate, LBRR, and RED depth.
    pub fn encode_frame(
        &mut self,
        pcm: &[f32],
        is_quic: bool,
        max_datagram_bytes: Option<usize>,
        now_ms: u64,
        emit_rtp: impl FnMut(&[u8]) -> bool,
    ) {
        if !self.publish_audio || pcm.len() != FRAME_SAMPLES {
            return;
        }
        if let Some(prev_ms) = self.last_encode_ms {
            let missing_ms = now_ms.saturating_sub(prev_ms).saturating_sub(FRAME_MS);
            if missing_ms >= 60 {
                self.skip_frames(missing_ms / FRAME_MS);
            }
        }
        self.last_encode_ms = Some(now_ms);
        if self.muted || self.track_muted {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.last_tx_rms = 0.0;
            self.tx_level.force_silence();
            self.packetizer.skip_frame();
            return;
        }
        self.last_tx_rms = compute_rms(pcm);
        if self.audio_level_interval_ms > 0 {
            self.tx_level.record_rms(self.last_tx_rms);
        }

        let decision = self.rate_decision(is_quic, now_ms);
        let target_depth = decision.red_depth as usize;
        if decision.opus_bitrate_bps.abs_diff(self.applied_bitrate_bps) >= 2_000 {
            self.codec.set_bitrate(decision.opus_bitrate_bps as i32);
            self.applied_bitrate_bps = decision.opus_bitrate_bps;
        }
        self.apply_loss_hint(decision.red_depth);

        let Some(n) = self.codec.encode(pcm, &mut self.enc_buf) else {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.packetizer.skip_frame();
            return;
        };
        if n == 0 || n > self.enc_buf.len() {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.packetizer.skip_frame();
            return;
        }
        let _ = self.packetize_enc_buf(
            n,
            target_depth,
            max_datagram_bytes,
            FRAME_SAMPLES as u32,
            false,
            now_ms,
            emit_rtp,
        );
    }

    // The local transport hop and the full media path have different base delays.
    fn transport_rtt(&mut self, rtt: Option<u32>, now_ms: u64) -> Option<u32> {
        let rtt = rtt.filter(|&r| r > 0)?;
        if let Some(last) = self.last_e2e_rtt_ms {
            if now_ms.saturating_sub(last) <= 2_000 {
                return None;
            }
            self.last_e2e_rtt_ms = None;
            self.bwe.reset_rtt_baseline();
        }
        Some(rtt)
    }

    /// Process inbound compound RTCP (SR on listeners & publishers; RR/NACK/RTX on publishers).
    pub fn ingest_rtcp(
        &mut self,
        pkt: &[u8],
        is_quic: bool,
        rtt_ms: Option<u32>,
        now_ms: u64,
        mut emit_rtp: impl FnMut(&[u8]) -> bool,
    ) {
        let local_ssrc = self.packetizer.ssrc;
        let publish_audio = self.publish_audio;
        let mut count = 0usize;
        let mut seqs = [0u16; NACK_MAX_BATCH];
        let result = for_each_feedback(
            pkt,
            |report| {
                let ssrc = report.ssrc;
                if let Some(last_sr) = report.last_sr {
                    let key = self.ssrc_alias.get(&ssrc).copied().unwrap_or(ssrc);
                    if let Some(ss) = self
                        .rx_tracks
                        .get_mut(&key)
                        .filter(|tr| tr.primary_ssrc == ssrc)
                        .and_then(|tr| tr.source_stats.as_mut())
                    {
                        ss.last_sr_middle = last_sr;
                        ss.last_sr_arrival_ms = Some(now_ms);
                    }
                }
                if !self.publish_audio {
                    return;
                }
                for rb in report.blocks() {
                    if rb.ssrc == local_ssrc {
                        // A gap larger than the repair history is an outage. Keep
                        // the reported loss, still feed RTT to congestion control,
                        // and adapt RED on the next live interval.
                        let previous = self
                            .last_report_loss
                            .iter()
                            .position(|r| r.ssrc == ssrc)
                            .and_then(|i| self.last_report_loss.remove(i));
                        let outage_gap = previous.as_ref().is_some_and(|r| {
                            rb.cumulative_lost.saturating_sub(r.cumulative_lost)
                                >= RTX_HISTORY_CAP as i32
                        });
                        let e2e_rtt = rtt_ms_from_rr(now_ms, rb.last_sr, rb.delay_since_last_sr);
                        let (min_rtt_ms, min_rtt_at_ms, last_rtt_at_ms, rtt_sample) =
                            if let Some(rtt) = e2e_rtt.filter(|&r| r > 0) {
                                let (prev_min, prev_at) = previous
                                    .as_ref()
                                    .map_or((None, 0), |r| (r.min_rtt_ms, r.min_rtt_at_ms));
                                let (min_rtt, min_at) = match prev_min {
                                    Some(prev)
                                        if rtt > prev
                                            && now_ms.saturating_sub(prev_at)
                                                < media_rtp::bwe::RTT_WINDOW_MS =>
                                    {
                                        (prev, prev_at)
                                    }
                                    _ => (rtt, now_ms),
                                };
                                if self.last_e2e_rtt_ms.replace(now_ms).is_none() {
                                    self.bwe.reset_rtt_baseline();
                                }
                                // Feed queuing delay above this reporter's own baseline
                                // so distinct listeners cannot poison one shared min_rtt.
                                let q_delay = rtt.saturating_sub(min_rtt);
                                (
                                    Some(min_rtt),
                                    min_at,
                                    Some(now_ms),
                                    Some(1u32.saturating_add(q_delay)),
                                )
                            } else {
                                let (prev_min, prev_at, prev_last) =
                                    previous.as_ref().map_or((None, 0, None), |r| {
                                        (r.min_rtt_ms, r.min_rtt_at_ms, r.last_rtt_at_ms)
                                    });
                                (
                                    prev_min,
                                    prev_at,
                                    prev_last,
                                    self.transport_rtt(rtt_ms, now_ms),
                                )
                            };
                        if self.last_report_loss.len() == MAX_RTCP_REPORTERS {
                            self.last_report_loss.pop_front();
                        }
                        self.last_report_loss.push_back(ReporterState {
                            ssrc,
                            cumulative_lost: rb.cumulative_lost,
                            min_rtt_ms,
                            min_rtt_at_ms,
                            last_rtt_at_ms,
                        });
                        if outage_gap {
                            if let Some(rtt) = rtt_sample {
                                self.bwe.on_rtt(rtt, now_ms);
                            }
                            continue;
                        }
                        self.adaptive_red
                            .on_receiver_report(rb.fraction_lost, now_ms);
                        self.bwe.on_feedback(rb.fraction_lost, rtt_sample, now_ms);
                        let pct = ((rb.fraction_lost as u32 * 100 + 128) / 256) as u8;
                        let smoothed = if pct >= self.loss_hint_pct {
                            (self.loss_hint_pct as u32 * 3 + pct as u32 + 2) / 4
                        } else {
                            (self.loss_hint_pct as u32 * 3 + pct as u32) / 4
                        }
                        .clamp(BASE_LOSS_HINT_PCT as u32, MAX_LOSS_HINT_PCT as u32)
                            as u8;
                        self.loss_hint_pct = smoothed;
                        let decision = self.rate_decision(is_quic, now_ms);
                        self.apply_loss_hint(decision.red_depth);
                    }
                }
            },
            |media_ssrc, seq| {
                if publish_audio
                    && media_ssrc == local_ssrc
                    && count < NACK_MAX_BATCH
                    && !seqs[..count].contains(&seq)
                {
                    seqs[count] = seq;
                    count += 1;
                }
            },
        );
        if result.is_err() || !self.publish_audio {
            return;
        }

        let mut unique_lost = 0usize;
        for &seq in &seqs[..count] {
            if self.rtx_history.mark_nacked(seq) {
                unique_lost += 1;
            }
        }
        if unique_lost > 0 {
            self.adaptive_red.on_nack(unique_lost, now_ms);
        }

        if !self.rtx || self.rtx_pt == 0 || self.rtx_ssrc == 0 || self.rtx_ssrc == local_ssrc {
            return;
        }
        let rtx_cooldown_ms = rtt_ms.unwrap_or(40).max(40) as u64;
        for &seq in &seqs[..count] {
            let Some(frame) = self.rtx_history.get_for_rtx(seq, now_ms, rtx_cooldown_ms) else {
                continue;
            };
            let Some(rtx_len) = pack_rtx_into(
                self.rtx_pt,
                frame.marker,
                self.rtx_seq,
                frame.timestamp,
                self.rtx_ssrc,
                frame.seq,
                frame.payload,
                &mut self.rtx_buf,
            ) else {
                continue;
            };
            if emit_rtp(&self.rtx_buf[..rtx_len]) {
                self.rtx_seq = self.rtx_seq.wrapping_add(1);
                self.tx_rtx_sent = self.tx_rtx_sent.saturating_add(1);
            }
        }
    }

    /// Emit periodic RFC 3550 SenderReport (when publishing) and ReceiverReport (when receiving).
    pub fn tick_rtcp(
        &mut self,
        now_ms: u64,
        rtt_ms: Option<u32>,
        mut emit_rtcp: impl FnMut(&[u8]) -> bool,
    ) {
        let sr_due = (!self.sent_sr && self.publish_audio && self.tx_packets > 0)
            || now_ms.saturating_sub(self.last_sr_ms) >= RTCP_INTERVAL_MS;
        if sr_due {
            self.last_sr_ms = now_ms;
            if self.publish_audio && self.tx_packets > 0 {
                self.sent_sr = true;
                self.rtcp_buf.clear();
                let ntp = ntp_from_monotonic_ms(now_ms);
                let (timestamp, sent_ms) = self.last_sent;
                let elapsed = now_ms.saturating_sub(sent_ms) as u32;
                write_sender_report(
                    self.packetizer.ssrc,
                    ntp,
                    timestamp.wrapping_add(elapsed.wrapping_mul(SAMPLE_RATE / 1000)),
                    self.tx_packets,
                    self.tx_octets,
                    &mut self.rtcp_buf,
                );
                let _ = emit_rtcp(&self.rtcp_buf);
            }
            if self.publish_audio {
                if let Some(rtt) = self.transport_rtt(rtt_ms, now_ms) {
                    self.bwe.on_rtt(rtt, now_ms);
                }
            }
        }
        if now_ms.saturating_sub(self.last_rr_ms) >= RTCP_INTERVAL_MS {
            self.last_rr_ms = now_ms;
            let mut reports = [ReportBlock::default(); MAX_RX_TRACKS];
            let mut count = 0;
            for tr in self.rx_tracks.values_mut() {
                if count == reports.len() {
                    break;
                }
                if tr.primary_ssrc != 0 {
                    if let Some(ss) = tr.source_stats.as_mut() {
                        if ss.received > 0 {
                            reports[count] = ss.report_block(tr.primary_ssrc, now_ms);
                            count += 1;
                        }
                    }
                }
            }
            if count > 0 {
                self.rtcp_buf.clear();
                write_receiver_report(self.packetizer.ssrc, &reports[..count], &mut self.rtcp_buf);
                let _ = emit_rtcp(&self.rtcp_buf);
            }
        }
    }

    pub fn evict_lru_decoder(&mut self) {
        let Some((&victim, _)) = self.rx_tracks.iter().min_by_key(|(_, tr)| tr.last_used_ms) else {
            return;
        };
        self.evict_key(victim);
    }

    fn resolve_rtx_key(&self, meta: RxMeta<'_>) -> Option<u32> {
        if meta.receiver_id != 0 {
            if let Some((&k, _)) = self
                .rx_tracks
                .iter()
                .find(|(_, tr)| tr.receiver_id == meta.receiver_id)
            {
                return Some(k);
            }
        }
        if !meta.session_key.is_empty() {
            if let Some((&k, _)) = self
                .rx_tracks
                .iter()
                .find(|(_, tr)| tr.session_key == meta.session_key && tr.track_id == meta.track_id)
            {
                return Some(k);
            }
        }
        self.rx_tracks
            .iter()
            .find(|(_, tr)| {
                tr.participant_id == meta.participant_id && tr.track_id == meta.track_id
            })
            .map(|(&k, _)| k)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn emit_nack_for(
        rtcp_buf: &mut Vec<u8>,
        local_ssrc: u32,
        tr: &mut RxTrack,
        fallback_ssrc: u32,
        ref_pkt: (u16, u64),
        rtt_ms: Option<u32>,
        now_ms: u64,
        emit_rtcp: &mut impl FnMut(&[u8]) -> bool,
    ) {
        let (ref_seq, ref_ext_ts) = ref_pkt;
        let rtt_opt = rtt_ms.filter(|&r| r > 0).max(tr.repair_rtt_ms);
        if let Some(rtt) = rtt_opt {
            tr.nack
                .set_retry_interval_ms((u64::from(rtt) + 15).clamp(40, 200));
        }
        // Hold one unmeasured probe packet long enough to learn a slow end-to-end path
        // behind a close SFU without disabling normal retries on other missing packets.
        let probe_wait = if tr.repair_rtt_ms.is_some() {
            0
        } else {
            u64::from(tr.jitter.range().max_ms.saturating_add(100)).clamp(40, 400)
        };
        tr.nack.set_probe_wait_ms(probe_wait);
        if tr.var_jitter.is_none() {
            tr.nack.prune_expired(|miss_seq| {
                let back = ref_seq.wrapping_sub(miss_seq) as i16;
                if back > 0 {
                    let est_ext_ts = ref_ext_ts
                        .saturating_sub((back as u64).saturating_mul(FRAME_SAMPLES as u64));
                    return tr.jitter.wants(est_ext_ts);
                }
                true
            });
        }
        let mut seqs = [0u16; NACK_MAX_BATCH];
        let (n, oldest_fresh) = tr.nack.peek_nacks(now_ms, &mut seqs);
        if n == 0 {
            return;
        }
        let media_ssrc = if tr.primary_ssrc != 0 {
            tr.primary_ssrc
        } else {
            fallback_ssrc
        };
        rtcp_buf.clear();
        write_nack_compound(local_ssrc, media_ssrc, &seqs[..n], rtcp_buf);
        if emit_rtcp(rtcp_buf) {
            tr.nack.commit_nacks(&seqs[..n], now_ms);
            if let Some(fresh_seq) = oldest_fresh {
                // Use the receive high-water mark and the oldest fresh sequence so neither a
                // reordered trigger nor an older retry inflates the reservation age.
                let high_seq = tr.nack.highest_seq().unwrap_or(ref_seq);
                let age = u32::from(high_seq.wrapping_sub(fresh_seq)).clamp(1, 3);
                let repair_ms = rtt_opt
                    .unwrap_or(0)
                    .saturating_add(REPAIR_MARGIN_MS + (age - 1) * FRAME_MS as u32)
                    .max(60);
                // Waiting for a retransmission that cannot make it only adds delay.
                if repair_ms <= tr.jitter.range().max_ms {
                    tr.reserve_repair_time(repair_ms, now_ms);
                }
            }
        }
    }

    /// Ingest an inbound RTP/RED/RTX packet. Caller supplies routing metadata and
    /// `fallback_rtx_primary_ssrc` (optional SSRC lookup when RTX arrives before primary).
    #[allow(clippy::too_many_arguments)]
    pub fn ingest_rtp(
        &mut self,
        raw: &[u8],
        meta: RxMeta<'_>,
        current_gen: u32,
        is_quic: bool,
        rtt_ms: Option<u32>,
        arrival_ms: u64,
        now_ms: u64,
        fallback_rtx_primary_ssrc: Option<u32>,
        mut emit_rtcp: impl FnMut(&[u8]) -> bool,
    ) {
        if meta.is_rtx {
            let Some((hdr, osn, orig_payload)) = unwrap_rtx(raw) else {
                return;
            };
            let Some(packet_samples) = valid_opus_samples(orig_payload) else {
                return;
            };
            let primary_key = if let Some(k) = self.resolve_rtx_key(meta) {
                k
            } else if let Some(k) = fallback_rtx_primary_ssrc {
                let mut decoder_key = k;
                if let Some(existing) = self.rx_tracks.get(&k) {
                    if existing.primary_ssrc != k {
                        // Slot `k` holds another live logical track moved to an aliased SSRC.
                        decoder_key = self.alloc_free_rx_key(k.wrapping_add(1));
                        self.bind_alias(k, decoder_key);
                    }
                }
                if self.rx_tracks.len() >= MAX_RX_TRACKS {
                    self.evict_lru_decoder();
                }
                let src_epoch = self.alloc_source_epoch();
                self.codec.open_decoder(decoder_key);
                let mut st = RxTrack::new(
                    meta.receiver_id,
                    meta.participant_id,
                    meta.track_id,
                    src_epoch,
                    now_ms,
                );
                st.set_playout_delay(self.playout_delay);
                st.primary_ssrc = k;
                if !meta.session_key.is_empty() {
                    st.session_key = meta.session_key.to_owned();
                    st.session_key_pid = meta.participant_id;
                    st.session_key_gen = meta.generation;
                }
                self.rx_tracks.insert(decoder_key, st);
                decoder_key
            } else {
                return;
            };
            let Some(tr) = self.rx_tracks.get_mut(&primary_key) else {
                return;
            };
            if !meta.session_key.is_empty()
                && !tr.session_key.is_empty()
                && tr.session_key != meta.session_key
            {
                return;
            }
            if tr.track_id != 0 && meta.track_id != 0 && tr.track_id != meta.track_id {
                return;
            }
            if let Some(ss) = tr.source_stats.as_ref() {
                let back = (ss.extended_max() as u16).wrapping_sub(osn) as i16;
                if !(0..=NACK_WINDOW_CAP as i16).contains(&back) {
                    return;
                }
            }
            if let Some(last_ts) = tr.ts_unwrap.last {
                let diff = hdr.timestamp.wrapping_sub(last_ts as u32) as i32;
                if diff.unsigned_abs() > 5 * SAMPLE_RATE {
                    return;
                }
            }
            tr.last_used_ms = now_ms;
            if let Some(ms) = tr.nack.repair_ms(osn, now_ms) {
                let ms = ms.min(1_000) as u32;
                tr.repair_rtt_ms = Some(tr.repair_rtt_ms.map_or(ms, |s| (3 * s + ms + 2) / 4));
            }
            tr.nack.mark_received(osn);
            let (recovered, _) = tr.push_frame(
                osn,
                hdr.timestamp,
                orig_payload,
                packet_samples,
                arrival_ms,
                RxFrameKind::Retransmit,
            );
            if recovered {
                tr.packets_recovered = tr.packets_recovered.saturating_add(1);
                self.rx_rtx_recovered = self.rx_rtx_recovered.saturating_add(1);
            }
            return;
        }

        let ext_level = if self.audio_level_interval_ms > 0
            && self.audio_level_ext_id != 0
            && !raw.is_empty()
            && (raw[0] & 0x10) != 0
        {
            parse_audio_level_ext(raw, self.audio_level_ext_id)
        } else {
            None
        };
        let red;
        let (pkt_ssrc, pkt_seq, pkt_ts, primary_payload, red_opt) = if meta.is_red {
            let Some(blocks) = unpack_red(raw) else {
                return;
            };
            red = blocks;
            (
                red.header.ssrc,
                red.header.sequence,
                red.header.timestamp,
                red.primary.payload,
                Some(&red),
            )
        } else {
            let Ok(pkt) = RtpPacket::parse_raw(raw) else {
                return;
            };
            (pkt.ssrc, pkt.sequence, pkt.timestamp, pkt.payload, None)
        };
        let Some(packet_samples) = valid_opus_samples(primary_payload) else {
            return;
        };

        let mut decoder_key = pkt_ssrc;
        let mut aliased = false;
        let mut matched_session = false;
        if !meta.session_key.is_empty() {
            if let Some((&existing_key, existing_tr)) = self
                .rx_tracks
                .iter()
                .find(|(_, tr)| tr.session_key == meta.session_key && tr.track_id == meta.track_id)
            {
                if meta.generation != 0
                    && meta.generation < current_gen
                    && existing_tr.primary_ssrc != 0
                    && existing_tr.primary_ssrc != pkt_ssrc
                {
                    return;
                }
                if existing_key == pkt_ssrc {
                    self.ssrc_alias.remove(&pkt_ssrc);
                    self.ssrc_alias.retain(|_, v| *v != existing_key);
                } else {
                    self.bind_alias(pkt_ssrc, existing_key);
                    aliased = true;
                }
                decoder_key = existing_key;
                matched_session = true;
            }
        }
        if !matched_session {
            decoder_key = self.ssrc_alias.get(&pkt_ssrc).copied().unwrap_or(pkt_ssrc);
            aliased = decoder_key != pkt_ssrc;
        }
        let mut ssrc_reset = false;
        let mut drop_stale_ssrc = false;
        let needs_new = match self.rx_tracks.get_mut(&decoder_key) {
            None => true,
            Some(tr) => {
                let same_logical = !meta.session_key.is_empty()
                    && tr.session_key == meta.session_key
                    && tr.track_id == meta.track_id;
                if same_logical {
                    let ssrc_changed = tr.primary_ssrc != 0 && tr.primary_ssrc != pkt_ssrc;
                    if meta.generation == 0 || meta.generation >= current_gen {
                        if ssrc_changed {
                            let seq_diff = tr
                                .source_stats
                                .as_ref()
                                .map(|ss| pkt_seq.wrapping_sub(ss.extended_max() as u16) as i16);
                            let ts_diff = tr
                                .ts_unwrap
                                .last
                                .map(|last| pkt_ts.wrapping_sub(last as u32) as i32);
                            let continuous = match (seq_diff, ts_diff) {
                                (Some(ds), Some(dt)) => {
                                    ds.unsigned_abs() <= 100
                                        && dt.unsigned_abs() <= 5 * SAMPLE_RATE
                                        && i32::from(ds).signum() == dt.signum()
                                }
                                (Some(ds), None) => ds.unsigned_abs() <= 100,
                                (None, Some(dt)) => dt.unsigned_abs() <= 5 * SAMPLE_RATE,
                                (None, None) => true,
                            };
                            if !continuous {
                                tr.source_stats = None;
                                tr.seq_unwrap.last = None;
                                tr.ts_unwrap.last = None;
                                tr.reset_rebuffer();
                                ssrc_reset = true;
                            }
                        }
                        if tr.participant_id != meta.participant_id && tr.level.emitted_active() {
                            Self::queue_removed_level(
                                self.audio_level_interval_ms,
                                &mut self.removed_levels,
                                tr,
                            );
                        }
                        tr.receiver_id = meta.receiver_id;
                        tr.participant_id = meta.participant_id;
                        tr.primary_ssrc = pkt_ssrc;
                        tr.session_key_pid = meta.participant_id;
                        tr.session_key_gen = meta.generation;
                    } else if ssrc_changed {
                        drop_stale_ssrc = true;
                    }
                    false
                } else {
                    (!tr.session_key.is_empty()
                        && !meta.session_key.is_empty()
                        && tr.session_key != meta.session_key)
                        || tr.receiver_id != meta.receiver_id
                        || tr.participant_id != meta.participant_id
                        || tr.track_id != meta.track_id
                }
            }
        };
        if drop_stale_ssrc {
            return;
        }
        if ssrc_reset {
            let epoch = self.alloc_source_epoch();
            if let Some(tr) = self.rx_tracks.get_mut(&decoder_key) {
                tr.source_epoch = epoch;
            }
            self.codec.reset_decoder(decoder_key);
        }
        if needs_new {
            if aliased {
                self.ssrc_alias.remove(&pkt_ssrc);
            }
            let mut insert_key = pkt_ssrc;
            let mut needs_alias = false;
            if let Some(existing) = self.rx_tracks.get(&pkt_ssrc) {
                if existing.primary_ssrc == pkt_ssrc {
                    self.evict_key(pkt_ssrc);
                } else {
                    insert_key = self.alloc_free_rx_key(pkt_ssrc.wrapping_add(1));
                    needs_alias = true;
                    if self.rx_tracks.len() >= MAX_RX_TRACKS {
                        self.evict_lru_decoder();
                    }
                }
            } else if self.rx_tracks.len() >= MAX_RX_TRACKS {
                self.evict_lru_decoder();
            }
            decoder_key = insert_key;
            if needs_alias {
                self.bind_alias(pkt_ssrc, decoder_key);
            }
            let src_epoch = self.alloc_source_epoch();
            self.codec.open_decoder(decoder_key);
            let mut st = RxTrack::new(
                meta.receiver_id,
                meta.participant_id,
                meta.track_id,
                src_epoch,
                now_ms,
            );
            st.set_playout_delay(self.playout_delay);
            st.primary_ssrc = pkt_ssrc;
            if !meta.session_key.is_empty() {
                st.session_key = meta.session_key.to_owned();
                st.session_key_pid = meta.participant_id;
                st.session_key_gen = meta.generation;
            }
            self.rx_tracks.insert(decoder_key, st);
        } else if let Some(tr) = self.rx_tracks.get_mut(&decoder_key) {
            if tr.session_key.is_empty() && !meta.session_key.is_empty() {
                tr.session_key = meta.session_key.to_owned();
                tr.session_key_pid = meta.participant_id;
                tr.session_key_gen = meta.generation;
            }
            if tr.primary_ssrc == 0 {
                tr.primary_ssrc = decoder_key;
            }
        }

        let local_ssrc = self.packetizer.ssrc;
        let arrival_rtp_ts = arrival_ms.wrapping_mul(SAMPLE_RATE as u64 / 1000) as u32;
        let is_restart = {
            let Some(tr) = self.rx_tracks.get_mut(&decoder_key) else {
                return;
            };
            tr.last_used_ms = now_ms;
            let (seq_update, ext_max) = {
                let ss = tr
                    .source_stats
                    .get_or_insert_with(|| SourceStats::new(pkt_seq));
                (ss.update_seq(pkt_seq), ss.extended_max())
            };
            if matches!(seq_update, SeqUpdate::BadJump) {
                return;
            }
            if tr.jitter.set_ordered(!is_quic) {
                tr.active_floor_ms = 0;
                if let Some(vj) = tr.var_jitter.as_mut() {
                    vj.floor_ms = 0;
                }
            }
            if let Some(vj) = tr.var_jitter.as_mut() {
                vj.set_ordered(!is_quic);
            }
            let restart = matches!(seq_update, SeqUpdate::Restart(_));
            if restart {
                tr.seq_unwrap.last = None;
                tr.ts_unwrap.last = None;
                tr.ts_probation = None;
                tr.reset_rebuffer();
            }
            let ts_reanchor = match tr.check_primary_ts_jump(pkt_seq, pkt_ts) {
                Ok(reanchored) => reanchored,
                Err(()) => return,
            };
            let skip_jitter = matches!(seq_update, SeqUpdate::Reordered(ext) if ext == ext_max);
            if !skip_jitter {
                if let Some(ss) = tr.source_stats.as_mut() {
                    ss.update_jitter(pkt_ts, arrival_rtp_ts);
                }
            }
            (restart || ts_reanchor, skip_jitter)
        };
        let (is_restart, duplicate_highest) = is_restart;
        if is_restart {
            let epoch = self.alloc_source_epoch();
            if let Some(tr) = self.rx_tracks.get_mut(&decoder_key) {
                tr.source_epoch = epoch;
            }
            self.codec.reset_decoder(decoder_key);
        }
        let Some(tr) = self.rx_tracks.get_mut(&decoder_key) else {
            return;
        };
        if is_quic {
            tr.nack.record(pkt_seq, now_ms);
        }
        if let Some(blocks) = red_opt {
            let mut valid_blocks = [(0u16, 0u16, &[][..], 0usize); RED_MAX_REDUNDANT_BLOCKS];
            let mut valid_count = 0usize;
            let mut next_offset = 0u16;
            let raw_count = blocks.redundant_count;
            for i in (0..raw_count).rev() {
                let Some(block) = blocks.redundant_blocks[i] else {
                    break;
                };
                if block.ts_offset <= next_offset {
                    break;
                }
                let Some(red_samples) = valid_opus_samples(block.payload) else {
                    break;
                };
                if red_samples > usize::from(block.ts_offset - next_offset) {
                    break;
                }
                let back = (raw_count - i) as u16;
                valid_blocks[valid_count] = (back, block.ts_offset, block.payload, red_samples);
                valid_count += 1;
                next_offset = block.ts_offset;
            }
            for &(back, ts_offset, red_payload, red_samples) in
                valid_blocks[..valid_count].iter().rev()
            {
                let red_seq = pkt_seq.wrapping_sub(back);
                let red_ts = pkt_ts.wrapping_sub(ts_offset as u32);
                tr.nack.mark_received(red_seq);
                let (recovered, _) = tr.push_frame(
                    red_seq,
                    red_ts,
                    red_payload,
                    red_samples,
                    arrival_ms,
                    RxFrameKind::Redundant,
                );
                if recovered {
                    tr.packets_recovered = tr.packets_recovered.saturating_add(1);
                    self.rx_red_recovered = self.rx_red_recovered.saturating_add(1);
                    // Keep room for a burst as long as the RED window.
                    tr.reserve_repair_time((valid_count as u32 + 1) * FRAME_MS as u32 + 20, now_ms);
                }
            }
        }
        let (kept, ref_ext_ts, late_reanchored) = tr.push_frame_inner(
            pkt_seq,
            pkt_ts,
            primary_payload,
            packet_samples,
            arrival_ms,
            RxFrameKind::Primary,
        );
        if let Some(ext) = ext_level {
            if kept && !duplicate_highest {
                tr.level.record_ext(ext.dbov, ext.voice, now_ms);
            }
        }
        if late_reanchored {
            let epoch = self.alloc_source_epoch();
            if let Some(tr) = self.rx_tracks.get_mut(&decoder_key) {
                tr.source_epoch = epoch;
                self.codec.reset_decoder(decoder_key);
                if is_quic {
                    Self::emit_nack_for(
                        &mut self.rtcp_buf,
                        local_ssrc,
                        tr,
                        pkt_ssrc,
                        (pkt_seq, ref_ext_ts),
                        rtt_ms,
                        now_ms,
                        &mut emit_rtcp,
                    );
                }
            }
            return;
        }
        if is_quic {
            Self::emit_nack_for(
                &mut self.rtcp_buf,
                local_ssrc,
                tr,
                pkt_ssrc,
                (pkt_seq, ref_ext_ts),
                rtt_ms,
                now_ms,
                &mut emit_rtcp,
            );
        }
    }

    /// Mix one 20 ms mono 48 kHz render frame into `out_pcm`, returning RX RMS.
    pub fn render_frame(
        &mut self,
        now_ms: u64,
        out_pcm: &mut [f32; FRAME_SAMPLES],
        is_muted_session: impl Fn(&str) -> bool,
    ) -> f32 {
        self.mixer.begin();
        for (&id, tr) in self.rx_tracks.iter_mut() {
            if tr.active_floor_ms > 0
                && now_ms.saturating_sub(tr.last_nack_ms) >= 1_000
                && now_ms.saturating_sub(tr.last_floor_decay_ms) >= 1_000
            {
                tr.active_floor_ms = tr.active_floor_ms.saturating_sub(20);
                tr.last_floor_decay_ms = now_ms;
                tr.jitter.set_floor_ms(tr.active_floor_ms);
                if let Some(vj) = tr.var_jitter.as_mut() {
                    vj.floor_ms = tr.active_floor_ms;
                }
            }
            if !tr.session_key.is_empty() && is_muted_session(&tr.session_key) {
                if self.audio_level_interval_ms > 0 {
                    tr.level.force_silence();
                }
                if let Some(vj) = tr.var_jitter.as_mut() {
                    let _ = vj.render_20ms(
                        now_ms,
                        id,
                        &mut self.codec,
                        &mut self.dec_scratch,
                        &mut self.dec_buf,
                    );
                } else {
                    tr.pcm_fifo.clear();
                    let mut clear_silence = false;
                    match tr.jitter.pop(now_ms) {
                        Playout::Frame(p) => {
                            tr.next_20ms_ts = Some(p.timestamp + FRAME_TS);
                            tr.last_20ms_seq = Some(p.ext_seq);
                            tr.jitter.recycle(p.payload);
                        }
                        Playout::Lost { timestamp, next } => {
                            tr.next_20ms_ts =
                                Some(next.as_ref().map_or(timestamp + FRAME_TS, |(np, _)| {
                                    (timestamp + FRAME_TS).min(np.timestamp)
                                }));
                        }
                        Playout::Silence => clear_silence = true,
                        Playout::Stretch | Playout::Hold | Playout::NotStarted => {}
                    }
                    if clear_silence && tr.jitter.next_ts().is_none() {
                        tr.next_20ms_ts = None;
                        tr.first_20ms_arrival_ms = None;
                    }
                }
                continue;
            }
            if let Some(vj) = tr.var_jitter.as_mut() {
                let merged_before = vj.merged;
                let res = vj.render_20ms(
                    now_ms,
                    id,
                    &mut self.codec,
                    &mut self.dec_scratch,
                    &mut self.dec_buf,
                );
                let merged_now = vj.merged;
                if merged_now > merged_before {
                    let lost_merged = (merged_now - merged_before).min(u32::MAX as u64) as u32;
                    tr.packets_lost = tr.packets_lost.saturating_add(lost_merged);
                }
                match res {
                    VarPlayout::Played => {
                        self.mixer.add(&self.dec_buf, 1.0);
                        if self.audio_level_interval_ms > 0 && !tr.level.using_ext(now_ms) {
                            tr.level.record_rms(compute_rms(&self.dec_buf));
                        }
                        tr.note_played();
                    }
                    VarPlayout::Concealed { lost, underrun } => {
                        self.mixer.add(&self.dec_buf, 1.0);
                        if self.audio_level_interval_ms > 0 && !tr.level.using_ext(now_ms) {
                            tr.level.record_rms(compute_rms(&self.dec_buf));
                        }
                        tr.note_concealed(lost, underrun);
                    }
                    VarPlayout::StarvationSilence => {
                        tr.note_starvation_silence();
                    }
                    VarPlayout::Silence => {}
                }
                continue;
            }

            let merged_before = tr.jitter.stats.merged;
            let mut concealed_this_tick = false;
            let mut lost_this_tick = false;
            let mut underrun_this_tick = false;
            let mut fec_this_tick = false;
            let mut silence_hit = false;
            let mut pops = 0usize;
            while tr.pcm_fifo.len() < FRAME_SAMPLES && pops < 2 {
                pops += 1;
                #[cfg(feature = "tsm")]
                let (playout, scale) = {
                    let fifo_ms = (tr.pcm_fifo.len() / 48) as u32;
                    tr.jitter.pop_tsm(now_ms, fifo_ms)
                };
                #[cfg(not(feature = "tsm"))]
                let playout = tr.jitter.pop(now_ms);
                match playout {
                    Playout::Frame(p) => {
                        tr.next_20ms_ts = Some(p.timestamp + FRAME_TS);
                        tr.last_20ms_seq = Some(p.ext_seq);
                        let decoded = self.codec.decode(id, Some(&p.payload), &mut self.dec_buf);
                        tr.jitter.recycle(p.payload);
                        if decoded {
                            #[cfg(feature = "tsm")]
                            {
                                let has_next = tr.jitter.has(p.timestamp + FRAME_TS);
                                let max_shrink = if has_next {
                                    tsm::MAX_PERIOD
                                } else {
                                    tr.pcm_fifo.len().min(tsm::MAX_PERIOD)
                                };
                                if scale == TimeScale::Compress
                                    && !p.dtx
                                    && pops == 1
                                    && now_ms.saturating_sub(tr.last_tsm_ms) >= 60
                                {
                                    tr.tsm_scratch.clear();
                                    let cut = tsm::compress(
                                        &self.dec_buf,
                                        max_shrink,
                                        &mut tr.tsm_scratch,
                                    );
                                    if cut > 0 {
                                        tr.last_tsm_ms = now_ms;
                                    }
                                    tr.pcm_fifo.extend(tr.tsm_scratch.iter().copied());
                                } else if scale == TimeScale::Expand
                                    && !p.dtx
                                    && pops == 1
                                    && now_ms.saturating_sub(tr.last_tsm_ms) >= 60
                                {
                                    tr.tsm_scratch.clear();
                                    let add = tsm::expand(
                                        &self.dec_buf,
                                        tsm::MIN_PERIOD,
                                        &mut tr.tsm_scratch,
                                    );
                                    if add > 0 {
                                        tr.last_tsm_ms = now_ms;
                                        tr.jitter.note_expanded();
                                    }
                                    tr.pcm_fifo.extend(tr.tsm_scratch.iter().copied());
                                } else {
                                    tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                                }
                            }
                            #[cfg(not(feature = "tsm"))]
                            {
                                tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                            }
                            continue;
                        }
                    }
                    Playout::Lost { timestamp, next } => {
                        tr.next_20ms_ts =
                            Some(next.as_ref().map_or(timestamp + FRAME_TS, |(np, _)| {
                                (timestamp + FRAME_TS).min(np.timestamp)
                            }));
                        let recovered = next.as_ref().is_some_and(|(np, dist)| {
                            *dist == FRAME_TS
                                && self.codec.decode_fec(id, &np.payload, &mut self.dec_buf)
                        });
                        if recovered {
                            tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                            fec_this_tick = true;
                            continue;
                        }
                        lost_this_tick = true;
                        underrun_this_tick = true;
                    }
                    Playout::Stretch | Playout::Hold => {
                        // A hold misses the render deadline even if speech arrives later.
                        underrun_this_tick |= matches!(playout, Playout::Hold);
                    }
                    Playout::Silence | Playout::NotStarted => {
                        if matches!(playout, Playout::Silence) && tr.jitter.next_ts().is_none() {
                            tr.next_20ms_ts = None;
                            tr.first_20ms_arrival_ms = None;
                        }
                        silence_hit = true;
                        break;
                    }
                }
                // Libopus PLC preserves continuity into the next decoded frame.
                self.dec_buf.fill(0.0);
                if self.codec.decode(id, None, &mut self.dec_buf) {
                    tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                }
                concealed_this_tick = true;
            }
            if tr.jitter.stats.merged > merged_before {
                let lost_merged =
                    (tr.jitter.stats.merged - merged_before).min(u32::MAX as u64) as u32;
                tr.packets_lost = tr.packets_lost.saturating_add(lost_merged);
            }
            if tr.pcm_fifo.len() >= FRAME_SAMPLES {
                for slot in self.dec_buf.iter_mut() {
                    *slot = tr.pcm_fifo.pop_front().unwrap_or(0.0);
                }
                self.mixer.add(&self.dec_buf, 1.0);
                if self.audio_level_interval_ms > 0 && !tr.level.using_ext(now_ms) {
                    tr.level.record_rms(compute_rms(&self.dec_buf));
                }
                if concealed_this_tick {
                    tr.note_concealed(lost_this_tick, underrun_this_tick);
                } else if fec_this_tick {
                    tr.note_fec_recovered();
                } else {
                    tr.note_played();
                }
            } else if silence_hit && !tr.pcm_fifo.is_empty() {
                self.dec_buf.fill(0.0);
                let mut avail = 0usize;
                for slot in self.dec_buf.iter_mut() {
                    match tr.pcm_fifo.pop_front() {
                        Some(s) => {
                            *slot = s;
                            avail += 1;
                        }
                        None => break,
                    }
                }
                fade_tail_to_zero(&mut self.dec_buf[..avail]);
                self.mixer.add(&self.dec_buf, 1.0);
                if self.audio_level_interval_ms > 0 && !tr.level.using_ext(now_ms) {
                    tr.level.record_rms(compute_rms(&self.dec_buf));
                }
                tr.note_played();
            } else if silence_hit && tr.jitter.next_ts().is_some() && !tr.jitter.in_silence() {
                tr.note_starvation_silence();
            }
        }
        self.mixer.finish(out_pcm);
        self.last_rx_rms = compute_rms(out_pcm);
        self.last_rx_rms
    }

    /// Flush smoothed per-track audio levels (local + remote) when `audio_level_interval_ms`
    /// has elapsed. Returns `0` when disabled, before the next interval, or when idle.
    pub fn poll_audio_levels(&mut self, now_ms: u64, out: &mut Vec<TrackAudioLevel>) -> usize {
        self.poll_audio_levels_with_force(now_ms, false, out)
    }

    /// Force an immediate flush of any pending audio levels without advancing the clock artificially.
    pub fn flush_audio_levels(&mut self, now_ms: u64, out: &mut Vec<TrackAudioLevel>) -> usize {
        self.poll_audio_levels_with_force(now_ms, true, out)
    }

    /// Flush smoothed per-track audio levels (local + remote). When `force` is `false`,
    /// respects `audio_level_interval_ms` and resets timing if `now_ms` moves backward.
    pub fn poll_audio_levels_with_force(
        &mut self,
        now_ms: u64,
        force: bool,
        out: &mut Vec<TrackAudioLevel>,
    ) -> usize {
        out.clear();
        let interval = self.audio_level_interval_ms;
        if interval == 0 {
            return 0;
        }
        let dt_ms = if force {
            let pending = self.tx_level.has_pending()
                || !self.removed_levels.is_empty()
                || self.rx_tracks.values().any(|t| t.level.has_pending());
            if !pending {
                self.last_level_flush_ms = Some(now_ms);
                return 0;
            }
            match self.last_level_flush_ms {
                Some(last) => now_ms
                    .saturating_sub(last)
                    .clamp(1, MAX_AUDIO_LEVEL_INTERVAL_MS as u64)
                    as u32,
                None => interval,
            }
        } else {
            match self.last_level_flush_ms {
                Some(last) => {
                    if now_ms < last {
                        self.last_level_flush_ms = Some(now_ms);
                        return 0;
                    }
                    let elapsed = now_ms - last;
                    if elapsed < interval as u64 {
                        return 0;
                    }
                    elapsed.min(MAX_AUDIO_LEVEL_INTERVAL_MS as u64) as u32
                }
                None => {
                    let pending = self.tx_level.has_pending()
                        || !self.removed_levels.is_empty()
                        || self.rx_tracks.values().any(|t| t.level.has_pending());
                    if !pending {
                        self.last_level_flush_ms = Some(now_ms);
                        return 0;
                    }
                    interval
                }
            }
        };
        self.last_level_flush_ms = Some(now_ms);

        if let Some(lv) = self.tx_level.flush(dt_ms) {
            out.push(TrackAudioLevel {
                participant_id: 0,
                track_id: 0,
                ssrc: self.packetizer.ssrc,
                level: lv.level,
                dbov: lv.dbov,
                is_speaking: lv.is_speaking,
                is_local: true,
                from_extension: false,
            });
        }
        for tr in self.rx_tracks.values_mut() {
            if let Some(lv) = tr.level.flush(dt_ms) {
                out.push(TrackAudioLevel {
                    participant_id: tr.participant_id,
                    track_id: tr.track_id,
                    ssrc: tr.primary_ssrc,
                    level: lv.level,
                    dbov: lv.dbov,
                    is_speaking: lv.is_speaking,
                    is_local: false,
                    from_extension: lv.from_extension,
                });
            }
        }
        for rem in self.removed_levels.drain(..) {
            if !out.iter().any(|e| {
                !e.is_local && e.participant_id == rem.participant_id && e.track_id == rem.track_id
            }) {
                out.push(rem);
            }
        }
        out.sort_by(|a, b| {
            b.level
                .total_cmp(&a.level)
                .then_with(|| b.is_local.cmp(&a.is_local))
                .then_with(|| a.participant_id.cmp(&b.participant_id))
                .then_with(|| a.track_id.cmp(&b.track_id))
                .then_with(|| a.ssrc.cmp(&b.ssrc))
        });
        out.len()
    }

    /// Collect deduplicated per-receiver stats (newest first) and health counters.
    pub fn stats_snapshot(
        &self,
        extra_uplink_drops: u32,
        out: &mut Vec<TrackStats>,
    ) -> HealthStats {
        out.clear();
        let mut entries: Vec<&RxTrack> = self
            .rx_tracks
            .values()
            .filter(|tr| tr.receiver_id != 0)
            .collect();
        entries.sort_by(|a, b| {
            b.last_used_ms
                .cmp(&a.last_used_ms)
                .then_with(|| a.receiver_id.cmp(&b.receiver_id))
        });
        let mut max_glitch_ms = 0u32;
        for tr in entries {
            if tr.max_glitch_ms > max_glitch_ms {
                max_glitch_ms = tr.max_glitch_ms;
            }
            if !out.iter().any(|s| s.track_id == tr.receiver_id) {
                out.push(tr.stats());
            }
        }
        out.sort_by_key(|s| s.track_id);
        HealthStats {
            max_glitch_ms,
            uplink_drops: self.uplink_drops.saturating_add(extra_uplink_drops),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockCodec {
        bitrate: i32,
        loss_hint: u8,
        dtx: bool,
        opened: Vec<u32>,
    }

    impl MockCodec {
        fn new() -> Self {
            Self {
                bitrate: 32_000,
                loss_hint: 0,
                dtx: true,
                opened: Vec::new(),
            }
        }
    }

    impl AudioCodec for MockCodec {
        fn encode(&mut self, _pcm: &[f32], out: &mut [u8]) -> Option<usize> {
            // Valid 20 ms mono Opus TOC byte (config 13, code 0).
            out[0] = 0x68;
            out[1..40].fill(0x5a);
            Some(40)
        }
        fn open_decoder(&mut self, id: u32) {
            if !self.opened.contains(&id) {
                self.opened.push(id);
            }
        }
        fn close_decoder(&mut self, id: u32) {
            self.opened.retain(|&x| x != id);
        }
        fn reset_decoder(&mut self, _id: u32) {}
        fn decode(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool {
            if !self.opened.contains(&id) {
                return false;
            }
            out.fill(if packet.is_some() { 0.25 } else { 0.05 });
            true
        }
        fn decode_fec(&mut self, _id: u32, _next: &[u8], _out: &mut [f32]) -> bool {
            false
        }
        fn set_bitrate(&mut self, bps: i32) {
            self.bitrate = bps;
        }
        fn set_loss_hint(&mut self, pct: u8) {
            self.loss_hint = pct;
        }
        fn set_dtx(&mut self, dtx: bool) {
            self.dtx = dtx;
        }
    }

    #[test]
    fn regression_overlapping_red_cannot_replace_primary() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: true,
            session_key: "",
        };
        let mut red = [0; 64];
        let frame = [0x68, 1, 2, 3];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            10,
            9600,
            42,
            &[(9600, &frame)],
            &frame,
            &mut red,
        )
        .unwrap();
        engine.ingest_rtp(&red[..n], meta, 1, true, None, 0, 0, None, |_| true);
        assert_eq!(engine.rx_red_recovered, 0);
    }

    #[test]
    fn tx_red_coupling_nack_dedup_and_local_refusal_behavior() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                ssrc: 0x1111,
                payload_type: 111,
                rtx_ssrc: 0x1112,
                rtx_pt: 112,
                red_pt: 63,
                red: true,
                rtx: true,
                publish: true,
                dtx: true,
                bitrate_bps: 32_000,
                initial_seq: 10,
                initial_ts: 9_600,
                initial_rtx_seq: 1,
                preserve_clock: false,
            },
        );
        let pcm = [0.2f32; FRAME_SAMPLES];
        let mut pkts = Vec::new();
        // Clean link: plain PT 111, 32 kbps.
        engine.encode_frame(&pcm, true, Some(1200), 1_000, |p| {
            pkts.push(p.to_vec());
            true
        });
        assert_eq!(pkts[0][1] & 0x7f, 111);
        assert_eq!(engine.applied_bitrate_bps, 32_000);

        // Local send refusal must NOT escalate RED depth.
        engine.encode_frame(&pcm, true, Some(1200), 1_020, |_| false);
        assert_eq!(engine.uplink_drops, 1);
        assert_eq!(engine.adaptive_red.depth(1_020), 0);

        // Duplicate NACK for seq 10 counts only once -> depth 1, bitrate 24 kbps, LBRR suppressed.
        let mut nack = Vec::new();
        write_nack_compound(0x9999, 0x1111, &[10], &mut nack);
        let mut malformed = nack.clone();
        malformed.push(0);
        engine.ingest_rtcp(&malformed, true, None, 1_030, |_| {
            panic!("invalid compound emitted RTX")
        });
        let mut rtx_pkts = Vec::new();
        engine.ingest_rtcp(&nack, true, Some(40), 1_040, |p| {
            rtx_pkts.push(p.to_vec());
            true
        });
        engine.ingest_rtcp(&nack, true, Some(40), 1_060, |p| {
            rtx_pkts.push(p.to_vec());
            true
        });
        assert_eq!(rtx_pkts.len(), 1);
        assert_eq!(engine.adaptive_red.depth(1_060), 1);

        engine.encode_frame(&pcm, true, Some(1200), 1_080, |p| {
            pkts.push(p.to_vec());
            true
        });
        assert_eq!(engine.applied_bitrate_bps, 24_000);
        assert_eq!(engine.codec.bitrate, 24_000);
        assert_eq!(engine.codec.loss_hint, 0);

        engine.encode_frame(&pcm, true, Some(1200), 1_100, |p| {
            pkts.push(p.to_vec());
            true
        });
        assert_eq!(pkts.last().unwrap()[1] & 0x7f, 63);
        engine.tick_rtcp(1_500, None, |sr| {
            let last = RtpPacket::parse(pkts.last().unwrap()).unwrap();
            assert_eq!(
                u32::from_be_bytes(sr[16..20].try_into().unwrap()),
                last.header.timestamp + 400 * 48
            );
            let expected: usize = pkts.iter().map(|pkt| pkt.len() - 12).sum();
            assert_eq!(
                u32::from_be_bytes(sr[24..28].try_into().unwrap()),
                expected as u32
            );
            true
        });
    }

    #[test]
    fn rx_handover_alias_listener_sr_and_mixer_render() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut opus = [0u8; 40];
        opus[0] = 0x68;
        let mut rtp = [0u8; 64];
        for i in 0..3u16 {
            let n =
                encode_rtp_into(111, i == 0, i, i as u32 * 960, 0x2222, &opus, &mut rtp).unwrap();
            engine.ingest_rtp(
                &rtp[..n],
                RxMeta {
                    receiver_id: 7,
                    participant_id: 2,
                    track_id: 1,
                    generation: 1,
                    is_rtx: false,
                    is_red: false,
                    session_key: "bob",
                },
                1,
                false,
                None,
                i as u64 * 20,
                i as u64 * 20,
                None,
                |_| true,
            );
        }
        // Listener records inbound SenderReport NTP middle bits even with publish == false.
        let ntp = ntp_from_monotonic_ms(5_000);
        let mut sr = Vec::new();
        write_sender_report(0x2222, ntp, 48_000, 3, 120, &mut sr);
        engine.ingest_rtcp(&sr, false, None, 5_040, |_| true);
        let ss = engine.rx_tracks[&0x2222].source_stats.as_ref().unwrap();
        assert_eq!(ss.last_sr_middle, ((ntp >> 16) & 0xffff_ffff) as u32);
        assert_eq!(ss.last_sr_arrival_ms, Some(5_040));

        // Handover onto new SSRC reuses existing decoder key via alias.
        let n = encode_rtp_into(111, false, 3, 3 * 960, 0x3333, &opus, &mut rtp).unwrap();
        engine.ingest_rtp(
            &rtp[..n],
            RxMeta {
                receiver_id: 8,
                participant_id: 2,
                track_id: 1,
                generation: 2,
                is_rtx: false,
                is_red: false,
                session_key: "bob",
            },
            2,
            false,
            None,
            60,
            60,
            None,
            |_| true,
        );
        assert_eq!(engine.ssrc_alias.get(&0x3333), Some(&0x2222));
        assert_eq!(engine.rx_tracks.len(), 1);

        let mut out = [0.0f32; FRAME_SAMPLES];
        let rms = engine.render_frame(60, &mut out, |_| false);
        assert!(rms > 0.1, "expected audible mixed frame, got {rms}");
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn ordered_stream_plays_delayed_speech_after_a_stall() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut out = [0.0; FRAME_SAMPLES];
        let mut pkt = [0; 16];
        for seq in 0..8u16 {
            let now = if seq < 3 { seq as u64 * FRAME_MS } else { 180 };
            encode_rtp_into(
                111,
                false,
                seq,
                seq as u32 * 960,
                42,
                &[0x68, 1, 2, 3],
                &mut pkt,
            )
            .unwrap();
            engine.ingest_rtp(
                &pkt,
                RxMeta {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 1,
                    generation: 1,
                    is_rtx: false,
                    is_red: false,
                    session_key: "",
                },
                1,
                false,
                None,
                now,
                now,
                None,
                |_| true,
            );
            if seq == 2 {
                for t in (40..180).step_by(20) {
                    engine.render_frame(t, &mut out, |_| false);
                }
            }
        }
        for t in (180..280).step_by(20) {
            assert!(engine.render_frame(t, &mut out, |_| false) > 0.1);
        }
        assert_eq!(engine.rx_tracks[&42].jitter.stats.frames, 8);
        assert_eq!(engine.rx_tracks[&42].underruns, 3);
        assert_eq!(engine.rx_tracks[&42].packets_lost, 0);
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn ordered_stall_reports_full_glitch_duration_and_merged_losses() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut out = [0.0; FRAME_SAMPLES];
        let mut pkt = [0; 16];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "",
        };
        for seq in 0..4u16 {
            let now = seq as u64 * FRAME_MS;
            encode_rtp_into(
                111,
                false,
                seq,
                seq as u32 * 960,
                77,
                &[0x68, 1, 2, 3],
                &mut pkt,
            )
            .unwrap();
            engine.ingest_rtp(&pkt, meta, 1, false, None, now, now, None, |_| true);
            engine.render_frame(now, &mut out, |_| false);
        }
        // Drain remaining buffered frames then stall for 400 ms (past 160 ms PLC cap).
        for t in (80..540).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        let tr = &engine.rx_tracks[&77];
        assert!(
            tr.max_glitch_ms >= 320,
            "expected full glitch duration, got {}",
            tr.max_glitch_ms
        );
        assert!(
            tr.underruns >= 16,
            "expected underruns during silence, got {}",
            tr.underruns
        );
        assert_eq!(tr.packets_lost, 0);

        // Resume skipping 2 genuinely lost packets so hold merge reports real losses.
        encode_rtp_into(111, false, 6, 6 * 960, 77, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt, meta, 1, false, None, 540, 540, None, |_| true);
        engine.render_frame(540, &mut out, |_| false);
        assert!(engine.rx_tracks[&77].packets_lost >= 2);
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn var_jitter_ordered_stall_and_demotion_to_fixed_jitter() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut out = [0.0; FRAME_SAMPLES];
        let mut pkt = [0; 24];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "",
        };
        // One valid 40 ms Opus packet (TOC 0x50 = SILK WB 40 ms) promotes to VarJitter.
        let n = encode_rtp_into(111, false, 0, 0, 88, &[0x50, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, false, None, 0, 0, None, |_| true);
        assert!(engine.rx_tracks[&88].var_jitter.is_some());
        assert!(engine.rx_tracks[&88].var_jitter.as_ref().unwrap().ordered);

        // Send 20 ms packets (TOC 0x68) then stall 200 ms.
        let n = encode_rtp_into(111, false, 1, 1920, 88, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, false, None, 20, 20, None, |_| true);
        for t in (0..260).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        // Delayed packets arriving after 200 ms stall must still play (not be rejected).
        let n = encode_rtp_into(111, false, 2, 2880, 88, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, false, None, 260, 260, None, |_| true);
        assert!(engine.render_frame(260, &mut out, |_| false) > 0.1);
        assert_eq!(engine.rx_tracks[&88].packets_lost, 0);

        // Drain through starvation so next 20 ms talkspurt demotes back to JitterBuffer.
        for t in (280..1_200).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&88]
            .var_jitter
            .as_ref()
            .unwrap()
            .next_ts
            .is_none());
        let n = encode_rtp_into(111, false, 3, 57_600, 88, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, false, None, 1_200, 1_200, None, |_| {
            true
        });
        assert!(engine.rx_tracks[&88].var_jitter.is_none());
        assert!(engine.rx_tracks[&88].jitter.is_ordered());
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn var_jitter_demotion_preserves_last_played_ts_and_ignores_stale_red() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut out = [0.0; FRAME_SAMPLES];
        let mut pkt = [0; 24];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "",
        };
        let n = encode_rtp_into(111, false, 0, 0, 91, &[0x50, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, false, None, 0, 0, None, |_| true);
        assert!(engine.rx_tracks[&91].var_jitter.is_some());
        for t in (0..1_000).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        // Stale 20 ms RED block at consumed timestamp must neither demote nor replay.
        let tr = engine.rx_tracks.get_mut(&91).unwrap();
        let (kept, _) = tr.push_frame(
            0,
            0,
            &[0x68, 1, 2, 3],
            FRAME_SAMPLES,
            1_000,
            RxFrameKind::Redundant,
        );
        assert!(!kept);
        assert!(tr.var_jitter.is_some());
        // Fresh primary demotes VarJitter, preserving last_played_ts against subsequent stale 20 ms.
        let (kept_fresh, _) = tr.push_frame(
            2,
            57_600,
            &[0x68, 1, 2, 3],
            FRAME_SAMPLES,
            1_020,
            RxFrameKind::Primary,
        );
        assert!(kept_fresh);
        assert!(tr.var_jitter.is_none());
        assert!(!tr.jitter.accepts(0));
        tr.push_frame(
            1,
            960,
            &[0x68, 1, 2, 3],
            FRAME_SAMPLES,
            1_040,
            RxFrameKind::Primary,
        );
        assert_eq!(tr.jitter.stats.late, 1);
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn var_jitter_ordered_compresses_excess_backlog() {
        struct SineCodec;
        impl AudioCodec for SineCodec {
            fn encode(&mut self, _: &[f32], _: &mut [u8]) -> Option<usize> {
                None
            }
            fn open_decoder(&mut self, _: u32) {}
            fn close_decoder(&mut self, _: u32) {}
            fn reset_decoder(&mut self, _: u32) {}
            fn decode(&mut self, _: u32, _: Option<&[u8]>, out: &mut [f32]) -> bool {
                for (i, s) in out.iter_mut().enumerate() {
                    *s = (i as f32 * 2.0 * core::f32::consts::PI * 220.0 / 48_000.0).sin() * 0.5;
                }
                true
            }
            fn decode_fec(&mut self, _: u32, _: &[u8], _: &mut [f32]) -> bool {
                false
            }
            fn set_bitrate(&mut self, _: i32) {}
            fn set_loss_hint(&mut self, _: u8) {}
            fn set_dtx(&mut self, _: bool) {}
        }
        let mut vj = VarJitter::new(FRAME_SAMPLES);
        vj.set_ordered(true);
        // 15 frames (300 ms) buffered -> exceeds ordered target (60 ms) + 40 ms margin.
        for i in 0..15u64 {
            vj.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * FRAME_TS,
                    samples: FRAME_SAMPLES,
                    payload: vec![0x68, 1, 2, 3],
                    dtx: false,
                },
                0,
            );
        }
        let mut codec = SineCodec;
        let mut scratch = vec![0.0f32; MAX_OPUS_PACKET_SAMPLES];
        let mut out = [0.0f32; FRAME_SAMPLES];
        let before = vj.buffered_samples();
        let res = vj.render_20ms(100, 1, &mut codec, &mut scratch, &mut out);
        assert!(matches!(res, VarPlayout::Played));
        assert!(
            vj.buffered_samples() + FRAME_SAMPLES < before,
            "expected WSOLA compression on excess ordered backlog: before={before} after={}",
            vj.buffered_samples()
        );
    }

    #[test]
    fn outage_loss_does_not_trigger_red_on_recovery() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                ssrc: 42,
                ..Default::default()
            },
        );
        let mut rr = Vec::new();
        for (now, reporter, cumulative_lost, fraction_lost) in [
            (500, 3, 0, 0),
            (2500, 3, 0, 0),
            (2600, 4, 5, 0),
            (3000, 3, 100, 205),
            (3500, 3, 102, 20),
        ] {
            rr.clear();
            write_receiver_report(
                reporter,
                &[ReportBlock {
                    ssrc: 42,
                    cumulative_lost,
                    fraction_lost,
                    ..Default::default()
                }],
                &mut rr,
            );
            engine.ingest_rtcp(&rr, true, Some(40), now, |_| true);
            assert_eq!(
                engine.adaptive_red.depth(now),
                if now == 3500 { 2 } else { 0 }
            );
        }
    }

    #[test]
    fn outage_loss_still_updates_rtt_and_bwe_on_congestion() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                ssrc: 42,
                ..Default::default()
            },
        );
        let mut rr = Vec::new();
        let make_rr = |buf: &mut Vec<u8>, cumulative_lost: i32, fraction_lost: u8| {
            buf.clear();
            write_receiver_report(
                3,
                &[ReportBlock {
                    ssrc: 42,
                    cumulative_lost,
                    fraction_lost,
                    ..Default::default()
                }],
                buf,
            );
        };
        make_rr(&mut rr, 0, 0);
        engine.ingest_rtcp(&rr, true, Some(30), 500, |_| true);
        let initial_budget = engine.bwe.wire_budget_bps();
        for (now, lost, frac, rtt) in [
            (1_000, 100, 205, 180),
            (1_500, 180, 205, 220),
            (2_000, 260, 205, 240),
        ] {
            make_rr(&mut rr, lost, frac);
            engine.ingest_rtcp(&rr, true, Some(rtt), now, |_| true);
            assert_eq!(engine.adaptive_red.depth(now), 0);
        }
        assert!(engine.bwe.wire_budget_bps() < initial_budget);
    }

    #[test]
    fn repair_floor_decays_while_red_repairs_nothing() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut out = [0.0; FRAME_SAMPLES];
        let mut red = [0u8; 64];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: true,
            session_key: "",
        };
        let frame = [0x68u8, 1, 2, 3];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            10,
            9_600,
            42,
            &[
                (6_720, &frame[..]),
                (7_680, &frame[..]),
                (8_640, &frame[..]),
            ],
            &frame,
            &mut red,
        )
        .unwrap();
        engine.ingest_rtp(&red[..n], meta, 1, true, Some(80), 0, 0, None, |_| true);
        assert_eq!(engine.rx_tracks[&42].active_floor_ms, 100);

        // RED that repairs nothing is the clean-link default and must not hold the delay up.
        for step in 1..=6u64 {
            let now = step * 1_000;
            let seq = 10 + step as u16;
            let ts = 9_600 + step as u32 * 960;
            let m = pack_red_multi_into(
                63,
                111,
                false,
                seq,
                ts,
                42,
                &[(ts - 960, &frame[..])],
                &frame,
                &mut red,
            )
            .unwrap();
            engine.ingest_rtp(&red[..m], meta, 1, true, Some(40), now, now, None, |_| true);
            engine.render_frame(now, &mut out, |_| false);
        }
        assert_eq!(engine.rx_tracks[&42].active_floor_ms, 0);
    }

    fn plain_rtp(seq: u16, ssrc: u32) -> Vec<u8> {
        let mut pkt = vec![0u8; 16];
        let ts = u32::from(seq) * 960;
        let n = encode_rtp_into(111, false, seq, ts, ssrc, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        pkt.truncate(n);
        pkt
    }

    const PLAIN: RxMeta<'static> = RxMeta {
        receiver_id: 1,
        participant_id: 2,
        track_id: 1,
        generation: 1,
        is_rtx: false,
        is_red: false,
        session_key: "",
    };

    #[test]
    fn playout_delay_reaches_every_track_and_survives_resets_and_transport_changes() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let agent = PlayoutDelay {
            min_ms: 160,
            max_ms: 300,
        };
        engine.ingest_rtp(&plain_rtp(1, 7), PLAIN, 1, true, None, 0, 0, None, |_| true);
        engine.set_playout_delay(agent);
        let other = RxMeta {
            receiver_id: 2,
            participant_id: 3,
            ..PLAIN
        };
        engine.ingest_rtp(&plain_rtp(1, 8), other, 1, true, None, 0, 0, None, |_| true);

        let starts_at = |engine: &mut MediaEngine<MockCodec>, seq: u16, quic: bool, base: u64| {
            let mut out = [0.0; FRAME_SAMPLES];
            (0..40u64)
                .map(|i| base + i * 20)
                .find(|&now| {
                    let i = ((now - base) / 20) as u16;
                    for (ssrc, meta) in [(7, PLAIN), (8, other)] {
                        let pkt = plain_rtp(seq + i, ssrc);
                        engine.ingest_rtp(&pkt, meta, 1, quic, None, now, now, None, |_| true);
                    }
                    engine.render_frame(now, &mut out, |_| false);
                    engine.rx_tracks.values().all(|t| t.played_ms > 0)
                })
                .map(|now| now - base)
        };
        // Counted from 20 ms, one frame after the first packets.
        assert_eq!(starts_at(&mut engine, 2, true, 20), Some(140));

        for (quic, seq, base) in [(false, 100, 2_000), (true, 200, 4_000)] {
            engine.reset_rebuffer();
            for tr in engine.rx_tracks.values_mut() {
                tr.played_ms = 0;
            }
            assert_eq!(starts_at(&mut engine, seq, quic, base), Some(160));
        }

        engine.set_playout_delay(PlayoutDelay {
            min_ms: 0,
            max_ms: 9_000,
        });
        assert_eq!(
            engine.playout_delay(),
            PlayoutDelay {
                min_ms: 20,
                max_ms: 400
            }
        );
    }

    #[test]
    fn repair_wait_follows_the_measured_path_and_stops_at_the_delay_limit() {
        // The SFU is 4 ms away, but the sender that answers the NACK is not.
        // Keep primary RTP flowing every 20 ms during the repair interval.
        let lose_and_repair = |repair_ms: u64| {
            let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
            let mut floors = Vec::new();
            let mut next_start = 1u16;
            for round in 0..2u64 {
                let (t, seq) = (round * 5_000, next_start);
                engine.ingest_rtp(
                    &plain_rtp(seq, 7),
                    PLAIN,
                    1,
                    true,
                    Some(4),
                    t,
                    t,
                    None,
                    |_| true,
                );
                let gap_t = t + 60;
                engine.ingest_rtp(
                    &plain_rtp(seq + 3, 7),
                    PLAIN,
                    1,
                    true,
                    Some(4),
                    gap_t,
                    gap_t,
                    None,
                    |_| true,
                );
                floors.push(engine.rx_tracks[&7].active_floor_ms);
                let mut out = [0.0; FRAME_SAMPLES];
                let mut nack_retries = 0usize;
                let mut next_seq = seq + 4;
                let mut p_t = gap_t + 20;
                while p_t < gap_t + repair_ms {
                    engine.ingest_rtp(
                        &plain_rtp(next_seq, 7),
                        PLAIN,
                        1,
                        true,
                        Some(4),
                        p_t,
                        p_t,
                        None,
                        |_| {
                            nack_retries += 1;
                            true
                        },
                    );
                    engine.render_frame(p_t, &mut out, |_| false);
                    next_seq = next_seq.wrapping_add(1);
                    p_t += 20;
                }
                if round == 0 {
                    assert!(
                        nack_retries > 0,
                        "non-probe packet must still retry promptly"
                    );
                }
                next_start = next_seq;
                let mut rtx = vec![0u8; 32];
                // The newest fresh gap (seq + 2) is held as the RTT probe while seq + 1 retries.
                let osn = seq + 2;
                let ts = u32::from(osn) * 960;
                let n = pack_rtx_into(
                    112,
                    false,
                    1 + round as u16,
                    ts,
                    8,
                    osn,
                    &[0x68, 1, 2, 3],
                    &mut rtx,
                )
                .unwrap();
                let now = gap_t + repair_ms;
                let meta = RxMeta {
                    is_rtx: true,
                    ..PLAIN
                };
                engine.ingest_rtp(&rtx[..n], meta, 1, true, Some(4), now, now, None, |_| true);
                // Duplicate late RTX must not poison repair_rtt_ms.
                engine.ingest_rtp(
                    &rtx[..n],
                    meta,
                    1,
                    true,
                    Some(4),
                    now + 500,
                    now + 500,
                    None,
                    |_| true,
                );
                let tr = engine.rx_tracks.get_mut(&7).unwrap();
                tr.active_floor_ms = 0;
                tr.jitter.set_floor_ms(0);
            }
            floors
        };
        assert_eq!(lose_and_repair(100), [64, 160]);
        // A 250 ms repair misses the 200 ms limit, so waiting for it would only add delay.
        assert_eq!(lose_and_repair(250), [64, 0]);
    }

    #[test]
    fn repair_floor_survives_var_jitter_mode_transitions() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        engine.ingest_rtp(
            &plain_rtp(1, 9),
            PLAIN,
            1,
            true,
            Some(4),
            0,
            0,
            None,
            |_| true,
        );
        let tr = engine.rx_tracks.get_mut(&9).unwrap();
        tr.reserve_repair_time(120, 0);
        let vj = tr.promote_to_var_jitter(FRAME_SAMPLES);
        assert_eq!(vj.floor_ms, 120);
        assert_eq!(vj.target_delay_ms(), 120);
        vj.buf.clear();
        vj.pending_pcm.clear();
        vj.next_ts = None;
        // Demoting back to fixed jitter restores the active repair floor.
        let (kept, _) = tr.push_frame(
            2,
            2 * 960,
            &[0x68, 1, 2, 3],
            FRAME_SAMPLES,
            20,
            RxFrameKind::Primary,
        );
        assert!(kept);
        assert!(tr.var_jitter.is_none());
        assert_eq!(tr.active_floor_ms, 120);
        tr.jitter.pop(20);
        assert_eq!(tr.jitter.target_ms(), 120);
    }

    #[test]
    fn repair_floor_and_per_track_delay_never_exceed_configured_max() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        engine.set_playout_delay(PlayoutDelay {
            min_ms: 20,
            max_ms: 40,
        });
        engine.ingest_rtp(
            &plain_rtp(1, 9),
            PLAIN,
            1,
            true,
            Some(4),
            0,
            0,
            None,
            |_| true,
        );
        // NACK gap at max_ms = 40 must not push floor to 60 ms.
        engine.ingest_rtp(
            &plain_rtp(4, 9),
            PLAIN,
            1,
            true,
            Some(4),
            60,
            60,
            None,
            |_| true,
        );
        assert!(engine.rx_tracks[&9].active_floor_ms <= 40);

        // RED recovery at max_ms = 40 must also respect max_ms = 40.
        let mut red = [0u8; 64];
        let red_meta = RxMeta {
            is_red: true,
            ..PLAIN
        };
        let n = pack_red_multi_into(
            63,
            111,
            false,
            6,
            6 * 960,
            9,
            &[(5 * 960, &[0x68, 2][..])],
            &[0x68, 1],
            &mut red,
        )
        .unwrap();
        engine.ingest_rtp(
            &red[..n],
            red_meta,
            1,
            true,
            Some(4),
            100,
            100,
            None,
            |_| true,
        );
        assert!(engine.rx_tracks[&9].active_floor_ms <= 40);

        // Lowering max_ms clamps an existing higher floor and handles inverted inputs safely.
        let tr = engine.rx_tracks.get_mut(&9).unwrap();
        tr.set_playout_delay(PlayoutDelay {
            min_ms: 160,
            max_ms: 300,
        });
        tr.reserve_repair_time(200, 200);
        assert_eq!(tr.active_floor_ms, 200);
        tr.set_playout_delay(PlayoutDelay {
            min_ms: 300,
            max_ms: 20,
        });
        assert_eq!(
            tr.jitter.range(),
            PlayoutDelay {
                min_ms: 300,
                max_ms: 300
            }
        );
        tr.set_playout_delay(PlayoutDelay {
            min_ms: 20,
            max_ms: 60,
        });
        assert_eq!(tr.active_floor_ms, 60);
    }

    #[test]
    fn departed_distant_listener_stops_forcing_red_two() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                ssrc: 42,
                ..TxConfig::default()
            },
        );
        let mut rr = Vec::new();
        write_receiver_report(
            7,
            &[ReportBlock {
                ssrc: 42,
                fraction_lost: 0,
                last_sr: (ntp_from_monotonic_ms(10_000 - 250) >> 16) as u32,
                ..Default::default()
            }],
            &mut rr,
        );
        engine.ingest_rtcp(&rr, true, Some(4), 10_000, |_| true);
        rr.clear();
        write_receiver_report(
            8,
            &[ReportBlock {
                ssrc: 42,
                fraction_lost: 3,
                last_sr: (ntp_from_monotonic_ms(10_500 - 40) >> 16) as u32,
                ..Default::default()
            }],
            &mut rr,
        );
        engine.ingest_rtcp(&rr, true, Some(4), 10_500, |_| true);
        assert_eq!(engine.rate_decision(true, 10_500).red_depth, 2);

        // Once the distant listener has been silent past RTT_WINDOW_MS, nearby loss stays at depth 1.
        rr.clear();
        write_receiver_report(
            8,
            &[ReportBlock {
                ssrc: 42,
                fraction_lost: 3,
                last_sr: (ntp_from_monotonic_ms(20_500 - 40) >> 16) as u32,
                ..Default::default()
            }],
            &mut rr,
        );
        engine.ingest_rtcp(&rr, true, Some(4), 20_500, |_| true);
        assert_eq!(engine.rate_decision(true, 20_500).red_depth, 1);
    }

    #[test]
    fn distant_listener_gets_two_red_frames_only_after_loss() {
        let depth_after = |rtt_ms: u64, fraction_lost: u8| {
            let mut engine = MediaEngine::new(
                MockCodec::new(),
                TxConfig {
                    publish: true,
                    ssrc: 42,
                    ..TxConfig::default()
                },
            );
            let mut rr = Vec::new();
            for now in [10_000u64, 10_500, 11_000, 11_500] {
                write_receiver_report(
                    7,
                    &[ReportBlock {
                        ssrc: 42,
                        fraction_lost,
                        last_sr: (ntp_from_monotonic_ms(now - rtt_ms) >> 16) as u32,
                        ..Default::default()
                    }],
                    &mut rr,
                );
                engine.ingest_rtcp(&rr, true, Some(4), now, |_| true);
                rr.clear();
            }
            engine.rate_decision(true, 11_500).red_depth
        };
        assert_eq!(depth_after(250, 0), 1);
        assert_eq!(depth_after(250, 3), 2);
        assert_eq!(depth_after(100, 3), 1);
    }

    #[test]
    fn transport_and_end_to_end_delay_have_distinct_baselines() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                ssrc: 42,
                ..Default::default()
            },
        );
        engine.tick_rtcp(500, Some(10), |_| true);
        let mut rr = Vec::new();
        write_receiver_report(
            3,
            &[ReportBlock {
                ssrc: 42,
                last_sr: (ntp_from_monotonic_ms(1000) >> 16) as u32,
                ..Default::default()
            }],
            &mut rr,
        );
        engine.ingest_rtcp(&rr, true, Some(10), 1100, |_| true);
        assert_eq!(engine.bwe.wire_budget_bps(), 128_000);
    }

    #[test]
    fn reused_route_does_not_keep_previous_session_audio() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut pkt = [0; 16];
        encode_rtp_into(111, false, 1, 960, 42, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        for session_key in ["old", "new"] {
            engine.ingest_rtp(
                &pkt,
                RxMeta {
                    receiver_id: 1,
                    participant_id: 1,
                    track_id: 1,
                    generation: 1,
                    is_rtx: false,
                    is_red: false,
                    session_key,
                },
                1,
                false,
                None,
                0,
                0,
                None,
                |_| true,
            );
        }
        engine.drop_session("old");
        assert_eq!(engine.rx_tracks.len(), 1);
    }

    #[test]
    fn partial_fifo_fades_smoothly_to_zero_on_silence() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut tr = RxTrack::new(1, 2, 1, 1, 0);
        tr.primary_ssrc = 42;
        tr.pcm_fifo.extend(core::iter::repeat_n(0.5f32, 320));
        engine.rx_tracks.insert(42, tr);

        let mut out = [0.0f32; FRAME_SAMPLES];
        let _ = engine.render_frame(100, &mut out, |_| false);
        assert_eq!(out[0], 0.5);
        assert_eq!(out[319], 0.0);
        assert!(out[320..].iter().all(|&s| s == 0.0));
        let max_step = out
            .windows(2)
            .map(|w| (w[1] - w[0]).abs())
            .fold(0.0f32, f32::max);
        assert!(
            max_step <= 0.01,
            "expected smooth fade, max_step={max_step}"
        );
    }

    #[test]
    fn rtx_cooldown_suppresses_nack_amplification() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                rtx: true,
                rtx_pt: 112,
                rtx_ssrc: 99,
                ssrc: 42,
                initial_seq: 10,
                ..TxConfig::default()
            },
        );
        let pcm = [0.1f32; FRAME_SAMPLES];
        let mut sent = 0usize;
        engine.encode_frame(&pcm, true, None, 100, |_| {
            sent += 1;
            true
        });
        assert_eq!(sent, 1);

        // Build a Generic NACK RTCP packet targeting SSRC 42, seq 10.
        let mut nack = [0u8; 16];
        nack[0] = 0x81; // V=2, FMT=1 (NACK)
        nack[1] = 205; // RTPFB
        nack[2..4].copy_from_slice(&3u16.to_be_bytes()); // length = 3 words
        nack[4..8].copy_from_slice(&77u32.to_be_bytes()); // sender SSRC
        nack[8..12].copy_from_slice(&42u32.to_be_bytes()); // media SSRC
        nack[12..14].copy_from_slice(&10u16.to_be_bytes()); // PID = 10

        let mut rtx_count = 0usize;
        engine.ingest_rtcp(&nack, true, Some(20), 110, |_| {
            rtx_count += 1;
            true
        });
        engine.ingest_rtcp(&nack, true, Some(20), 120, |_| {
            rtx_count += 1;
            true
        });
        assert_eq!(
            rtx_count, 1,
            "repeated NACK inside cooldown must not amplify RTX"
        );

        engine.ingest_rtcp(&nack, true, Some(20), 160, |_| {
            rtx_count += 1;
            true
        });
        assert_eq!(rtx_count, 2, "NACK after cooldown elapses must resend RTX");
    }

    #[test]
    fn encode_frame_drops_plain_rtp_exceeding_max_datagram_bytes() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                red: false,
                ssrc: 42,
                ..TxConfig::default()
            },
        );
        let pcm = [0.2f32; FRAME_SAMPLES];
        let mut emitted = 0usize;
        engine.encode_frame(&pcm, true, Some(8), 100, |_| {
            emitted += 1;
            true
        });
        assert_eq!(emitted, 0);
        assert_eq!(engine.uplink_drops, 1);
    }

    #[test]
    fn dtx_send_failure_skips_frame_without_advancing_seq_or_silence() {
        struct DtxMockCodec(MockCodec, bool);
        impl AudioCodec for DtxMockCodec {
            fn encode(&mut self, _pcm: &[f32], out: &mut [u8]) -> Option<usize> {
                if self.1 {
                    out[0] = 0x00;
                    Some(1)
                } else {
                    self.0.encode(_pcm, out)
                }
            }
            fn set_bitrate(&mut self, bps: i32) {
                self.0.set_bitrate(bps);
            }
            fn set_dtx(&mut self, enabled: bool) {
                self.0.set_dtx(enabled);
            }
            fn set_loss_hint(&mut self, pct: u8) {
                self.0.set_loss_hint(pct);
            }
            fn decode(&mut self, source: u32, pkt: Option<&[u8]>, out: &mut [f32]) -> bool {
                self.0.decode(source, pkt, out)
            }
            fn decode_fec(&mut self, source: u32, pkt: &[u8], out: &mut [f32]) -> bool {
                self.0.decode_fec(source, pkt, out)
            }
            fn open_decoder(&mut self, id: u32) {
                self.0.open_decoder(id);
            }
            fn close_decoder(&mut self, id: u32) {
                self.0.close_decoder(id);
            }
            fn reset_decoder(&mut self, source: u32) {
                self.0.reset_decoder(source);
            }
        }
        let mut engine = MediaEngine::new(
            DtxMockCodec(MockCodec::new(), true),
            TxConfig {
                publish: true,
                red: false,
                ssrc: 42,
                initial_seq: 100,
                ..TxConfig::default()
            },
        );
        let pcm = [0.0f32; FRAME_SAMPLES];
        engine.encode_frame(&pcm, true, None, 100, |_| false);
        assert_eq!(engine.uplink_drops, 1);
        assert!(!engine.in_dtx_silence);
        assert_eq!(engine.packetizer.next_header().sequence, 100);

        engine.codec.1 = false;
        let mut sent = Vec::new();
        engine.encode_frame(&pcm, true, None, 120, |p| {
            sent.push(p.to_vec());
            true
        });
        assert_eq!(sent.len(), 1);
        let parsed = RtpPacket::parse(&sent[0]).unwrap();
        assert_eq!(parsed.header.sequence, 100);
    }

    #[test]
    fn opus_silence_rejects_empty_payload() {
        assert!(!opus_silence(&[]));
        assert!(opus_silence(&[0xf8]));
        assert!(opus_silence(&[0xf8, 0x00]));
        assert!(opus_silence(&[0xf8, 0xff, 0xfe]));
        assert!(!opus_silence(&[0xf8, 0x01, 0x02]));
    }

    #[test]
    fn ingest_rtp_skips_bad_jump_and_dup_jitter_and_handles_restart() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 1,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "",
        };
        let mut pkt = [0u8; 32];
        let payload = [0x68, 1, 2, 3];
        for (seq, ts, now) in [(1u16, 960u32, 20u64), (2, 1920, 40)] {
            let n = encode_rtp_into(111, false, seq, ts, 7, &payload, &mut pkt).unwrap();
            engine.ingest_rtp(&pkt[..n], meta, 1, true, Some(20), now, now, None, |_| {
                false
            });
        }
        let initial_epoch = engine.rx_tracks.get(&7).unwrap().source_epoch;
        assert_eq!(
            engine
                .rx_tracks
                .get(&7)
                .unwrap()
                .source_stats
                .as_ref()
                .unwrap()
                .jitter(),
            0
        );

        // Duplicate of seq 2 with huge arrival delay must not skew jitter.
        let n = encode_rtp_into(111, false, 2, 1920, 7, &payload, &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, true, Some(20), 500, 500, None, |_| {
            false
        });
        assert_eq!(
            engine
                .rx_tracks
                .get(&7)
                .unwrap()
                .source_stats
                .as_ref()
                .unwrap()
                .jitter(),
            0
        );

        // BadJump with huge arrival delay must not skew jitter.
        let n = encode_rtp_into(111, false, 40_000, 3_840, 7, &payload, &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, true, Some(20), 900, 900, None, |_| {
            false
        });
        assert_eq!(
            engine
                .rx_tracks
                .get(&7)
                .unwrap()
                .source_stats
                .as_ref()
                .unwrap()
                .jitter(),
            0
        );

        // Confirm restart: source_epoch advances and pending NACKs are cleared.
        let n = encode_rtp_into(111, false, 40_001, 4_800, 7, &payload, &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, true, Some(20), 920, 920, None, |_| {
            false
        });
        let tr = engine.rx_tracks.get_mut(&7).unwrap();
        assert_eq!(tr.source_epoch, initial_epoch + 1);
        let mut nacks = [0u16; NACK_MAX_BATCH];
        assert_eq!(tr.nack.collect_nacks(1_000, &mut nacks), 0);
    }

    #[test]
    fn ingest_rtp_red_reserves_repair_time_for_valid_blocks_only() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 1,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: true,
            session_key: "",
        };
        let opus_20ms = [0x68, 1, 2, 3];
        // Build a RED packet with strictly descending offsets where the middle block overlaps
        // the newest valid block; validation must stop at the first invalid block so the
        // oldest block is not accepted with a mismatched sequence offset.
        // block 0: ts_offset=2000 (gap from 960 would fit, but must stop at block 1)
        // block 1: ts_offset=1500 (gap from 960 is 540 < 960-sample duration)
        // block 2: ts_offset=960 (valid)
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&[0x80, 63, 0, 10, 0, 0, 0x25, 0x80, 0, 0, 0, 9]);
        for (off, len) in [(2000u16, 4u16), (1500, 4), (960, 4)] {
            pkt.push(0x80 | 111);
            pkt.push((off >> 6) as u8);
            pkt.push((((off & 0x3f) as u8) << 2) | ((len >> 8) as u8 & 0x03));
            pkt.push((len & 0xff) as u8);
        }
        pkt.push(111);
        pkt.extend_from_slice(&opus_20ms);
        pkt.extend_from_slice(&opus_20ms);
        pkt.extend_from_slice(&opus_20ms);
        pkt.extend_from_slice(&opus_20ms);

        engine.ingest_rtp(&pkt, meta, 1, true, Some(40), 200, 200, None, |_| false);
        let tr = engine.rx_tracks.get(&9).unwrap();
        // Only the single non-overlapping 960-offset block is valid:
        // window = (1 + 1) * 20 = 40 ms, + one frame of slack = 60 ms.
        assert_eq!(tr.active_floor_ms, 60);
        assert_eq!(engine.rx_red_recovered, 1);

        // Now send a packet whose newest redundant block has ts_offset < frame duration: 0 valid blocks.
        let mut bad_only = Vec::new();
        bad_only.extend_from_slice(&[0x80, 63, 0, 11, 0, 0, 0x29, 0x40, 0, 0, 0, 10]);
        for off in [200u16, 100u16] {
            bad_only.push(0x80 | 111);
            bad_only.push((off >> 6) as u8);
            bad_only.push(((off & 0x3f) as u8) << 2);
            bad_only.push(4);
        }
        bad_only.push(111);
        bad_only.extend_from_slice(&opus_20ms);
        bad_only.extend_from_slice(&opus_20ms);
        bad_only.extend_from_slice(&opus_20ms);
        engine.ingest_rtp(&bad_only, meta, 1, true, Some(40), 220, 220, None, |_| {
            false
        });
        assert_eq!(engine.rx_tracks.get(&10).unwrap().active_floor_ms, 0);
    }

    #[test]
    fn ingest_rtp_bad_jump_dropped_and_restart_resets_decoder_and_unwrappers() {
        struct ResetTrackingCodec {
            inner: MockCodec,
            resets: Vec<u32>,
        }
        impl AudioCodec for ResetTrackingCodec {
            fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize> {
                self.inner.encode(pcm, out)
            }
            fn open_decoder(&mut self, id: u32) {
                self.inner.open_decoder(id);
            }
            fn close_decoder(&mut self, id: u32) {
                self.inner.close_decoder(id);
            }
            fn reset_decoder(&mut self, id: u32) {
                self.resets.push(id);
                self.inner.reset_decoder(id);
            }
            fn decode(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool {
                self.inner.decode(id, packet, out)
            }
            fn decode_fec(&mut self, id: u32, next: &[u8], out: &mut [f32]) -> bool {
                self.inner.decode_fec(id, next, out)
            }
            fn set_bitrate(&mut self, bps: i32) {
                self.inner.set_bitrate(bps);
            }
            fn set_loss_hint(&mut self, pct: u8) {
                self.inner.set_loss_hint(pct);
            }
            fn set_dtx(&mut self, dtx: bool) {
                self.inner.set_dtx(dtx);
            }
        }

        let mut engine = MediaEngine::new(
            ResetTrackingCodec {
                inner: MockCodec::new(),
                resets: Vec::new(),
            },
            TxConfig::default(),
        );
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 1,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "",
        };
        let mut buf = [0u8; 32];
        let opus_20ms = [0x68, 1, 2, 3];
        let mut send =
            |eng: &mut MediaEngine<ResetTrackingCodec>, seq: u16, ts: u32, now_ms: u64| {
                let n = encode_rtp_into(111, false, seq, ts, 7, &opus_20ms, &mut buf).unwrap();
                eng.ingest_rtp(
                    &buf[..n],
                    meta,
                    1,
                    true,
                    Some(40),
                    now_ms,
                    now_ms,
                    None,
                    |_| false,
                );
            };

        // Pass probation.
        send(&mut engine, 100, 96_000, 100);
        send(&mut engine, 101, 96_960, 120);
        assert!(engine.codec.resets.is_empty());

        // Single huge jump is rejected before NACK tracking or jitter insertion.
        send(&mut engine, 40_000, 500_000, 140);
        let tr = engine.rx_tracks.get_mut(&7).unwrap();
        assert_eq!(tr.seq_unwrap.last, Some((1u64 << 16) + 101));
        assert_eq!(tr.ts_unwrap.last, Some((1u64 << 32) + 96_960));
        let mut nacks = [0u16; NACK_MAX_BATCH];
        assert_eq!(tr.nack.collect_nacks(1_000, &mut nacks), 0);
        assert!(engine.codec.resets.is_empty());

        // Sequential second packet confirms restart and resets unwrappers, rebuffer, and decoder.
        send(&mut engine, 40_001, 500_960, 160);
        assert_eq!(engine.codec.resets, vec![7]);
        let tr = engine.rx_tracks.get(&7).unwrap();
        assert_eq!(tr.seq_unwrap.last, Some((1u64 << 16) + 40_001));
        assert_eq!(tr.ts_unwrap.last, Some((1u64 << 32) + 500_960));
    }

    #[test]
    fn encode_frame_skips_capture_pause_gap_and_clamps_skip_frames() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                red: false,
                ssrc: 42,
                initial_seq: 10,
                initial_ts: 9_600,
                ..TxConfig::default()
            },
        );
        let pcm = [0.2f32; FRAME_SAMPLES];
        let mut sent = Vec::new();
        engine.encode_frame(&pcm, true, None, 1_000, |p| {
            sent.push(p.to_vec());
            true
        });
        assert_eq!(sent.len(), 1);
        let first = RtpPacket::parse(&sent[0]).unwrap();
        assert_eq!(first.header.sequence, 10);
        assert_eq!(first.header.timestamp, 9_600);

        // 120 ms elapsed since previous 20 ms frame -> missing_ms = 100 >= 60 -> skip 5 frames.
        engine.encode_frame(&pcm, true, None, 1_120, |p| {
            sent.push(p.to_vec());
            true
        });
        assert_eq!(sent.len(), 2);
        let second = RtpPacket::parse(&sent[1]).unwrap();
        assert_eq!(second.header.sequence, 11);
        assert_eq!(second.header.timestamp, 9_600 + 6 * 960);

        // skip_frames clamps to 500.
        engine.skip_frames(1_000);
        let hdr = engine.packetizer.next_header();
        assert_eq!(hdr.timestamp, 9_600 + (7 + 500) * 960);
    }

    #[test]
    fn rtx_out_of_window_osn_and_ts_jump_dropped() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus = [0x68u8, 1, 2, 3];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "bob",
        };
        let rtx_meta = RxMeta {
            is_rtx: true,
            ..meta
        };
        let mut rtp = [0u8; 64];
        for (seq, ts, now) in [
            (100u16, 10_000_000u32, 0u64),
            (101, 10_000_960, 20),
            (40_000, 500_000, 40),
            (40_001, 500_960, 60),
            (40_002, 501_920, 80),
        ] {
            let n = encode_rtp_into(111, false, seq, ts, 0x2222, &opus, &mut rtp).unwrap();
            engine.ingest_rtp(&rtp[..n], meta, 1, true, Some(20), now, now, None, |_| true);
        }
        let expected_ts_last = engine.rx_tracks[&0x2222].ts_unwrap.last;

        // Pre-restart stale RTX (out of OSN window and +197s ahead in wrapped ts).
        let mut rtx = [0u8; 64];
        let n = pack_rtx_into(112, false, 1, 9_999_040, 0x2223, 99, &opus, &mut rtx).unwrap();
        engine.ingest_rtp(
            &rtx[..n],
            rtx_meta,
            1,
            true,
            Some(20),
            100,
            100,
            Some(0x2222),
            |_| true,
        );
        assert_eq!(engine.rx_tracks[&0x2222].ts_unwrap.last, expected_ts_last);
        assert_eq!(engine.rx_rtx_recovered, 0);

        // In-window OSN with huge timestamp jump must also be rejected.
        let n = pack_rtx_into(
            112,
            false,
            2,
            501_920 + 10 * SAMPLE_RATE,
            0x2223,
            40_000,
            &opus,
            &mut rtx,
        )
        .unwrap();
        engine.ingest_rtp(
            &rtx[..n],
            rtx_meta,
            1,
            true,
            Some(20),
            100,
            100,
            Some(0x2222),
            |_| true,
        );
        assert_eq!(engine.rx_tracks[&0x2222].ts_unwrap.last, expected_ts_last);
        assert_eq!(engine.rx_rtx_recovered, 0);
    }

    #[test]
    fn var_jitter_fractional_gap_clamps_next_ts() {
        let mut codec = MockCodec::new();
        codec.open_decoder(7);
        let mut vj = VarJitter::new(FRAME_SAMPLES);
        vj.next_ts = Some(1_000);
        vj.last_seq = Some(1);
        vj.push(
            VarPacket {
                ext_seq: 3,
                timestamp: 1_060,
                samples: FRAME_SAMPLES,
                payload: vec![0x68, 1, 2, 3],
                dtx: false,
            },
            0,
        );
        vj.push(
            VarPacket {
                ext_seq: 4,
                timestamp: 2_020,
                samples: FRAME_SAMPLES,
                payload: vec![0x68, 1, 2, 3],
                dtx: false,
            },
            20,
        );
        let mut scratch = vec![0.0f32; MAX_OPUS_PACKET_SAMPLES];
        let mut out = [0.0f32; FRAME_SAMPLES];
        let res = vj.render_20ms(40, 7, &mut codec, &mut scratch, &mut out);
        assert!(matches!(
            res,
            VarPlayout::Concealed {
                lost: true,
                underrun: true
            }
        ));
        // The valid packet at 1060 must not be deleted by a rounded 120-sample conceal step.
        assert_eq!(vj.next_ts, Some(2_020));
        assert_eq!(vj.last_seq, Some(3));
        assert_eq!(vj.plc_run, 0);
    }

    #[test]
    fn var_jitter_reprime_after_silence_eviction_and_last_played() {
        let mut codec = MockCodec::new();
        codec.open_decoder(7);
        let mut vj = VarJitter::new(480);
        let mut scratch = vec![0.0f32; MAX_OPUS_PACKET_SAMPLES];
        let mut out = [0.0f32; FRAME_SAMPLES];

        // DTX packet followed by a gap re-enters priming instead of immediate PLC.
        vj.push(
            VarPacket {
                ext_seq: 1,
                timestamp: 1_000,
                samples: 480,
                payload: vec![0x00],
                dtx: true,
            },
            0,
        );
        vj.push(
            VarPacket {
                ext_seq: 2,
                timestamp: 5_000,
                samples: 480,
                payload: vec![0x68, 1, 2, 3],
                dtx: false,
            },
            100,
        );
        assert!(matches!(
            vj.render_20ms(100, 7, &mut codec, &mut scratch, &mut out),
            VarPlayout::Played
        ));
        assert_eq!(vj.next_ts, None);
        assert_eq!(vj.plc_run, 0);
        assert!(vj.in_silence);

        // Starvation sets last_played_ts so stale packets cannot replay.
        let mut vj2 = VarJitter::new(480);
        vj2.next_ts = Some(10_000);
        vj2.plc_run = VAR_JITTER_MAX_PLC_RUN;
        assert!(matches!(
            vj2.render_20ms(200, 7, &mut codec, &mut scratch, &mut out),
            VarPlayout::Silence
        ));
        vj2.push(
            VarPacket {
                ext_seq: 1,
                timestamp: 9_000,
                samples: 480,
                payload: vec![0x68, 1, 2, 3],
                dtx: false,
            },
            220,
        );
        assert!(vj2.buf.is_empty());

        // Evicting front packet at VAR_JITTER_MAX_PACKETS advances next_ts.
        let mut vj3 = VarJitter::new(120);
        vj3.max_delay_ms = 400;
        vj3.next_ts = Some(0);
        for i in 0..=VAR_JITTER_MAX_PACKETS as u64 {
            vj3.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * 120,
                    samples: 120,
                    payload: vec![0x68, 1, 2, 3],
                    dtx: false,
                },
                i,
            );
        }
        assert_eq!(vj3.next_ts, Some(120));
    }

    #[test]
    fn promote_to_var_jitter_migrates_pcm_fifo_and_live_jitter_state() {
        let mut tr = RxTrack::new(1, 2, 1, 1, 0);
        tr.pcm_fifo.extend(core::iter::repeat_n(0.42f32, 320));
        tr.next_20ms_ts = Some(999_999);
        tr.first_20ms_arrival_ms = Some(123);
        let vj = tr.promote_to_var_jitter(480);
        assert_eq!(vj.pending_pcm.len(), 320);
        assert_eq!(vj.pending_pcm[0], 0.42);
        assert_eq!(vj.next_ts, None);
        assert_eq!(vj.started_at_ms, None);
        assert!(tr.pcm_fifo.is_empty());
    }

    #[test]
    fn configure_tx_unpublish_clears_red_and_ssrc_change_resets_rtcp_state() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                red: true,
                red_pt: 63,
                rtx: true,
                rtx_pt: 112,
                rtx_ssrc: 0x1112,
                ssrc: 0x1111,
                initial_seq: 1,
                initial_ts: 960,
                ..TxConfig::default()
            },
        );
        let pcm = [0.2f32; FRAME_SAMPLES];
        engine.encode_frame(&pcm, true, None, 100, |_| true);
        engine.encode_frame(&pcm, true, None, 120, |_| true);
        engine.adaptive_red.on_nack(1, 130);
        engine.last_report_loss.push_back(ReporterState {
            ssrc: 0x9999,
            cumulative_lost: 5,
            min_rtt_ms: Some(40),
            min_rtt_at_ms: 130,
            last_rtt_at_ms: Some(130),
        });
        engine.last_e2e_rtt_ms = Some(130);
        engine.last_sr_ms = 500;
        let old_epoch = engine.packetizer.source_epoch;

        engine.configure_tx(TxConfig {
            publish: false,
            ssrc: 0,
            ..TxConfig::default()
        });
        assert_eq!(engine.prev_tx_len, 0);
        assert!(engine.rtx_history.get(1).is_none());
        assert!(!engine.in_dtx_silence);
        assert_eq!(engine.last_encode_ms, None);
        assert!(engine.packetizer.next_header().marker);

        // Republish on a new SSRC with preserve_clock: true resets RTCP baseline and epoch.
        engine.last_report_loss.push_back(ReporterState {
            ssrc: 0x8888,
            cumulative_lost: 10,
            min_rtt_ms: Some(50),
            min_rtt_at_ms: 200,
            last_rtt_at_ms: Some(200),
        });
        engine.last_e2e_rtt_ms = Some(200);
        engine.last_sr_ms = 600;
        engine.configure_tx(TxConfig {
            publish: true,
            ssrc: 0x2222,
            rtx_ssrc: 0x2223,
            preserve_clock: true,
            ..TxConfig::default()
        });
        assert!(engine.last_report_loss.is_empty());
        assert_eq!(engine.last_e2e_rtt_ms, None);
        assert_eq!(engine.last_sr_ms, 0);
        assert_ne!(engine.packetizer.source_epoch, old_epoch);
        assert!(engine.packetizer.next_header().marker);
    }

    #[test]
    fn same_logical_ssrc_change_resets_on_random_jump_and_drops_stale_gen() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus = [0x68u8, 1, 2, 3];
        let mut rtp = [0u8; 64];
        let meta_g1 = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "bob",
        };
        for (seq, ts, now) in [(100u16, 96_000u32, 0u64), (101, 96_960, 20)] {
            let n = encode_rtp_into(111, false, seq, ts, 0x2222, &opus, &mut rtp).unwrap();
            engine.ingest_rtp(&rtp[..n], meta_g1, 1, false, None, now, now, None, |_| true);
        }

        // Republish on new SSRC with seq inside [-100..3000] and backwards ts.
        let meta_g2 = RxMeta {
            receiver_id: 2,
            generation: 2,
            ..meta_g1
        };
        for (seq, ts, now) in [
            (150u16, 50_000u32, 40u64),
            (151, 50_960, 60),
            (152, 51_920, 80),
        ] {
            let n = encode_rtp_into(111, false, seq, ts, 0x3333, &opus, &mut rtp).unwrap();
            engine.ingest_rtp(&rtp[..n], meta_g2, 2, false, None, now, now, None, |_| true);
        }
        assert_eq!(engine.rx_tracks[&0x2222].primary_ssrc, 0x3333);
        assert_eq!(
            engine.rx_tracks[&0x2222].ts_unwrap.last,
            Some((1u64 << 32) + 51_920)
        );

        // Stale draining packet from old SSRC / old generation must be ignored.
        let n = encode_rtp_into(111, false, 102, 97_920, 0x2222, &opus, &mut rtp).unwrap();
        engine.ingest_rtp(&rtp[..n], meta_g1, 2, false, None, 100, 100, None, |_| true);
        assert_eq!(engine.rx_tracks[&0x2222].primary_ssrc, 0x3333);
        assert_eq!(
            engine.rx_tracks[&0x2222].ts_unwrap.last,
            Some((1u64 << 32) + 51_920)
        );
    }

    #[test]
    fn multi_listener_rr_rtt_does_not_poison_shared_baseline() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                publish: true,
                ssrc: 42,
                ..TxConfig::default()
            },
        );
        let mut rr = Vec::new();
        for step in 0..20u64 {
            let now = 2_000 + step * 500;
            let (reporter, rtt_ms) = if step % 2 == 0 {
                (3u32, 20u64)
            } else {
                (4u32, 280u64)
            };
            rr.clear();
            write_receiver_report(
                reporter,
                &[ReportBlock {
                    ssrc: 42,
                    last_sr: (ntp_from_monotonic_ms(now - rtt_ms) >> 16) as u32,
                    ..Default::default()
                }],
                &mut rr,
            );
            engine.ingest_rtcp(&rr, true, None, now, |_| true);
        }
        assert_eq!(engine.bwe.wire_budget_bps(), 128_000);
    }

    #[test]
    fn compute_rms_measures_quiet_signals_without_floor() {
        let quiet_80 = [1e-4f32; 16];
        let rms_80 = compute_rms(&quiet_80);
        assert!((rms_80 - 1e-4).abs() < 1e-6, "rms_80={rms_80}");

        let quiet_120 = [1e-6f32; 16];
        let rms_120 = compute_rms(&quiet_120);
        assert!((rms_120 - 1e-6).abs() < 1e-8, "rms_120={rms_120}");

        assert_eq!(compute_rms(&[0.0; 16]), 0.0);
        assert_eq!(compute_rms(&[f32::MAX; 4]), 1.0);
    }

    #[test]
    fn render_frame_drains_muted_session_jitter_and_pcm_fifo() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus = [0x68u8, 1, 2, 3];
        let mut rtp = [0u8; 64];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "bob",
        };
        for i in 0..3u16 {
            let n = encode_rtp_into(111, false, i, i as u32 * 960, 42, &opus, &mut rtp).unwrap();
            engine.ingest_rtp(
                &rtp[..n],
                meta,
                1,
                false,
                None,
                i as u64 * 20,
                i as u64 * 20,
                None,
                |_| true,
            );
        }
        engine
            .rx_tracks
            .get_mut(&42)
            .unwrap()
            .pcm_fifo
            .extend([0.5; 200]);

        let mut out = [0.0f32; FRAME_SAMPLES];
        let rms = engine.render_frame(60, &mut out, |s| s == "bob");
        assert_eq!(rms, 0.0);
        assert!(out.iter().all(|&s| s == 0.0));
        let tr = &engine.rx_tracks[&42];
        assert!(tr.pcm_fifo.is_empty());
        assert_eq!(tr.jitter.level_ms(), 40);
    }

    #[test]
    fn var_jitter_early_startup_requires_contiguous_samples() {
        let mut vj = VarJitter::new(480);
        let mut codec = MockCodec::new();
        codec.open_decoder(1);
        let mut scratch = vec![0.0f32; MAX_OPUS_PACKET_SAMPLES];
        let mut out = [0.0f32; FRAME_SAMPLES];
        // 10 ms packets 0, 2, 3, 4 total 40 ms but are not contiguous from packet 0.
        for (seq, ts) in [(0u64, 0u64), (2, 960), (3, 1440), (4, 1920)] {
            vj.push(
                VarPacket {
                    ext_seq: seq,
                    timestamp: ts,
                    samples: 480,
                    payload: vec![1, 2, 3],
                    dtx: false,
                },
                0,
            );
        }
        assert!(matches!(
            vj.render_20ms(0, 1, &mut codec, &mut scratch, &mut out),
            VarPlayout::Silence
        ));
        // Supplying missing packet 1 makes 50 ms contiguous so playback starts cleanly.
        vj.push(
            VarPacket {
                ext_seq: 1,
                timestamp: 480,
                samples: 480,
                payload: vec![1, 2, 3],
                dtx: false,
            },
            5,
        );
        assert!(matches!(
            vj.render_20ms(5, 1, &mut codec, &mut scratch, &mut out),
            VarPlayout::Played
        ));
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn switching_quic_to_ordered_clears_active_floor() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let mut pkt = [0u8; 20];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "p",
        };
        let n = encode_rtp_into(111, true, 0, 0, 0x4242, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, true, None, 0, 0, None, |_| true);
        engine.rx_tracks.get_mut(&0x4242).unwrap().active_floor_ms = 120;
        engine
            .rx_tracks
            .get_mut(&0x4242)
            .unwrap()
            .jitter
            .set_floor_ms(120);

        let n = encode_rtp_into(
            111,
            false,
            1,
            FRAME_TS as u32,
            0x4242,
            &[0x68, 1, 2, 3],
            &mut pkt,
        )
        .unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, false, None, 20, 20, None, |_| true);
        let mut out = [0.0f32; FRAME_SAMPLES];
        let _ = engine.render_frame(2_000, &mut out, |_| false);
        assert_eq!(engine.rx_tracks[&0x4242].active_floor_ms, 0);
    }

    #[test]
    fn failed_emit_rtcp_does_not_trap_probe_seq_or_consume_retries() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 1,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "p",
        };
        let mut pkt = [0u8; 64];
        let n = encode_rtp_into(111, true, 10, 0, 0x4242, &[0x68, 1, 2, 3], &mut pkt).unwrap();
        engine.ingest_rtp(&pkt[..n], meta, 1, true, None, 0, 0, None, |_| false);

        // First trigger with a 2-packet gap (11, 12 missing) so reorder wait does not hold it back;
        // emit_rtcp returns false (transient send failure).
        let n = encode_rtp_into(
            111,
            false,
            13,
            3 * FRAME_TS as u32,
            0x4242,
            &[0x68, 1, 2, 3],
            &mut pkt,
        )
        .unwrap();
        let mut attempts = 0usize;
        engine.ingest_rtp(&pkt[..n], meta, 1, true, None, 20, 20, None, |_| {
            attempts += 1;
            false
        });
        assert_eq!(attempts, 1);

        // Subsequent tick retries immediately instead of waiting 300 ms for probe_wait_ms.
        let n = encode_rtp_into(
            111,
            false,
            14,
            4 * FRAME_TS as u32,
            0x4242,
            &[0x68, 1, 2, 3],
            &mut pkt,
        )
        .unwrap();
        let mut sent = false;
        engine.ingest_rtp(&pkt[..n], meta, 1, true, None, 40, 40, None, |_| {
            sent = true;
            true
        });
        assert!(sent, "expected immediate NACK retry after failed emit_rtcp");

        // RTX for seq 12 (newest fresh probe) arrives 120 ms after actual send at t=40 (t=160).
        let rtx_meta = RxMeta {
            is_rtx: true,
            ..meta
        };
        let mut rtx = [0u8; 64];
        let n = media_rtp::rtx::pack_rtx_into(
            112,
            false,
            1,
            2 * FRAME_TS as u32,
            0x5252,
            12,
            &[0x68, 1, 2, 3],
            &mut rtx,
        )
        .unwrap();
        engine.ingest_rtp(
            &rtx[..n],
            rtx_meta,
            1,
            true,
            Some(0x4242),
            160,
            160,
            None,
            |_| false,
        );
        assert_eq!(engine.rx_tracks[&0x4242].repair_rtt_ms, Some(120));
    }

    #[test]
    fn var_jitter_respects_configured_playout_max_ms() {
        let mut tr = RxTrack::new(1, 1, 1, 1, 0);
        tr.set_playout_delay(PlayoutDelay {
            min_ms: 160,
            max_ms: 300,
        });
        let frame_60ms = 3 * FRAME_SAMPLES;
        let vj = tr.promote_to_var_jitter(frame_60ms);
        for i in 0..10u64 {
            vj.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * frame_60ms as u64,
                    samples: frame_60ms,
                    payload: alloc::vec![0x68, 1, 2, 3],
                    dtx: false,
                },
                i * 10,
            );
        }
        assert!(
            vj.level_ms() <= 300,
            "expected unordered VarJitter <= 300 ms, got {} ms",
            vj.level_ms()
        );

        // Ordered playout exists only with the tsm feature.
        if !cfg!(feature = "tsm") {
            return;
        }
        // Ordered mode with 300..400 ms allows up to 1200 ms (400 + 800 ms stall headroom).
        let mut ord = RxTrack::new(2, 1, 2, 1, 0);
        ord.jitter.set_ordered(true);
        ord.set_playout_delay(PlayoutDelay {
            min_ms: 300,
            max_ms: 400,
        });
        let vj_ord = ord.promote_to_var_jitter(frame_60ms);
        for i in 0..20u64 {
            vj_ord.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * frame_60ms as u64,
                    samples: frame_60ms,
                    payload: alloc::vec![0x68, 1, 2, 3],
                    dtx: false,
                },
                0,
            );
        }
        assert_eq!(
            vj_ord.level_ms(),
            1200,
            "expected ordered VarJitter to hold 1200 ms without premature trim"
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn build_rtp_with_audio_level(
        pt: u8,
        seq: u16,
        ts: u32,
        ssrc: u32,
        ext_id: u8,
        voice: bool,
        dbov: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(20 + payload.len());
        out.push(0x90);
        out.push(pt);
        out.extend_from_slice(&seq.to_be_bytes());
        out.extend_from_slice(&ts.to_be_bytes());
        out.extend_from_slice(&ssrc.to_be_bytes());
        out.extend_from_slice(&0xBEDEu16.to_be_bytes());
        out.extend_from_slice(&1u16.to_be_bytes());
        out.extend_from_slice(&[ext_id << 4, (u8::from(voice) << 7) | (dbov & 0x7f), 0, 0]);
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn audio_levels_ext_precedence_pcm_fallback_local_mute_and_removal() {
        let mut engine = MediaEngine::new(
            MockCodec::new(),
            TxConfig {
                ssrc: 0x9999,
                publish: true,
                ..TxConfig::default()
            },
        );
        let mut out_pcm = [0.0f32; FRAME_SAMPLES];
        let mut levels = Vec::with_capacity(MAX_AUDIO_LEVEL_ENTRIES);
        // Disabled by default.
        assert_eq!(engine.poll_audio_levels(100, &mut levels), 0);

        engine.set_audio_level_interval_ms(100);
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 7,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-a",
        };
        let opus = [0x68, 1, 2, 3];
        // Feed remote packets with RFC 6464 dbov=3 (very loud, overrides MockCodec 0.25 ~= 12 dBov).
        for i in 0..6u16 {
            let pkt = build_rtp_with_audio_level(
                111,
                i,
                u32::from(i) * FRAME_TS as u32,
                0x2222,
                1,
                true,
                3,
                &opus,
            );
            let t = u64::from(i) * 20;
            engine.ingest_rtp(&pkt, meta, 1, false, None, t, t, None, |_| false);
            let _ = engine.render_frame(t, &mut out_pcm, |_| false);
        }
        // Feed local TX frame.
        let loud = [0.5f32; FRAME_SAMPLES];
        engine.encode_frame(&loud, false, None, 100, |_| true);
        let n = engine.poll_audio_levels(100, &mut levels);
        assert_eq!(n, 2);
        let rx = levels.iter().find(|l| !l.is_local).unwrap();
        let tx = levels.iter().find(|l| l.is_local).unwrap();
        assert!(rx.from_extension);
        assert_eq!(rx.participant_id, 2);
        assert_eq!(rx.track_id, 7);
        assert!(rx.level > tx.level);
        assert_eq!(tx.ssrc, 0x9999);
        assert!(!tx.from_extension);

        // Local mute emits immediate trailing zero.
        engine.set_muted(true);
        let _ = engine.poll_audio_levels(200, &mut levels);
        let tx_zero = levels.iter().find(|l| l.is_local).unwrap();
        assert_eq!(tx_zero.level, 0.0);
        assert!(!tx_zero.is_speaking);

        // Handover SSRC rebind keeps a single continuous entry.
        let rebound_pkt =
            build_rtp_with_audio_level(111, 6, 6 * FRAME_TS as u32, 0x3333, 1, true, 6, &opus);
        let rebound_meta = RxMeta {
            generation: 2,
            ..meta
        };
        engine.ingest_rtp(
            &rebound_pkt,
            rebound_meta,
            2,
            false,
            None,
            220,
            220,
            None,
            |_| false,
        );
        let n = engine.poll_audio_levels(300, &mut levels);
        let remote_entries: Vec<_> = levels[..n].iter().filter(|l| !l.is_local).collect();
        assert_eq!(remote_entries.len(), 1);
        assert_eq!(remote_entries[0].ssrc, 0x3333);

        // Eviction queues a trailing zero.
        engine.drop_session("sess-a");
        let n = engine.poll_audio_levels(400, &mut levels);
        assert_eq!(n, 1);
        assert_eq!(levels[0].participant_id, 2);
        assert_eq!(levels[0].level, 0.0);
        assert!(!levels[0].is_speaking);

        // Subsequent idle poll returns 0.
        assert_eq!(engine.poll_audio_levels(500, &mut levels), 0);

        // PCM fallback works when no RFC 6464 extension is present.
        let mut plain_buf = [0u8; 32];
        for i in 0..6u16 {
            let len = encode_rtp_into(
                111,
                false,
                i,
                u32::from(i) * FRAME_TS as u32,
                0x4444,
                &opus,
                &mut plain_buf,
            )
            .unwrap();
            let t = 600 + u64::from(i) * 20;
            engine.ingest_rtp(
                &plain_buf[..len],
                RxMeta {
                    receiver_id: 2,
                    participant_id: 5,
                    track_id: 9,
                    generation: 2,
                    is_rtx: false,
                    is_red: false,
                    session_key: "sess-b",
                },
                2,
                false,
                None,
                t,
                t,
                None,
                |_| false,
            );
            let _ = engine.render_frame(t, &mut out_pcm, |_| false);
        }
        let n = engine.poll_audio_levels(720, &mut levels);
        assert_eq!(n, 1);
        assert_eq!(levels[0].participant_id, 5);
        assert!(!levels[0].from_extension);
        assert!(levels[0].level > 0.0);

        // Disabling resets cleanly.
        engine.set_audio_level_interval_ms(0);
        assert_eq!(engine.poll_audio_levels(900, &mut levels), 0);

        // Backward clock resets timing instead of freezing future polls.
        engine.set_muted(false);
        engine.set_audio_level_interval_ms(100);
        engine.encode_frame(&loud, false, None, 1_000, |_| true);
        assert_eq!(engine.poll_audio_levels(1_000, &mut levels), 1);
        assert_eq!(engine.poll_audio_levels(500, &mut levels), 0);
        engine.encode_frame(&loud, false, None, 600, |_| true);
        assert_eq!(engine.poll_audio_levels(600, &mut levels), 1);
    }

    #[test]
    fn red_uses_outer_ext_and_rtx_does_not() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        engine.set_audio_level_interval_ms(100);
        let frame = [0x68, 1, 2, 3];
        let mut red = [0u8; 80];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            10,
            10 * FRAME_TS as u32,
            0x5555,
            &[(9 * FRAME_TS as u32, &frame)],
            &frame,
            &mut red,
        )
        .unwrap();
        // Inject RFC 8285 one-byte audio level extension (id=1, V=1, dbov=8) into outer RED packet.
        let mut red_ext = Vec::with_capacity(n + 8);
        red_ext.push(red[0] | 0x10);
        red_ext.extend_from_slice(&red[1..12]);
        red_ext.extend_from_slice(&0xBEDEu16.to_be_bytes());
        red_ext.extend_from_slice(&1u16.to_be_bytes());
        red_ext.extend_from_slice(&[0x10, 0x80 | 8, 0, 0]);
        red_ext.extend_from_slice(&red[12..n]);
        let red_meta = RxMeta {
            receiver_id: 3,
            participant_id: 9,
            track_id: 4,
            generation: 1,
            is_rtx: false,
            is_red: true,
            session_key: "sess-red",
        };
        engine.ingest_rtp(&red_ext, red_meta, 1, false, None, 20, 20, None, |_| false);
        // RTX packet carrying an extension must not override or add ext level.
        let mut rtx = [0u8; 40];
        let rn = pack_rtx_into(
            112,
            false,
            1,
            11 * FRAME_TS as u32,
            0x6666,
            11,
            &frame,
            &mut rtx,
        )
        .unwrap();
        let mut rtx_ext = Vec::with_capacity(rn + 8);
        rtx_ext.push(rtx[0] | 0x10);
        rtx_ext.extend_from_slice(&rtx[1..12]);
        rtx_ext.extend_from_slice(&0xBEDEu16.to_be_bytes());
        rtx_ext.extend_from_slice(&1u16.to_be_bytes());
        rtx_ext.extend_from_slice(&[0x10, 0x80, 0, 0]);
        rtx_ext.extend_from_slice(&rtx[12..rn]);
        let rtx_meta = RxMeta {
            is_rtx: true,
            is_red: false,
            ..red_meta
        };
        engine.ingest_rtp(
            &rtx_ext,
            rtx_meta,
            1,
            false,
            None,
            40,
            40,
            Some(0x5555),
            |_| false,
        );
        let mut levels = Vec::with_capacity(MAX_AUDIO_LEVEL_ENTRIES);
        let count = engine.poll_audio_levels(100, &mut levels);
        assert_eq!(count, 1);
        assert!(levels[0].from_extension);
        let mut expected = LevelTracker::new();
        expected.record_ext(8, true, 20);
        let expected_out = expected.flush(100).unwrap();
        assert!(
            (levels[0].level - expected_out.level).abs() < 1e-6,
            "got {} expected {}",
            levels[0].level,
            expected_out.level
        );
    }

    #[test]
    fn audio_level_silenced_on_unpublish_and_reset_tx() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        engine.configure_tx(TxConfig {
            ssrc: 0x9999,
            publish: true,
            ..TxConfig::default()
        });
        engine.set_audio_level_interval_ms(100);
        let loud = [0.5f32; FRAME_SAMPLES];
        let mut levels = Vec::with_capacity(MAX_AUDIO_LEVEL_ENTRIES);

        engine.encode_frame(&loud, false, None, 100, |_| true);
        assert_eq!(engine.poll_audio_levels(100, &mut levels), 1);
        assert!(levels[0].is_local && levels[0].level > 0.0);

        // Non-preserve-clock configure_tx with publish=false silences tx_level immediately.
        engine.configure_tx(TxConfig {
            ssrc: 0x9999,
            publish: false,
            preserve_clock: false,
            ..TxConfig::default()
        });
        assert_eq!(engine.poll_audio_levels(200, &mut levels), 1);
        assert!(levels[0].is_local);
        assert_eq!(levels[0].level, 0.0);
        assert!(!levels[0].is_speaking);
        assert_eq!(engine.poll_audio_levels(300, &mut levels), 0);

        // Android apply_publication(None) path: publish_audio=false followed by reset_tx_state().
        engine.configure_tx(TxConfig {
            ssrc: 0x9999,
            publish: true,
            ..TxConfig::default()
        });
        engine.encode_frame(&loud, false, None, 400, |_| true);
        assert_eq!(engine.poll_audio_levels(400, &mut levels), 1);
        assert!(levels[0].level > 0.0);
        engine.publish_audio = false;
        engine.reset_tx_state();
        assert_eq!(engine.poll_audio_levels(500, &mut levels), 1);
        assert!(levels[0].is_local);
        assert_eq!(levels[0].level, 0.0);
        assert!(!levels[0].is_speaking);
        assert_eq!(engine.poll_audio_levels(600, &mut levels), 0);
    }

    #[test]
    fn duplicate_and_late_primary_ext_levels_are_ignored() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        engine.set_audio_level_interval_ms(100);
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 3,
            track_id: 5,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-dup",
        };
        let opus = [0x68, 1, 2, 3];
        // Accept seq 1 and seq 2 with quiet ext (dbov=50, below speaking threshold).
        let pkt1 = build_rtp_with_audio_level(111, 1, FRAME_TS as u32, 0x3333, 1, false, 50, &opus);
        let pkt2 =
            build_rtp_with_audio_level(111, 2, 2 * FRAME_TS as u32, 0x3333, 1, false, 50, &opus);
        engine.ingest_rtp(&pkt1, meta, 1, false, None, 20, 20, None, |_| false);
        engine.ingest_rtp(&pkt2, meta, 1, false, None, 40, 40, None, |_| false);

        // Duplicate older seq 1 carrying loud ext (dbov=0) must be ignored.
        let dup1 = build_rtp_with_audio_level(111, 1, FRAME_TS as u32, 0x3333, 1, true, 0, &opus);
        engine.ingest_rtp(&dup1, meta, 1, false, None, 60, 60, None, |_| false);

        // Play out frames so seq 1 is also behind last_played_ts (late).
        let mut out_pcm = [0.0f32; FRAME_SAMPLES];
        for t in [60, 80, 100, 120] {
            let _ = engine.render_frame(t, &mut out_pcm, |_| false);
        }
        let late0 = build_rtp_with_audio_level(111, 0, 0, 0x3333, 1, true, 0, &opus);
        engine.ingest_rtp(&late0, meta, 1, false, None, 120, 120, None, |_| false);

        let mut levels = Vec::with_capacity(MAX_AUDIO_LEVEL_ENTRIES);
        let n = engine.poll_audio_levels(120, &mut levels);
        assert_eq!(n, 1);
        let mut expected = LevelTracker::new();
        expected.record_ext(50, false, 20);
        expected.record_ext(50, false, 40);
        let expected_out = expected.flush(100).unwrap();
        assert!(
            (levels[0].level - expected_out.level).abs() < 1e-6,
            "got {} expected {}",
            levels[0].level,
            expected_out.level
        );
        assert_eq!(levels[0].is_speaking, expected_out.is_speaking);
        assert!(!levels[0].is_speaking);
    }

    #[test]
    fn rebind_queues_zero_for_old_participant_and_reset_rebuffer_silences() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        engine.configure_tx(TxConfig {
            ssrc: 0x1111,
            publish: true,
            ..TxConfig::default()
        });
        engine.set_audio_level_interval_ms(100);
        let opus = [0x68, 1, 2, 3];
        let mut levels = Vec::with_capacity(MAX_AUDIO_LEVEL_ENTRIES);

        let pkt1 = build_rtp_with_audio_level(111, 1, FRAME_TS as u32, 0x2222, 1, true, 5, &opus);
        engine.ingest_rtp(
            &pkt1,
            RxMeta {
                receiver_id: 1,
                participant_id: 2,
                track_id: 7,
                generation: 1,
                is_rtx: false,
                is_red: false,
                session_key: "sess-rebind",
            },
            1,
            false,
            None,
            20,
            20,
            None,
            |_| false,
        );
        let loud = [0.5f32; FRAME_SAMPLES];
        engine.encode_frame(&loud, false, None, 100, |_| true);
        let n = engine.poll_audio_levels(100, &mut levels);
        assert_eq!(n, 2);

        // Rebind same logical session_key + track_id to participant 9.
        let pkt2 =
            build_rtp_with_audio_level(111, 2, 2 * FRAME_TS as u32, 0x2222, 1, true, 6, &opus);
        engine.ingest_rtp(
            &pkt2,
            RxMeta {
                receiver_id: 1,
                participant_id: 9,
                track_id: 7,
                generation: 2,
                is_rtx: false,
                is_red: false,
                session_key: "sess-rebind",
            },
            2,
            false,
            None,
            120,
            120,
            None,
            |_| false,
        );
        let n = engine.poll_audio_levels(200, &mut levels);
        assert!(levels[..n]
            .iter()
            .any(|l| !l.is_local && l.participant_id == 2 && l.level == 0.0 && !l.is_speaking));
        assert!(levels[..n]
            .iter()
            .any(|l| !l.is_local && l.participant_id == 9 && l.level > 0.0));

        // reset_rebuffer forces immediate trailing zeros for active local and remote entries.
        engine.reset_rebuffer();
        let n = engine.poll_audio_levels_with_force(210, true, &mut levels);
        assert_eq!(n, 2);
        assert!(levels[..n].iter().all(|l| l.level == 0.0 && !l.is_speaking));
    }

    #[test]
    fn primary_ts_jump_probation_and_late_run_reanchor() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus_20ms = [0x68u8, 1, 2, 3];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 7,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-ts",
        };
        let mut buf = [0u8; 64];
        let send = |eng: &mut MediaEngine<MockCodec>, seq: u16, ts: u32, now_ms: u64| {
            let mut b = [0u8; 64];
            let n = encode_rtp_into(111, false, seq, ts, 7, &opus_20ms, &mut b).unwrap();
            eng.ingest_rtp(
                &b[..n],
                meta,
                1,
                true,
                Some(20),
                now_ms,
                now_ms,
                None,
                |_| false,
            );
        };

        send(&mut engine, 1, 100_000, 0);
        send(&mut engine, 2, 100_960, 20);
        let mut out = [0.0f32; FRAME_SAMPLES];
        engine.render_frame(40, &mut out, |_| false);
        let last_before = engine.rx_tracks[&7].ts_unwrap.last;

        // Single crafted +10 hour timestamp jump must not poison ts_unwrap or last_played_ts.
        send(
            &mut engine,
            3,
            100_960u32.wrapping_add(10 * 3600 * SAMPLE_RATE),
            60,
        );
        assert_eq!(engine.rx_tracks[&7].ts_unwrap.last, last_before);
        send(&mut engine, 4, 101_920, 80);
        assert_eq!(
            engine.rx_tracks[&7].ts_unwrap.last,
            Some((1u64 << 32) + 101_920)
        );

        // Drain buffer so jitter is empty/starved with last_played_ts >= 100_960.
        for t in (60..=400).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());

        // Benign clock rollback within MAX_TS_JUMP_SAMPLES: first 7 late packets rejected, 8th re-anchors.
        let epoch_before = engine.rx_tracks[&7].source_epoch;
        for i in 0..7u16 {
            send(
                &mut engine,
                5 + i,
                4_000 + u32::from(i) * 960,
                500 + u64::from(i) * 20,
            );
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);

        send(&mut engine, 12, 4_000 + 7 * 960, 640);
        assert!(!engine.rx_tracks[&7].jitter.is_empty());
        assert_ne!(engine.rx_tracks[&7].source_epoch, epoch_before);
        assert_eq!(
            engine.rx_tracks[&7].ts_unwrap.last,
            Some((1u64 << 32) + 4_000 + 7 * 960)
        );

        // Confirmed two-packet huge jump (> MAX_TS_JUMP_SAMPLES) re-anchors on the second packet.
        let epoch_before = engine.rx_tracks[&7].source_epoch;
        let jump_ts = 4_000u32.wrapping_add(10 * 3600 * SAMPLE_RATE);
        let n = encode_rtp_into(111, false, 13, jump_ts, 7, &opus_20ms, &mut buf).unwrap();
        engine.ingest_rtp(&buf[..n], meta, 1, true, Some(20), 660, 660, None, |_| {
            false
        });
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);
        send(&mut engine, 14, jump_ts.wrapping_add(960), 680);
        assert_ne!(engine.rx_tracks[&7].source_epoch, epoch_before);
        assert_eq!(
            engine.rx_tracks[&7].ts_unwrap.last,
            Some((1u64 << 32) + u64::from(jump_ts.wrapping_add(960)))
        );
    }

    #[test]
    fn ssrc_aliasing_rebind_and_collision_never_clobber_live_track() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus = [0x68u8, 1, 2, 3];
        let mut buf = [0u8; 64];

        let meta_a = RxMeta {
            receiver_id: 1,
            participant_id: 10,
            track_id: 1,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-a",
        };
        let n = encode_rtp_into(111, false, 1, 960, 0x1000, &opus, &mut buf).unwrap();
        engine.ingest_rtp(&buf[..n], meta_a, 1, true, Some(20), 0, 0, None, |_| false);

        // Track A moves to SSRC 0x2000; stays stored at key 0x1000 with alias 0x2000 -> 0x1000.
        let meta_a2 = RxMeta {
            generation: 2,
            ..meta_a
        };
        let n = encode_rtp_into(111, false, 2, 1920, 0x2000, &opus, &mut buf).unwrap();
        engine.ingest_rtp(&buf[..n], meta_a2, 2, true, Some(20), 20, 20, None, |_| {
            false
        });
        assert_eq!(engine.rx_tracks[&0x1000].primary_ssrc, 0x2000);
        assert_eq!(engine.ssrc_alias.get(&0x2000), Some(&0x1000));

        // Track B arrives on SSRC 0x1000; must allocate a free key and NOT clobber Track A.
        let meta_b = RxMeta {
            receiver_id: 2,
            participant_id: 20,
            track_id: 2,
            generation: 2,
            is_rtx: false,
            is_red: false,
            session_key: "sess-b",
        };
        let n = encode_rtp_into(111, false, 1, 960, 0x1000, &opus, &mut buf).unwrap();
        engine.ingest_rtp(&buf[..n], meta_b, 2, true, Some(20), 40, 40, None, |_| {
            false
        });
        assert_eq!(engine.rx_tracks.len(), 2);
        assert_eq!(engine.rx_tracks[&0x1000].session_key, "sess-a");
        let key_b = *engine.ssrc_alias.get(&0x1000).expect("B aliased");
        assert_ne!(key_b, 0x1000);
        assert_eq!(engine.rx_tracks[&key_b].session_key, "sess-b");
        assert_eq!(engine.rx_tracks[&key_b].primary_ssrc, 0x1000);

        // RTX fallback colliding with 0x1000 also allocates a free key instead of clobbering A.
        let mut rtx = [0u8; 64];
        let n = pack_rtx_into(112, false, 1, 960, 0x1001, 1, &opus, &mut rtx).unwrap();
        let meta_c_rtx = RxMeta {
            receiver_id: 3,
            participant_id: 30,
            track_id: 3,
            generation: 2,
            is_rtx: true,
            is_red: false,
            session_key: "sess-c",
        };
        engine.ingest_rtp(
            &rtx[..n],
            meta_c_rtx,
            2,
            true,
            Some(20),
            60,
            60,
            Some(0x1000),
            |_| false,
        );
        assert_eq!(engine.rx_tracks.len(), 3);
        assert_eq!(engine.rx_tracks[&0x1000].session_key, "sess-a");

        // Track A returning to SSRC 0x1000 matches by session_key and prunes stale alias 0x2000 -> 0x1000.
        let meta_a3 = RxMeta {
            generation: 3,
            ..meta_a
        };
        let n = encode_rtp_into(111, false, 3, 2880, 0x1000, &opus, &mut buf).unwrap();
        engine.ingest_rtp(&buf[..n], meta_a3, 3, true, Some(20), 80, 80, None, |_| {
            false
        });
        assert_eq!(engine.rx_tracks[&0x1000].primary_ssrc, 0x1000);
        assert_eq!(engine.ssrc_alias.get(&0x2000), None);
        assert_eq!(engine.ssrc_alias.get(&0x1000), None);
    }

    #[test]
    fn late_or_duplicate_non20ms_packet_does_not_promote_var_jitter() {
        let mut tr = RxTrack::new(1, 2, 3, 1, 0);
        let opus_20ms = [0x68u8, 1, 2, 3];
        let opus_40ms = [0x70u8, 1, 2, 3];
        assert!(
            tr.push_frame(1, 960, &opus_20ms, FRAME_SAMPLES, 0, RxFrameKind::Primary)
                .0
        );
        assert!(
            tr.push_frame(2, 1920, &opus_20ms, FRAME_SAMPLES, 20, RxFrameKind::Primary)
                .0
        );
        assert!(matches!(tr.jitter.pop(40), Playout::Frame(_)));

        // Late 40ms packet (already played timestamp) must not promote.
        let (kept, _) = tr.push_frame(0, 0, &opus_40ms, 1920, 40, RxFrameKind::Primary);
        assert!(!kept);
        assert!(tr.var_jitter.is_none());

        // Duplicate 40ms packet (timestamp already buffered) must not promote.
        let (kept, _) = tr.push_frame(2, 1920, &opus_40ms, 1920, 40, RxFrameKind::Primary);
        assert!(!kept);
        assert!(tr.var_jitter.is_none());
    }

    #[test]
    fn stall_recovery_backlog_burst_does_not_reanchor() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus_20ms = [0x68u8, 1, 2, 3];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 7,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-stall",
        };
        let send = |eng: &mut MediaEngine<MockCodec>, seq: u16, ts: u32, now_ms: u64| {
            let mut b = [0u8; 64];
            let n = encode_rtp_into(111, false, seq, ts, 7, &opus_20ms, &mut b).unwrap();
            eng.ingest_rtp(
                &b[..n],
                meta,
                1,
                true,
                Some(20),
                now_ms,
                now_ms,
                None,
                |_| false,
            );
        };

        // Prime and play two frames.
        send(&mut engine, 1, 100_000, 0);
        send(&mut engine, 2, 100_960, 20);
        let mut out = [0.0f32; FRAME_SAMPLES];
        for t in (40..=60).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }

        // Stall past max_plc_frames (8) so concealment pins last_played_ts ahead and buffer empties.
        for t in (80..=280).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        let last_played = engine.rx_tracks[&7].jitter.last_played_ts().unwrap();
        let epoch_before = engine.rx_tracks[&7].source_epoch;

        // Arriving 8-packet stall recovery burst right behind last_played_ts must NOT re-anchor.
        let burst_start = (last_played as u32).wrapping_sub(7 * FRAME_TS as u32);
        for i in 0..8u16 {
            send(
                &mut engine,
                3 + i,
                burst_start.wrapping_add(u32::from(i) * FRAME_TS as u32),
                300,
            );
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);
        assert_eq!(engine.rx_tracks[&7].ts_unwrap.last, Some(last_played));

        // Genuine backward clock rollback strictly behind the concealment window still re-anchors.
        let rollback_start = 4_000u32;
        for i in 0..7u16 {
            send(
                &mut engine,
                11 + i,
                rollback_start + u32::from(i) * FRAME_TS as u32,
                320 + u64::from(i) * 20,
            );
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);

        send(&mut engine, 18, rollback_start + 7 * FRAME_TS as u32, 460);
        assert!(!engine.rx_tracks[&7].jitter.is_empty());
        assert_ne!(engine.rx_tracks[&7].source_epoch, epoch_before);
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn ordered_stall_recovery_backlog_burst_does_not_reanchor() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus_20ms = [0x68u8, 1, 2, 3];
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 7,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-ordered-stall",
        };
        let send = |eng: &mut MediaEngine<MockCodec>, seq: u16, ts: u32, now_ms: u64| {
            let mut b = [0u8; 64];
            let n = encode_rtp_into(111, false, seq, ts, 7, &opus_20ms, &mut b).unwrap();
            eng.ingest_rtp(
                &b[..n],
                meta,
                1,
                false,
                Some(20),
                now_ms,
                now_ms,
                None,
                |_| false,
            );
        };

        // Prime an ordered (catch-up) 20 ms stream and play out the initial frames.
        // Set min/start delay 60 ms: send 4 frames so playback starts promptly.
        for i in 0..4u16 {
            send(
                &mut engine,
                1 + i,
                100_000 + u32::from(i) * FRAME_TS as u32,
                u64::from(i) * 20,
            );
        }
        let mut out = [0.0f32; FRAME_SAMPLES];
        for t in (60..=120).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&7].jitter.is_ordered());
        assert!(engine.rx_tracks[&7].jitter.is_empty());

        // Stall for 1000 ms (50 render ticks) so `held` hits 40 and pins `last_played_ts`
        // 39 frames ahead of the first delayed slot.
        for t in (140..=1120).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        let last_played = engine.rx_tracks[&7].jitter.last_played_ts().unwrap();
        let epoch_before = engine.rx_tracks[&7].source_epoch;
        let late_before = engine.rx_tracks[&7].jitter.stats.late;

        // Deliver the 40-packet recovered burst spanning [last_played - 39*FRAME_TS, last_played].
        let burst_start = (last_played as u32).wrapping_sub(39 * FRAME_TS as u32);
        for i in 0..40u16 {
            send(
                &mut engine,
                5 + i,
                burst_start.wrapping_add(u32::from(i) * FRAME_TS as u32),
                1140,
            );
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);
        assert_eq!(engine.rx_tracks[&7].ts_unwrap.last, Some(last_played));
        assert!(
            engine.rx_tracks[&7].jitter.stats.late >= late_before + 40,
            "expected at least 40 late drops, got before={late_before} after={}",
            engine.rx_tracks[&7].jitter.stats.late
        );

        // Next post-stall packet is accepted cleanly without bumping the epoch.
        send(
            &mut engine,
            45,
            (last_played as u32).wrapping_add(FRAME_TS as u32),
            1160,
        );
        assert!(!engine.rx_tracks[&7].jitter.is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);

        // Drain past hold again, then verify a genuine backward rollback well behind
        // max_hold_ms (> 40 frames behind last_played_ts) still re-anchors.
        for t in (1180..=2200).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        let rollback_start = 4_000u32;
        for i in 0..7u16 {
            send(
                &mut engine,
                46 + i,
                rollback_start + u32::from(i) * FRAME_TS as u32,
                2220 + u64::from(i) * 20,
            );
        }
        assert!(engine.rx_tracks[&7].jitter.is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);

        send(&mut engine, 53, rollback_start + 7 * FRAME_TS as u32, 2360);
        assert!(!engine.rx_tracks[&7].jitter.is_empty());
        assert_ne!(engine.rx_tracks[&7].source_epoch, epoch_before);
    }

    #[test]
    fn ordered_var_jitter_stall_recovery_does_not_reanchor() {
        let mut engine = MediaEngine::new(MockCodec::new(), TxConfig::default());
        let opus_40ms = [0x70u8, 1, 2, 3];
        let step_ts = 2 * FRAME_TS as u32;
        let meta = RxMeta {
            receiver_id: 1,
            participant_id: 2,
            track_id: 7,
            generation: 1,
            is_rtx: false,
            is_red: false,
            session_key: "sess-ordered-vj-stall",
        };
        let send = |eng: &mut MediaEngine<MockCodec>, seq: u16, ts: u32, now_ms: u64| {
            let mut b = [0u8; 64];
            let n = encode_rtp_into(111, false, seq, ts, 7, &opus_40ms, &mut b).unwrap();
            eng.ingest_rtp(
                &b[..n],
                meta,
                1,
                false,
                Some(40),
                now_ms,
                now_ms,
                None,
                |_| false,
            );
        };

        // Prime an ordered 40 ms stream (activates VarJitter) and play out the initial frames.
        for i in 0..3u16 {
            send(
                &mut engine,
                1 + i,
                100_000 + u32::from(i) * step_ts,
                u64::from(i) * 40,
            );
        }
        assert!(engine.rx_tracks[&7].var_jitter.is_some());
        let mut out = [0.0f32; FRAME_SAMPLES];
        for t in (60..=200).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        assert!(engine.rx_tracks[&7]
            .var_jitter
            .as_ref()
            .unwrap()
            .buf
            .is_empty());

        // Stall 1000 ms (50 render ticks) so held hits VAR_JITTER_MAX_HOLD_FRAMES (40)
        // and pins last_played_ts ahead.
        for t in (220..=1200).step_by(20) {
            engine.render_frame(t, &mut out, |_| false);
        }
        let last_played = engine.rx_tracks[&7]
            .var_jitter
            .as_ref()
            .unwrap()
            .last_played_ts
            .unwrap();
        let epoch_before = engine.rx_tracks[&7].source_epoch;

        // Deliver a delayed 40 ms recovery burst covering the held window (20 packets = 800 ms,
        // starting 38 frames behind last_played_ts). Must NOT re-anchor.
        let burst_start = (last_played as u32).wrapping_sub(38 * FRAME_TS as u32);
        for i in 0..20u16 {
            send(
                &mut engine,
                4 + i,
                burst_start.wrapping_add(u32::from(i) * step_ts),
                1220,
            );
        }
        assert!(engine.rx_tracks[&7]
            .var_jitter
            .as_ref()
            .unwrap()
            .buf
            .is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);
        assert_eq!(engine.rx_tracks[&7].ts_unwrap.last, Some(last_played));

        // Genuine backward rollback well behind the 40-frame hold window still re-anchors.
        let rollback_start = 4_000u32;
        for i in 0..7u16 {
            send(
                &mut engine,
                24 + i,
                rollback_start + u32::from(i) * step_ts,
                1240 + u64::from(i) * 40,
            );
        }
        assert!(engine.rx_tracks[&7]
            .var_jitter
            .as_ref()
            .unwrap()
            .buf
            .is_empty());
        assert_eq!(engine.rx_tracks[&7].source_epoch, epoch_before);

        send(&mut engine, 31, rollback_start + 7 * step_ts, 1520);
        assert!(
            !engine.rx_tracks[&7]
                .var_jitter
                .as_ref()
                .unwrap()
                .buf
                .is_empty()
                || !engine.rx_tracks[&7]
                    .var_jitter
                    .as_ref()
                    .unwrap()
                    .pending_pcm
                    .is_empty()
        );
        assert_ne!(engine.rx_tracks[&7].source_epoch, epoch_before);
    }

    #[test]
    fn external_encoded_opus_tx_and_fallback_roundtrip() {
        let mut tx = MediaEngine::new(
            NoopCodec,
            TxConfig {
                ssrc: 0x1111,
                rtx_ssrc: 0x1112,
                payload_type: 111,
                rtx_pt: 112,
                red_pt: 63,
                red: true,
                rtx: true,
                publish: true,
                dtx: false,
                initial_seq: 10,
                initial_ts: 9_600,
                ..TxConfig::default()
            },
        );
        assert_eq!(tx.packetizer_ssrc(), 0x1111);

        let adv = tx.rate_advice(true, 0);
        assert!(adv.opus_bitrate_bps > 0);

        let mut sent = Vec::new();
        let f1 = [0xfc, 0x10, 0x22, 0x33];
        let (ok1, red1, pri_len1) =
            tx.push_encoded_opus_ext(&f1, 0, Some(1200), 960, false, 0, |p| {
                sent.push(p.to_vec());
                true
            });
        assert!(ok1 && !red1 && pri_len1 == 12 + f1.len());
        assert_eq!(tx.last_primary_rtp(pri_len1), sent[0].as_slice());

        // Second frame with RED depth 1 wraps f1 inside RED; fallback adjusts counters cleanly.
        let f2 = [0xfc, 0x11, 0x22, 0x33];
        let (ok2, red2, pri_len2) =
            tx.push_encoded_opus_ext(&f2, 1, Some(1200), 960, false, 20, |p| {
                sent.push(p.to_vec());
                true
            });
        assert!(ok2 && red2);
        assert_eq!(sent[1][1] & 0x7f, 63);
        let packets_before = tx.tx_packets;
        let red_before = tx.tx_red_sent;
        tx.undo_last_tx_for_fallback(sent[1].len(), pri_len2, false);
        assert_eq!(tx.tx_packets, packets_before);
        assert_eq!(tx.tx_red_sent, red_before - 1);

        // Pausing and skipping advances RTP timestamp and clears RED history.
        tx.pause_tx_clock();
        tx.skip_tx_samples(1920);
        let f3 = [0xfc, 0x12, 0x22, 0x33];
        let (ok3, red3, _) = tx.push_encoded_opus_ext(&f3, 1, Some(1200), 960, false, 60, |p| {
            sent.push(p.to_vec());
            true
        });
        assert!(ok3 && !red3);
        let ts3 = u32::from_be_bytes([sent[2][4], sent[2][5], sent[2][6], sent[2][7]]);
        assert_eq!(ts3, 9_600 + 960 + 960 + 1920);
        assert_ne!(sent[2][1] & 0x80, 0);

        // Invalid (empty) Opus frame advances RTP timestamp by duration_samples (1920), not fixed 960.
        let (ok_empty, _, _) =
            tx.push_encoded_opus_ext(&[], 0, Some(1200), 1920, false, 100, |p| {
                sent.push(p.to_vec());
                true
            });
        assert!(!ok_empty);
        let (ok4, _, _) = tx.push_encoded_opus_ext(&f3, 0, Some(1200), 960, false, 140, |p| {
            sent.push(p.to_vec());
            true
        });
        assert!(ok4);
        let ts4 = u32::from_be_bytes([sent[3][4], sent[3][5], sent[3][6], sent[3][7]]);
        assert_eq!(ts4, ts3 + 960 + 1920);
    }
}
