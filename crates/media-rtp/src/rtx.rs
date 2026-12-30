//! RFC 4588 retransmission (RTX) and RFC 2198 redundant audio (RED) helpers,
//! plus bounded `RtxHistory` and rate-limited `NackTracker` for unreliable transports.
//!
//! `#![no_std]` + `alloc`, zero-allocation hot path, Miri-clean.

use crate::rtp::{RawRtp, RtpPacket, RTP_FIXED_HEADER_LEN, RTP_VERSION};
use alloc::vec::Vec;

/// Maximum number of primary RTP frames retained for RFC 4588 retransmission.
pub const RTX_HISTORY_CAP: usize = 64;

/// Maximum 14-bit RFC 2198 timestamp offset (exclusive upper bound).
pub const RED_MAX_TS_OFFSET: u32 = 16_384;

/// Maximum 10-bit RFC 2198 redundant block payload length (inclusive upper bound).
pub const RED_MAX_BLOCK_LEN: usize = 1_023;

/// Maximum redundant blocks accepted before the final primary block in [`unpack_red`].
pub const RED_MAX_REDUNDANT_BLOCKS: usize = 3;

/// Maximum number of missing sequence numbers tracked by [`NackTracker`].
pub const NACK_WINDOW_CAP: usize = 64;

/// Maximum missing sequence numbers emitted in a single NACK call.
pub const NACK_MAX_BATCH: usize = 16;

/// Adaptive RFC 2198 RED depth controller (`0..=3` redundant prior frames).
///
/// Starts at `0` (plain primary Opus on clean links), escalates immediately on
/// NACK or RTCP Receiver Report `fraction_lost`, and holds each depth tier
/// independently so a single isolated loss never pins burst depth indefinitely.
/// `#![no_std]`, zero allocations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdaptiveRed {
    /// Independent expiry timestamps (`now_ms`) for tiers 1, 2, and 3.
    tier_until_ms: [u64; Self::MAX_DEPTH as usize],
    nacks_in_window: u8,
    window_start_ms: u64,
}

impl AdaptiveRed {
    pub const MAX_DEPTH: u8 = 3;
    pub const BURST_WINDOW_MS: u64 = 1_000;
    /// How long one loss counts as recent.
    pub const HOLD_MS: u64 = 6_000;
    /// Shorter hold window for burst depths 2 and 3 so redundancy drops promptly after bursts.
    pub const BURST_HOLD_MS: u64 = 4_000;
    /// RFC 3550 `fraction_lost` threshold (`13/256 ≈ 5.1%`) that escalates directly to depth 2.
    pub const MED_LOSS_FRAC: u8 = 13;
    /// RFC 3550 `fraction_lost` threshold (`26/256 ≈ 10.2%`) that escalates directly to depth 3.
    pub const HIGH_LOSS_FRAC: u8 = 26;

    pub const fn new() -> Self {
        Self {
            tier_until_ms: [0; Self::MAX_DEPTH as usize],
            nacks_in_window: 0,
            window_start_ms: 0,
        }
    }

    fn raise_to(&mut self, target: u8, now_ms: u64) {
        let clamped = target.min(Self::MAX_DEPTH);
        for d in 1..=clamped {
            let hold = if d == 1 {
                Self::HOLD_MS
            } else {
                Self::BURST_HOLD_MS
            };
            let until = now_ms.saturating_add(hold);
            let slot = &mut self.tier_until_ms[(d - 1) as usize];
            if until > *slot {
                *slot = until;
            }
        }
    }

    fn expire(&mut self, now_ms: u64) {
        for slot in &mut self.tier_until_ms {
            if *slot != 0 && now_ms >= *slot {
                *slot = 0;
            }
        }
    }

    pub fn on_nack(&mut self, lost_count: usize, now_ms: u64) {
        if lost_count == 0 {
            return;
        }
        self.expire(now_ms);
        if self.nacks_in_window == 0
            || now_ms.saturating_sub(self.window_start_ms) > Self::BURST_WINDOW_MS
        {
            self.window_start_ms = now_ms;
            self.nacks_in_window = 1;
        } else {
            self.nacks_in_window = self.nacks_in_window.saturating_add(1);
        }
        let target = if lost_count >= 3 || self.nacks_in_window >= 4 {
            Self::MAX_DEPTH
        } else if lost_count >= 2 || self.nacks_in_window >= 2 {
            2
        } else {
            1
        };
        self.raise_to(target, now_ms);
    }

    pub fn on_receiver_report(&mut self, fraction_lost: u8, now_ms: u64) {
        if fraction_lost == 0 {
            return;
        }
        self.expire(now_ms);
        let target = if fraction_lost >= Self::HIGH_LOSS_FRAC {
            Self::MAX_DEPTH
        } else if fraction_lost >= Self::MED_LOSS_FRAC {
            2
        } else {
            1
        };
        self.raise_to(target, now_ms);
    }

    /// RED depth for this frame, preserving the existing single-argument API.
    pub fn depth(&mut self, now_ms: u64) -> u8 {
        self.depth_with_base(0, false, now_ms)
    }

    /// RED depth for this frame, at least `base`. When a retransmission would miss its playout deadline
    /// (`rtx_too_late`), recent loss raises the depth to 2, since RED is then the only repair.
    pub fn depth_with_base(&mut self, base: u8, rtx_too_late: bool, now_ms: u64) -> u8 {
        self.expire(now_ms);
        let mut d = base.min(Self::MAX_DEPTH);
        if rtx_too_late && self.tier_until_ms[0] > now_ms {
            d = d.max(2);
        }
        for (i, &until) in self.tier_until_ms.iter().enumerate() {
            if until > now_ms {
                d = d.max((i + 1) as u8);
            }
        }
        d
    }

    pub fn reset(&mut self) {
        *self = Self::new();
    }
}

/// One parsed RFC 2198 block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedBlock<'a> {
    pub payload_type: u8,
    /// 14-bit RTP timestamp offset behind the packet header timestamp (`0` for primary).
    pub ts_offset: u16,
    pub payload: &'a [u8],
}

/// Copyable fixed RTP header fields returned by [`unwrap_rtx`] and [`unpack_red`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtpFixedHeader {
    pub marker: bool,
    pub payload_type: u8,
    pub sequence: u16,
    pub timestamp: u32,
    pub ssrc: u32,
}

impl From<RawRtp<'_>> for RtpFixedHeader {
    fn from(raw: RawRtp<'_>) -> Self {
        Self {
            marker: raw.marker,
            payload_type: raw.payload_type,
            sequence: raw.sequence,
            timestamp: raw.timestamp,
            ssrc: raw.ssrc,
        }
    }
}

/// Result of parsing an RFC 2198 RED packet via [`unpack_red`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedBlocks<'a> {
    pub header: RtpFixedHeader,
    /// Most recent redundant block (`n-1`), if present.
    pub redundant: Option<RedBlock<'a>>,
    /// All parsed redundant blocks ordered oldest-first (`n-count .. n-1`).
    pub redundant_blocks: [Option<RedBlock<'a>>; RED_MAX_REDUNDANT_BLOCKS],
    /// Number of valid entries at the front of `redundant_blocks`.
    pub redundant_count: usize,
    /// Primary block (`n`).
    pub primary: RedBlock<'a>,
}

impl<'a> RedBlocks<'a> {
    /// Yields `(seq_back_offset, block)` ordered oldest-first:
    /// e.g. for 2 redundant blocks, yields `(2, n-2)` then `(1, n-1)`.
    pub fn redundant_blocks(&self) -> impl Iterator<Item = (u16, RedBlock<'a>)> + '_ {
        let count = self.redundant_count;
        self.redundant_blocks[..count]
            .iter()
            .enumerate()
            .filter_map(move |(i, b)| b.map(|blk| ((count - i) as u16, blk)))
    }
}

/// Serialize an RFC 4588 RTX packet (`[12B RTP header][2B BE OSN][orig_payload]`) into `out`.
///
/// Returns `None` if `rtx_pt > 127`, `payload` is empty, or `out` is too small.
#[allow(clippy::too_many_arguments)]
pub fn pack_rtx_into(
    rtx_pt: u8,
    marker: bool,
    rtx_seq: u16,
    ts: u32,
    rtx_ssrc: u32,
    orig_seq: u16,
    payload: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    if rtx_pt > 127 || payload.is_empty() {
        return None;
    }
    let total = RTP_FIXED_HEADER_LEN
        .checked_add(2)?
        .checked_add(payload.len())?;
    if out.len() < total {
        return None;
    }
    out[0] = RTP_VERSION << 6;
    out[1] = (u8::from(marker) << 7) | rtx_pt;
    out[2..4].copy_from_slice(&rtx_seq.to_be_bytes());
    out[4..8].copy_from_slice(&ts.to_be_bytes());
    out[8..12].copy_from_slice(&rtx_ssrc.to_be_bytes());
    out[12..14].copy_from_slice(&orig_seq.to_be_bytes());
    out[14..total].copy_from_slice(payload);
    Some(total)
}

/// Parse an RFC 4588 RTX packet into `(fixed_rtp_header, original_seq_num, original_payload)`.
///
/// Uses [`RtpPacket::parse_raw`] so CSRCs, RFC 8285 extensions, and RTP padding are validated
/// without heap allocations. Requires `payload.len() >= 2` (for the 16-bit big-endian OSN).
pub fn unwrap_rtx(pkt: &[u8]) -> Option<(RtpFixedHeader, u16, &[u8])> {
    let parsed = RtpPacket::parse_raw(pkt).ok()?;
    let (osn, payload) = parsed.payload.split_first_chunk::<2>()?;
    Some((
        RtpFixedHeader::from(parsed),
        u16::from_be_bytes(*osn),
        payload,
    ))
}

/// Serialize an RFC 2198 RED packet carrying up to `RED_MAX_REDUNDANT_BLOCKS`
/// consecutive redundant frames ordered oldest-first (`(ts_{n-k}, p_{n-k}), ..., (ts_{n-1}, p_{n-1})`)
/// followed by primary `curr`.
///
/// If an older prefix violates the 14-bit timestamp offset (`< 16384`), 10-bit length
/// (`1..=1023`), or `out.len()`, the oldest offending prefix is dropped so newer
/// consecutive redundant frames are still preserved.
#[allow(clippy::too_many_arguments)]
pub fn pack_red_multi_into(
    red_pt: u8,
    primary_pt: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
    prev: &[(u32, &[u8])],
    curr: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    if red_pt > 0x7f || primary_pt > 0x7f || curr.is_empty() {
        return None;
    }
    // Keep at most the most recent RED_MAX_REDUNDANT_BLOCKS consecutive frames.
    let min_start = prev.len().saturating_sub(RED_MAX_REDUNDANT_BLOCKS);
    // Walk backward from newest to oldest and drop any frame (plus everything older)
    // that violates RFC 2198 bounds or strictly decreasing timestamp offsets so
    // unpack_red never rejects the emitted packet.
    let mut start = prev.len();
    let mut next_offset = 0u32;
    for i in (min_start..prev.len()).rev() {
        let (pts, payload) = prev[i];
        let offset = ts.wrapping_sub(pts);
        if payload.is_empty()
            || payload.len() > RED_MAX_BLOCK_LEN
            || offset == 0
            || offset >= RED_MAX_TS_OFFSET
            || offset <= next_offset
        {
            break;
        }
        start = i;
        next_offset = offset;
    }
    let mut chosen = &prev[start..];
    let total = loop {
        let red_hdr_len = 4 * chosen.len() + 1;
        let red_data_len: usize = chosen.iter().map(|(_, p)| p.len()).sum();
        let needed = RTP_FIXED_HEADER_LEN
            .checked_add(red_hdr_len)
            .and_then(|v| v.checked_add(red_data_len))
            .and_then(|v| v.checked_add(curr.len()));
        match needed {
            Some(n) if n <= out.len() => break n,
            _ if !chosen.is_empty() => chosen = &chosen[1..],
            _ => return None,
        }
    };

    out[0] = RTP_VERSION << 6;
    out[1] = (u8::from(marker) << 7) | red_pt;
    out[2..4].copy_from_slice(&seq.to_be_bytes());
    out[4..8].copy_from_slice(&ts.to_be_bytes());
    out[8..12].copy_from_slice(&ssrc.to_be_bytes());

    let mut pos = RTP_FIXED_HEADER_LEN;
    for &(pts, payload) in chosen {
        let offset = ts.wrapping_sub(pts);
        let len = payload.len();
        out[pos] = 0x80 | primary_pt;
        out[pos + 1] = (offset >> 6) as u8;
        out[pos + 2] = (((offset & 0x3f) as u8) << 2) | ((len >> 8) as u8 & 0x03);
        out[pos + 3] = (len & 0xff) as u8;
        pos += 4;
    }
    out[pos] = primary_pt;
    pos += 1;
    for &(_, payload) in chosen {
        let end = pos + payload.len();
        out[pos..end].copy_from_slice(payload);
        pos = end;
    }
    out[pos..total].copy_from_slice(curr);
    Some(total)
}

/// Parse an RFC 2198 RED packet supporting 0..=3 redundant blocks.
///
/// Returns all redundant blocks ordered oldest-first in `redundant_blocks[..redundant_count]`,
/// and also populates `redundant` with the most recent redundant block (`n-1`).
/// Rejects truncated packets, >3 redundant blocks, or empty block payloads.
pub fn unpack_red(pkt: &[u8]) -> Option<RedBlocks<'_>> {
    let parsed = RtpPacket::parse_raw(pkt).ok()?;
    let body = parsed.payload;

    let mut hdrs = [(0u8, 0u16, 0usize); RED_MAX_REDUNDANT_BLOCKS];
    let mut red_count = 0usize;
    let mut hdr_pos = 0usize;
    let primary_pt;

    loop {
        let b0 = *body.get(hdr_pos)?;
        if b0 & 0x80 == 0 {
            primary_pt = b0 & 0x7f;
            hdr_pos += 1;
            break;
        }
        if red_count >= RED_MAX_REDUNDANT_BLOCKS {
            return None;
        }
        let &[_, b1, b2, b3] = body.get(hdr_pos..)?.first_chunk()?;
        let pt = b0 & 0x7f;
        let ts_offset = ((b1 as u16) << 6) | ((b2 as u16) >> 2);
        let block_len = (((b2 as usize) & 0x03) << 8) | (b3 as usize);
        if block_len == 0 || ts_offset == 0 || (red_count > 0 && ts_offset >= hdrs[red_count - 1].1)
        {
            return None;
        }
        hdrs[red_count] = (pt, ts_offset, block_len);
        red_count += 1;
        hdr_pos += 4;
    }

    let mut data_pos = hdr_pos;
    let mut redundant = None;
    let mut redundant_blocks = [None; RED_MAX_REDUNDANT_BLOCKS];
    for (i, &(pt, ts_offset, block_len)) in hdrs[..red_count].iter().enumerate() {
        let end = data_pos.checked_add(block_len)?;
        if end > body.len() {
            return None;
        }
        let blk = RedBlock {
            payload_type: pt,
            ts_offset,
            payload: &body[data_pos..end],
        };
        redundant_blocks[i] = Some(blk);
        redundant = Some(blk);
        data_pos = end;
    }

    let primary_payload = &body[data_pos..];
    if primary_payload.is_empty() {
        return None;
    }

    Some(RedBlocks {
        header: RtpFixedHeader::from(parsed),
        redundant,
        redundant_blocks,
        redundant_count: red_count,
        primary: RedBlock {
            payload_type: primary_pt,
            ts_offset: 0,
            payload: primary_payload,
        },
    })
}

/// Borrowed frame view returned by [`RtxHistory::get`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtxFrame<'a> {
    pub seq: u16,
    pub timestamp: u32,
    pub marker: bool,
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Default)]
struct RtxSlot {
    valid: bool,
    nacked: bool,
    last_rtx_ms: Option<u64>,
    seq: u16,
    timestamp: u32,
    marker: bool,
    payload: Vec<u8>,
}

/// Bounded 64-slot ring buffer storing plain primary Opus payloads for RFC 4588 RTX.
///
/// Reuses slot buffers in place so the steady-state hot path performs zero heap allocations.
#[derive(Debug, Clone)]
pub struct RtxHistory {
    slots: [RtxSlot; RTX_HISTORY_CAP],
}

impl Default for RtxHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl RtxHistory {
    pub fn new() -> Self {
        Self::with_payload_capacity(0)
    }

    pub fn with_payload_capacity(bytes: usize) -> Self {
        Self {
            slots: core::array::from_fn(|_| RtxSlot {
                payload: Vec::with_capacity(bytes),
                ..Default::default()
            }),
        }
    }

    /// Record a plain primary media frame at `seq`. Never pass RED-wrapped frames.
    pub fn push(&mut self, seq: u16, timestamp: u32, marker: bool, payload: &[u8]) {
        let slot = &mut self.slots[(seq as usize) % RTX_HISTORY_CAP];
        slot.valid = true;
        slot.nacked = false;
        slot.last_rtx_ms = None;
        slot.seq = seq;
        slot.timestamp = timestamp;
        slot.marker = marker;
        slot.payload.clear();
        slot.payload.extend_from_slice(payload);
    }

    /// Mark a retained sequence as NACKed, returning `true` only on the first NACK
    /// for this sequence so repeated or multi-subscriber NACKs do not inflate RED.
    pub fn mark_nacked(&mut self, seq: u16) -> bool {
        let slot = &mut self.slots[(seq as usize) % RTX_HISTORY_CAP];
        if slot.valid && slot.seq == seq && !slot.nacked {
            slot.nacked = true;
            true
        } else {
            false
        }
    }

    /// Look up a previously sent primary frame by sequence number.
    pub fn get(&self, seq: u16) -> Option<RtxFrame<'_>> {
        let slot = &self.slots[(seq as usize) % RTX_HISTORY_CAP];
        if slot.valid && slot.seq == seq {
            Some(RtxFrame {
                seq: slot.seq,
                timestamp: slot.timestamp,
                marker: slot.marker,
                payload: &slot.payload,
            })
        } else {
            None
        }
    }

    /// Look up a previously sent primary frame for RTX retransmission, refusing
    /// repeats within `cooldown_ms` so inbound NACK floods cannot amplify uplink traffic.
    pub fn get_for_rtx(&mut self, seq: u16, now_ms: u64, cooldown_ms: u64) -> Option<RtxFrame<'_>> {
        let slot = &mut self.slots[(seq as usize) % RTX_HISTORY_CAP];
        if !slot.valid || slot.seq != seq {
            return None;
        }
        if slot
            .last_rtx_ms
            .is_some_and(|last| now_ms.saturating_sub(last) < cooldown_ms)
        {
            return None;
        }
        slot.last_rtx_ms = Some(now_ms);
        self.get(seq)
    }

    /// Drop all stored frames (e.g. on primary SSRC change).
    pub fn clear(&mut self) {
        for slot in &mut self.slots {
            slot.valid = false;
            slot.nacked = false;
            slot.last_rtx_ms = None;
            slot.payload.clear();
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct MissingEntry {
    active: bool,
    seq: u16,
    first_seen_ms: u64,
    last_sent_ms: Option<u64>,
    measure_sent_ms: Option<u64>,
    retries: u8,
}

/// Bounded, per-SSRC rate-limited Generic NACK tracker for unreliable RX streams.
///
/// Zero heap allocations: stores up to [`NACK_WINDOW_CAP`] missing entries inline and
/// emits up to [`NACK_MAX_BATCH`] sequence numbers per call.
#[derive(Debug, Clone)]
pub struct NackTracker {
    initialized: bool,
    highest_seq: u16,
    min_interval_ms: u64,
    base_retry_interval_ms: u64,
    retry_interval_ms: u64,
    probe_wait_ms: u64,
    probe_seq: Option<u16>,
    reorder_wait_ms: u64,
    max_retries: u8,
    last_emit_ms: Option<u64>,
    missing: [MissingEntry; NACK_WINDOW_CAP],
}

impl Default for NackTracker {
    fn default() -> Self {
        Self::new(20, 40, 3)
    }
}

impl NackTracker {
    pub fn new(min_interval_ms: u64, retry_interval_ms: u64, max_retries: u8) -> Self {
        let base_retry_interval_ms = retry_interval_ms.max(min_interval_ms);
        Self {
            initialized: false,
            highest_seq: 0,
            min_interval_ms,
            base_retry_interval_ms,
            retry_interval_ms: base_retry_interval_ms,
            probe_wait_ms: 0,
            probe_seq: None,
            reorder_wait_ms: 0,
            max_retries,
            last_emit_ms: None,
            missing: [MissingEntry::default(); NACK_WINDOW_CAP],
        }
    }

    /// Delay the initial NACK for single-packet gaps (`age < 2`) up to `ms` so
    /// minor packet reordering settles without triggering spurious retransmissions.
    /// Multi-packet bursts (`age >= 2`) still fire immediately.
    pub fn with_reorder_wait_ms(mut self, ms: u64) -> Self {
        self.reorder_wait_ms = ms;
        self
    }

    /// Update per-sequence retry spacing (e.g. paced to smoothed RTT).
    pub fn set_retry_interval_ms(&mut self, ms: u64) {
        self.retry_interval_ms = ms.max(self.min_interval_ms);
    }

    /// Hold back retrying one selected single-attempt packet up to `ms` so an RTT sample
    /// can be measured without disabling retries on other missing packets. `0` disables.
    pub fn set_probe_wait_ms(&mut self, ms: u64) {
        self.probe_wait_ms = ms;
        if ms == 0 {
            self.probe_seq = None;
        }
    }

    /// Reset all tracked sequence state.
    pub fn reset(&mut self) {
        self.initialized = false;
        self.highest_seq = 0;
        self.last_emit_ms = None;
        self.probe_seq = None;
        for entry in &mut self.missing {
            *entry = MissingEntry::default();
        }
    }

    /// Invalidate in-flight repair RTT measurements and restore default retry pacing
    /// across a path change while keeping missing-packet recovery state.
    pub fn on_path_changed(&mut self) {
        self.retry_interval_ms = self.base_retry_interval_ms;
        self.last_emit_ms = None;
        self.probe_seq = None;
        for entry in &mut self.missing {
            entry.last_sent_ms = None;
            entry.measure_sent_ms = None;
        }
    }

    /// Highest primary sequence number observed so far, if initialized.
    pub fn highest_seq(&self) -> Option<u16> {
        self.initialized.then_some(self.highest_seq)
    }

    /// Record arrival of a primary media packet sequence number.
    ///
    /// Gaps up to [`NACK_WINDOW_CAP`] are queued as missing; larger jumps re-anchor.
    /// Late arrivals clear their corresponding missing entry.
    pub fn record(&mut self, seq: u16, now_ms: u64) {
        if !self.initialized {
            self.initialized = true;
            self.highest_seq = seq;
            return;
        }
        let diff = seq.wrapping_sub(self.highest_seq) as i16;
        if diff > 0 {
            if diff as usize > NACK_WINDOW_CAP {
                self.probe_seq = None;
                for entry in &mut self.missing {
                    *entry = MissingEntry::default();
                }
            } else {
                for d in 1..diff {
                    let gap_seq = self.highest_seq.wrapping_add(d as u16);
                    self.insert_missing(gap_seq, now_ms);
                }
            }
            self.highest_seq = seq;
            self.evict_old();
        } else if diff < 0 {
            self.mark_received(seq);
        }
    }

    /// Mark a sequence number as received/recovered (e.g. via RTX or RED) without
    /// advancing the primary high-water mark.
    pub fn mark_received(&mut self, seq: u16) {
        let entry = &mut self.missing[seq as usize % NACK_WINDOW_CAP];
        if entry.seq == seq {
            entry.active = false;
            entry.last_sent_ms = None;
            entry.measure_sent_ms = None;
            entry.retries = 0;
        }
        if self.probe_seq == Some(seq) {
            self.probe_seq = None;
        }
    }

    /// Time since the only NACK sent for `seq`, to measure how long a repair really takes.
    /// `None` if it was already cleared, asked for more than once, expired past 1 s,
    /// or the clock stepped back.
    pub fn repair_ms(&self, seq: u16, now_ms: u64) -> Option<u64> {
        let entry = &self.missing[seq as usize % NACK_WINDOW_CAP];
        if entry.seq != seq {
            return None;
        }
        let sent = entry.measure_sent_ms?;
        let elapsed = now_ms.checked_sub(sent)?;
        (elapsed <= 1_000).then_some(elapsed)
    }

    /// Remove active missing entries for which `keep(seq)` returns `false` before
    /// emitting NACKs or consuming retry counts / rate-limit intervals.
    ///
    /// Preserves single-attempt `measure_sent_ms` so late RTX replies past playout
    /// can still reveal the true end-to-end repair RTT.
    pub fn prune_expired(&mut self, mut keep: impl FnMut(u16) -> bool) {
        for entry in &mut self.missing {
            if entry.active && !keep(entry.seq) {
                entry.active = false;
            }
        }
    }

    /// Collect up to [`NACK_MAX_BATCH`] missing sequence numbers eligible for NACKing,
    /// ordered oldest-first for compact PID+BLP wire packing.
    ///
    /// Enforces per-SSRC `min_interval_ms`, single-packet `reorder_wait_ms`, and
    /// per-sequence `retry_interval_ms` / `max_retries`. Returns the count written into `out`.
    pub fn collect_nacks(&mut self, now_ms: u64, out: &mut [u16; NACK_MAX_BATCH]) -> usize {
        let (n, _) = self.collect_nacks_with_fresh(now_ms, out);
        n
    }

    /// Same as [`Self::collect_nacks`], also returning whether at least one emitted
    /// sequence is a first-attempt NACK (`retries == 0` prior to emission).
    pub fn collect_nacks_with_fresh(
        &mut self,
        now_ms: u64,
        out: &mut [u16; NACK_MAX_BATCH],
    ) -> (usize, bool) {
        let (n, oldest_fresh) = self.collect_nacks_with_oldest_fresh(now_ms, out);
        (n, oldest_fresh.is_some())
    }

    /// Same as [`Self::collect_nacks`], also returning the oldest sequence emitted on its
    /// first attempt (`retries == 0` prior to emission).
    pub fn collect_nacks_with_oldest_fresh(
        &mut self,
        now_ms: u64,
        out: &mut [u16; NACK_MAX_BATCH],
    ) -> (usize, Option<u16>) {
        let (take, oldest_fresh) = self.peek_nacks(now_ms, out);
        if take > 0 {
            self.commit_nacks(&out[..take], now_ms);
        }
        (take, oldest_fresh)
    }

    /// Select NACK sequences to emit without mutating tracker state. Pair with
    /// [`Self::commit_nacks`] only after the RTCP packet is actually sent.
    pub fn peek_nacks(&self, now_ms: u64, out: &mut [u16; NACK_MAX_BATCH]) -> (usize, Option<u16>) {
        if self.max_retries == 0 {
            return (0, None);
        }
        if self.last_emit_ms.is_some_and(|last| {
            now_ms >= last && now_ms.saturating_sub(last) < self.min_interval_ms
        }) {
            return (0, None);
        }

        let active_missing = self.missing.iter().filter(|e| e.active).count();
        let mut candidates = [(0usize, 0u16, 0u16); NACK_WINDOW_CAP];
        let mut n_cand = 0usize;
        for (idx, entry) in self.missing.iter().enumerate() {
            if !entry.active {
                continue;
            }
            if entry.retries >= self.max_retries {
                continue;
            }
            let wait_ms = if self.probe_seq == Some(entry.seq) && entry.retries == 1 {
                self.probe_wait_ms.max(self.retry_interval_ms)
            } else {
                self.retry_interval_ms
            };
            if entry
                .last_sent_ms
                .is_some_and(|t| now_ms >= t && now_ms.saturating_sub(t) < wait_ms)
            {
                continue;
            }
            let age = self.highest_seq.wrapping_sub(entry.seq);
            if entry.retries == 0
                && active_missing < 2
                && age < 2
                && now_ms >= entry.first_seen_ms
                && now_ms - entry.first_seen_ms < self.reorder_wait_ms
            {
                continue;
            }
            candidates[n_cand] = (idx, age, entry.seq);
            n_cand += 1;
        }
        if n_cand == 0 {
            return (0, None);
        }
        // Sort oldest-first (largest distance behind highest_seq first = ascending seq order).
        candidates[..n_cand].sort_unstable_by_key(|b| core::cmp::Reverse(b.1));

        let take = n_cand.min(NACK_MAX_BATCH);
        let mut oldest_fresh = None;
        for (i, &(idx, _, seq)) in candidates[..take].iter().enumerate() {
            out[i] = seq;
            if self.missing[idx].retries == 0 && oldest_fresh.is_none() {
                oldest_fresh = Some(seq);
            }
        }
        (take, oldest_fresh)
    }

    /// Record that `seqs` (returned by [`Self::peek_nacks`]) were sent at `now_ms`.
    pub fn commit_nacks(&mut self, seqs: &[u16], now_ms: u64) {
        if seqs.is_empty() {
            return;
        }
        let mut newest_fresh = None;
        for &seq in seqs {
            let idx = seq as usize % NACK_WINDOW_CAP;
            let entry = &mut self.missing[idx];
            if entry.seq != seq || !entry.active {
                continue;
            }
            if entry.retries == 0 {
                newest_fresh = Some(seq);
                entry.measure_sent_ms = Some(now_ms);
            } else {
                entry.measure_sent_ms = None;
                if self.probe_seq == Some(seq) {
                    self.probe_seq = None;
                }
            }
            entry.last_sent_ms = Some(now_ms);
            entry.retries = entry.retries.saturating_add(1);
            if entry.retries >= self.max_retries {
                entry.active = false;
            }
        }
        if self.probe_wait_ms > 0 {
            let probe_expired = self.probe_seq.is_none_or(|ps| {
                let e = &self.missing[ps as usize % NACK_WINDOW_CAP];
                e.seq != ps
                    || e.measure_sent_ms
                        .is_none_or(|s| now_ms.checked_sub(s).is_none_or(|d| d > 1_000))
            });
            if probe_expired {
                self.probe_seq = newest_fresh;
            }
        }
        self.last_emit_ms = Some(now_ms);
    }

    fn insert_missing(&mut self, seq: u16, now_ms: u64) {
        let slot = (seq as usize) % NACK_WINDOW_CAP;
        if self
            .probe_seq
            .is_some_and(|ps| ps as usize % NACK_WINDOW_CAP == slot)
        {
            self.probe_seq = None;
        }
        self.missing[slot] = MissingEntry {
            active: true,
            seq,
            first_seen_ms: now_ms,
            last_sent_ms: None,
            measure_sent_ms: None,
            retries: 0,
        };
    }

    fn evict_old(&mut self) {
        for entry in &mut self.missing {
            if (entry.active || entry.measure_sent_ms.is_some())
                && self.highest_seq.wrapping_sub(entry.seq) as usize > NACK_WINDOW_CAP
            {
                entry.active = false;
                entry.measure_sent_ms = None;
                if self.probe_seq == Some(entry.seq) {
                    self.probe_seq = None;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtp::{build, Extension, RtpHeader};
    use alloc::vec;

    #[test]
    fn rtx_roundtrip_and_wraparound() {
        let mut buf = [0u8; 64];
        let payload = [0xfc, 0x01, 0x02, 0x03];
        let n = pack_rtx_into(97, true, 0, 48_000, 0x2222_3333, 65_535, &payload, &mut buf)
            .expect("pack_rtx_into fits");
        assert_eq!(n, 12 + 2 + payload.len());
        let (hdr, osn, orig) = unwrap_rtx(&buf[..n]).expect("unwrap_rtx ok");
        assert!(hdr.marker);
        assert_eq!(hdr.payload_type, 97);
        assert_eq!(hdr.sequence, 0);
        assert_eq!(hdr.timestamp, 48_000);
        assert_eq!(hdr.ssrc, 0x2222_3333);
        assert_eq!(osn, 65_535);
        assert_eq!(orig, &payload);
    }

    #[test]
    fn unwrap_rtx_handles_csrc_extension_and_padding() {
        let hdr = RtpHeader {
            marker: false,
            payload_type: 97,
            sequence: 42,
            timestamp: 9_600,
            ssrc: 99,
            csrcs: vec![1, 2],
            extensions: vec![Extension {
                id: 1,
                data: vec![0xaa, 0xbb],
            }],
        };
        let mut rtx_payload = vec![0x01, 0x2c]; // OSN = 300
        rtx_payload.extend_from_slice(b"opus!");
        let mut wire = build(&hdr, Some((0xBEDE, &[0x11, 0xaa, 0xbb, 0])), &rtx_payload);
        // Add 3 bytes of valid RTP padding.
        wire[0] |= 0x20;
        wire.extend_from_slice(&[0x00, 0x00, 0x03]);

        let (parsed, osn, orig) = unwrap_rtx(&wire).unwrap();
        assert_eq!(parsed.marker, hdr.marker);
        assert_eq!(parsed.payload_type, hdr.payload_type);
        assert_eq!(parsed.sequence, hdr.sequence);
        assert_eq!(parsed.timestamp, hdr.timestamp);
        assert_eq!(parsed.ssrc, hdr.ssrc);
        assert_eq!(osn, 300);
        assert_eq!(orig, b"opus!");
    }

    #[test]
    fn rtx_rejects_invalid_and_truncated() {
        let mut buf = [0u8; 32];
        assert!(pack_rtx_into(128, false, 1, 0, 1, 1, b"a", &mut buf).is_none());
        assert!(pack_rtx_into(97, false, 1, 0, 1, 1, &[], &mut buf).is_none());
        assert!(pack_rtx_into(97, false, 1, 0, 1, 1, b"abcd", &mut buf[..17]).is_none());

        // Header only (no OSN) or only 1 byte of OSN.
        let mut short = [0u8; 13];
        short[0] = 0x80;
        short[1] = 97;
        assert!(unwrap_rtx(&short[..12]).is_none());
        assert!(unwrap_rtx(&short[..13]).is_none());
        // Exactly 2 bytes (OSN only, empty orig payload) is allowed.
        let mut osn_only = [0u8; 14];
        osn_only[0] = 0x80;
        osn_only[1] = 97;
        osn_only[12..14].copy_from_slice(&7u16.to_be_bytes());
        let (_, osn, orig) = unwrap_rtx(&osn_only).unwrap();
        assert_eq!(osn, 7);
        assert!(orig.is_empty());
        // Bad version.
        osn_only[0] = 0x40;
        assert!(unwrap_rtx(&osn_only).is_none());
    }

    #[test]
    fn red_roundtrip_one_redundant_and_ts_boundaries() {
        let mut buf = [0u8; 2048];
        let prev = [0x10u8; 40];
        let curr = [0x20u8; 32];

        // Normal 20 ms offset (960 samples).
        let n = pack_red_multi_into(
            63,
            111,
            true,
            10,
            1920,
            0xabcd,
            &[(960, &prev)],
            &curr,
            &mut buf,
        )
        .unwrap();
        assert_eq!(n, 12 + 5 + prev.len() + curr.len());
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.header.payload_type, 63);
        assert!(blocks.header.marker);
        assert_eq!(blocks.header.sequence, 10);
        assert_eq!(blocks.header.timestamp, 1920);
        assert_eq!(blocks.header.ssrc, 0xabcd);
        assert_eq!(
            blocks.redundant,
            Some(RedBlock {
                payload_type: 111,
                ts_offset: 960,
                payload: &prev,
            })
        );
        assert_eq!(
            blocks.primary,
            RedBlock {
                payload_type: 111,
                ts_offset: 0,
                payload: &curr,
            }
        );

        // Max 14-bit offset (16383) with timestamp wraparound.
        let prev_ts = u32::MAX - 100;
        let curr_ts = prev_ts.wrapping_add(16_383);
        let n = pack_red_multi_into(
            63,
            111,
            false,
            0,
            curr_ts,
            1,
            &[(prev_ts, &prev)],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.redundant.unwrap().ts_offset, 16_383);

        // Offset == 16384 exceeds 14 bits -> emits 0-redundant RED.
        let curr_ts_over = prev_ts.wrapping_add(16_384);
        let n = pack_red_multi_into(
            63,
            111,
            false,
            1,
            curr_ts_over,
            1,
            &[(prev_ts, &prev)],
            &curr,
            &mut buf,
        )
        .unwrap();
        assert_eq!(n, 12 + 1 + curr.len());
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert!(blocks.redundant.is_none());
        assert_eq!(blocks.primary.payload, &curr);

        // prev.len() == 1023 fits; 1024 falls back to 0-redundant.
        let max_prev = vec![0x55u8; 1023];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            2,
            1920,
            1,
            &[(960, &max_prev)],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.redundant.unwrap().payload.len(), 1023);

        let big_prev = vec![0x55u8; 1024];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            3,
            1920,
            1,
            &[(960, &big_prev)],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert!(blocks.redundant.is_none());
        assert_eq!(blocks.primary.payload, &curr);
    }

    #[test]
    fn red_unpack_multi_redundant_returns_most_recent_and_rejects_corrupt() {
        let hdr = RtpHeader {
            payload_type: 63,
            sequence: 50,
            timestamp: 4800,
            ssrc: 7,
            ..Default::default()
        };
        // 3 redundant blocks (oldest-first: 2880, 1920, 960) + primary.
        let mut body = Vec::new();
        for (off, len) in [(2880u16, 2usize), (1920u16, 3usize), (960u16, 4usize)] {
            body.push(0x80 | 111);
            body.push((off >> 6) as u8);
            body.push((((off & 0x3f) as u8) << 2) | ((len >> 8) as u8 & 0x03));
            body.push((len & 0xff) as u8);
        }
        body.push(111);
        body.extend_from_slice(&[1, 1]);
        body.extend_from_slice(&[2, 2, 2]);
        body.extend_from_slice(&[3, 3, 3, 3]);
        body.extend_from_slice(&[9, 9, 9, 9, 9]);
        let wire = build(&hdr, None, &body);

        let blocks = unpack_red(&wire).unwrap();
        assert_eq!(blocks.redundant_count, 3);
        let all: Vec<_> = blocks.redundant_blocks().collect();
        assert_eq!(
            all,
            vec![
                (
                    3,
                    RedBlock {
                        payload_type: 111,
                        ts_offset: 2880,
                        payload: &[1, 1],
                    }
                ),
                (
                    2,
                    RedBlock {
                        payload_type: 111,
                        ts_offset: 1920,
                        payload: &[2, 2, 2],
                    }
                ),
                (
                    1,
                    RedBlock {
                        payload_type: 111,
                        ts_offset: 960,
                        payload: &[3, 3, 3, 3],
                    }
                ),
            ]
        );
        assert_eq!(
            blocks.redundant,
            Some(RedBlock {
                payload_type: 111,
                ts_offset: 960,
                payload: &[3, 3, 3, 3],
            })
        );
        assert_eq!(blocks.primary.payload, &[9, 9, 9, 9, 9]);

        // 4 redundant headers rejected.
        let mut bad_body = Vec::new();
        for _ in 0..4 {
            bad_body.extend_from_slice(&[0x80 | 111, 0, 4, 1]);
        }
        bad_body.push(111);
        bad_body.extend_from_slice(&[1, 2, 3, 4, 5]);
        let too_many = build(&hdr, None, &bad_body);
        assert!(unpack_red(&too_many).is_none());

        // Truncated redundant block data rejected.
        assert!(unpack_red(&wire[..wire.len() - 6]).is_none());
        // Empty primary payload rejected.
        assert!(unpack_red(&wire[..wire.len() - 5]).is_none());
        // Zero-length redundant block rejected.
        let zero_len = build(&hdr, None, &[0x80 | 111, 0x0f, 0x00, 0x00, 111, 0x01]);
        assert!(unpack_red(&zero_len).is_none());
        // Zero timestamp offset rejected on unpack and dropped on pack.
        let zero_off = build(&hdr, None, &[0x80 | 111, 0x00, 0x00, 0x01, 0xaa, 111, 0x01]);
        assert!(unpack_red(&zero_off).is_none());
        // Non-strict-descending timestamp offsets rejected on unpack.
        let dup_off = build(
            &hdr,
            None,
            &[
                0x80 | 111,
                0x0f,
                0x00,
                0x01,
                0x80 | 111,
                0x0f,
                0x00,
                0x01,
                0xaa,
                0xbb,
                111,
                0x01,
            ],
        );
        assert!(unpack_red(&dup_off).is_none());
        let asc_off = build(
            &hdr,
            None,
            &[
                0x80 | 111,
                0x0f,
                0x00,
                0x01,
                0x80 | 111,
                0x1e,
                0x00,
                0x01,
                0xaa,
                0xbb,
                111,
                0x01,
            ],
        );
        assert!(unpack_red(&asc_off).is_none());
        // Output buffer too small / empty curr.
        // (a short buffer sheds redundant blocks first, so it must not even fit the primary)
        let mut small = [0u8; 13];
        assert!(
            pack_red_multi_into(63, 111, false, 1, 960, 1, &[(0, b"a")], b"b", &mut small)
                .is_none()
        );
        let mut ok_buf = [0u8; 64];
        assert!(
            pack_red_multi_into(63, 111, false, 1, 960, 1, &[(0, b"a")], &[], &mut ok_buf)
                .is_none()
        );
        assert!(
            pack_red_multi_into(128, 111, false, 1, 960, 1, &[(0, b"a")], b"b", &mut ok_buf)
                .is_none()
        );
        assert!(
            pack_red_multi_into(63, 128, false, 1, 960, 1, &[(0, b"a")], b"b", &mut ok_buf)
                .is_none()
        );
    }

    #[test]
    fn red_multi_pack_unpack_roundtrip_and_fallback() {
        let mut buf = [0u8; 2048];
        let p2 = [0x11u8; 20];
        let p1 = [0x22u8; 24];
        let curr = [0x33u8; 28];

        // Full 2-block RED (n-2, n-1, n).
        let n = pack_red_multi_into(
            63,
            111,
            true,
            12,
            2880,
            0xabcd,
            &[(960, &p2), (1920, &p1)],
            &curr,
            &mut buf,
        )
        .unwrap();
        assert_eq!(n, 12 + 9 + p2.len() + p1.len() + curr.len());
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.header.payload_type, 63);
        assert_eq!(blocks.redundant_count, 2);
        let all: Vec<_> = blocks.redundant_blocks().collect();
        assert_eq!(
            all[0],
            (
                2,
                RedBlock {
                    payload_type: 111,
                    ts_offset: 1920,
                    payload: &p2
                }
            )
        );
        assert_eq!(
            all[1],
            (
                1,
                RedBlock {
                    payload_type: 111,
                    ts_offset: 960,
                    payload: &p1
                }
            )
        );
        assert_eq!(blocks.primary.payload, &curr);

        // Oldest block exceeds 14-bit offset -> drops n-2, keeps consecutive n-1.
        let n = pack_red_multi_into(
            63,
            111,
            false,
            12,
            20_000,
            0xabcd,
            &[(20_000 - 16_384, &p2), (20_000 - 960, &p1)],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.redundant_count, 1);
        assert_eq!(blocks.redundant.unwrap().payload, &p1);
        assert_eq!(blocks.primary.payload, &curr);

        // Oldest block exceeds 1023 B -> drops n-2, keeps consecutive n-1.
        let huge = vec![0x77u8; 1024];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            12,
            2880,
            0xabcd,
            &[(960, &huge), (1920, &p1)],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.redundant_count, 1);
        assert_eq!(blocks.redundant.unwrap().payload, &p1);

        // Small output buffer drops oldest block(s) to still fit primary.
        let mut tight = [0u8; 12 + 5 + 24 + 28];
        let n = pack_red_multi_into(
            63,
            111,
            false,
            12,
            2880,
            0xabcd,
            &[(960, &p2), (1920, &p1)],
            &curr,
            &mut tight,
        )
        .unwrap();
        let blocks = unpack_red(&tight[..n]).unwrap();
        assert_eq!(blocks.redundant_count, 1);
        assert_eq!(blocks.redundant.unwrap().payload, &p1);

        // Two or three invalid entries (empty/oversized/stale) must never panic.
        let n = pack_red_multi_into(
            63,
            111,
            false,
            12,
            2880,
            0xabcd,
            &[(960, &huge), (1920, &huge)],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.redundant_count, 0);
        assert_eq!(blocks.primary.payload, &curr);

        let n = pack_red_multi_into(
            63,
            111,
            false,
            12,
            2880,
            0xabcd,
            &[(0, &[]), (960, &huge), (1920, &huge)],
            &curr,
            &mut buf,
        )
        .unwrap();
        assert_eq!(unpack_red(&buf[..n]).unwrap().redundant_count, 0);

        // Two invalid followed by one valid keeps the newest valid entry (across wraparound).
        let n = pack_red_multi_into(
            63,
            111,
            false,
            12,
            400,
            0xabcd,
            &[
                (400u32.wrapping_sub(20_000), &p2),
                (400u32.wrapping_sub(960), &huge),
                (400u32.wrapping_sub(960), &p1),
            ],
            &curr,
            &mut buf,
        )
        .unwrap();
        let blocks = unpack_red(&buf[..n]).unwrap();
        assert_eq!(blocks.redundant_count, 1);
        assert_eq!(blocks.redundant.unwrap().payload, &p1);

        // Zero timestamp offset (same ts as primary) is dropped on pack.
        let n = pack_red_multi_into(
            63,
            111,
            false,
            13,
            2880,
            0xabcd,
            &[(2880, &p1)],
            &curr,
            &mut buf,
        )
        .unwrap();
        assert_eq!(unpack_red(&buf[..n]).unwrap().redundant_count, 0);
    }

    #[test]
    fn rtx_history_ring_eviction_and_clear() {
        let mut hist = RtxHistory::new();
        for seq in 0u16..64 {
            hist.push(seq, seq as u32 * 960, seq == 0, &[seq as u8; 4]);
        }
        assert_eq!(hist.get(0).unwrap().payload, &[0; 4]);
        assert!(hist.get(0).unwrap().marker);
        assert_eq!(hist.get(63).unwrap().payload, &[63; 4]);

        // Pushing seq 64 evicts seq 0.
        hist.push(64, 64 * 960, false, &[64; 4]);
        assert!(hist.get(0).is_none());
        assert_eq!(hist.get(64).unwrap().seq, 64);
        assert_eq!(hist.get(1).unwrap().seq, 1);

        // Wraparound seq numbers coexist cleanly.
        hist.clear();
        assert!(hist.get(64).is_none());
        hist.push(65_535, 100, false, b"hi");
        hist.push(0, 1060, false, b"yo");
        assert_eq!(hist.get(65_535).unwrap().payload, b"hi");
        assert_eq!(hist.get(0).unwrap().payload, b"yo");
    }

    #[test]
    fn nack_tracker_wraparound_batch_cap_recovery_and_rate_limit() {
        let mut tracker = NackTracker::new(20, 40, 2);
        let mut out = [0u16; NACK_MAX_BATCH];

        // Gap across u16 wraparound: 65534 -> 2 misses 65535, 0, 1.
        tracker.record(65_534, 0);
        tracker.record(2, 10);
        let n = tracker.collect_nacks(10, &mut out);
        assert_eq!(&out[..n], &[65_535, 0, 1]);

        // Rate-limited within min_interval_ms (20 ms) and retry_interval_ms (40 ms).
        assert_eq!(tracker.collect_nacks(20, &mut out), 0);
        assert_eq!(tracker.collect_nacks(49, &mut out), 0);

        // Recovered seq 0 is dropped before retry.
        tracker.mark_received(0);
        let n = tracker.collect_nacks(50, &mut out);
        assert_eq!(&out[..n], &[65_535, 1]);

        // max_retries = 2 reached -> no third emission.
        assert_eq!(tracker.collect_nacks(200, &mut out), 0);

        // Large burst (> 16 missing) capped at NACK_MAX_BATCH = 16.
        let mut burst = NackTracker::new(20, 40, 2);
        burst.record(100, 0);
        burst.record(130, 10); // misses 101..=129 (29 packets)
        let n = burst.collect_nacks(10, &mut out);
        assert_eq!(n, 16);
        assert_eq!(out[0], 101);
        assert_eq!(out[15], 116);
        // Remaining 13 eligible after min_interval_ms (20 ms).
        let n = burst.collect_nacks(30, &mut out);
        assert_eq!(n, 13);
        assert_eq!(out[0], 117);
        assert_eq!(out[12], 129);
    }

    #[test]
    fn rtx_history_mark_nacked_counts_each_sequence_once() {
        let mut hist = RtxHistory::new();
        hist.push(10, 9600, false, b"pkt");
        assert!(hist.mark_nacked(10));
        assert!(!hist.mark_nacked(10));
        assert!(!hist.mark_nacked(11));
        // Overwriting the slot resets the nacked bit.
        hist.push(74, 71040, false, b"new");
        assert!(hist.mark_nacked(74));
        assert!(!hist.mark_nacked(10));
        hist.clear();
        assert!(!hist.mark_nacked(74));
    }

    #[test]
    fn adaptive_red_escalates_on_loss_and_decays_cleanly() {
        let mut ar = AdaptiveRed::new();
        assert_eq!(ar.depth(0), 0);

        // Clean RR leaves depth at 0.
        ar.on_receiver_report(0, 100);
        assert_eq!(ar.depth(100), 0);

        // Single NACK steps to 1; clean hold keeps 1 until 6 s, then returns to 0.
        ar.on_nack(1, 1_000);
        assert_eq!(ar.depth(1_000), 1);
        assert_eq!(ar.depth(6_999), 1);
        assert_eq!(ar.depth(7_000), 0);

        // Two single NACKs within 1 s escalate to 2; burst tiers expire independently (4 s vs 6 s).
        ar.on_nack(1, 10_000);
        assert_eq!(ar.depth(10_000), 1);
        ar.on_nack(1, 10_400);
        assert_eq!(ar.depth(10_400), 2);
        assert_eq!(ar.depth(14_399), 2);
        assert_eq!(ar.depth(14_400), 1);
        assert_eq!(ar.depth(16_399), 1);
        assert_eq!(ar.depth(16_400), 0);

        // Burst NACK (3) -> 3; a later single NACK only refreshes tier 1 and must NOT pin tier 3.
        ar.on_nack(3, 30_000);
        assert_eq!(ar.depth(30_000), 3);
        ar.on_nack(1, 33_000);
        assert_eq!(ar.depth(33_999), 3);
        assert_eq!(ar.depth(34_000), 1);
        assert_eq!(ar.depth(38_999), 1);
        assert_eq!(ar.depth(39_000), 0);

        // Clock going backwards never underflows or drops depth early.
        ar.on_nack(3, 40_000);
        assert_eq!(ar.depth(39_000), 3);
        assert_eq!(ar.depth(44_000), 1);
        assert_eq!(ar.depth(46_000), 0);

        // Jump far ahead collapses directly to 0.
        ar.on_nack(3, 50_000);
        assert_eq!(ar.depth(80_000), 0);

        // Receiver Report fraction_lost: 1..=12 -> 1, 13..=25 -> 2, >= 26 -> 3.
        ar.on_receiver_report(12, 90_000);
        assert_eq!(ar.depth(90_000), 1);
        ar.on_receiver_report(25, 90_500);
        assert_eq!(ar.depth(90_500), 2);
        ar.on_receiver_report(26, 91_000);
        assert_eq!(ar.depth(91_000), 3);
        ar.reset();
        assert_eq!(ar.depth(91_000), 0);

        // Local drops do not drive AdaptiveRed; depth stays 0 after reset.
        assert_eq!(ar.depth(95_000), 0);

        // An earlier RR must not leave window_start_ms = 0 for the first NACK.
        ar.reset();
        ar.on_receiver_report(5, 5_000);
        ar.on_nack(1, 5_100);
        ar.on_nack(1, 5_300);
        ar.on_nack(1, 5_500);
        assert_eq!(ar.depth(5_500), 2);
        ar.on_nack(1, 5_700);
        assert_eq!(ar.depth(5_700), 3);
    }

    #[test]
    fn late_retransmission_raises_red_to_two_only_while_loss_is_recent() {
        let mut ar = AdaptiveRed::new();
        assert_eq!(ar.depth_with_base(1, true, 0), 1);
        ar.on_receiver_report(3, 1_000);
        assert_eq!(ar.depth_with_base(1, false, 1_000), 1);
        assert_eq!(ar.depth_with_base(1, true, 6_999), 2);
        assert_eq!(ar.depth_with_base(1, true, 7_000), 1);
        ar.on_nack(3, 8_000);
        assert_eq!(ar.depth_with_base(1, true, 8_000), 3);
        assert_eq!(ar.depth_with_base(99, false, 8_000), AdaptiveRed::MAX_DEPTH);
    }

    #[test]
    fn repair_time_is_measured_from_a_single_nack() {
        let mut tracker = NackTracker::new(20, 40, 3);
        let mut out = [0u16; NACK_MAX_BATCH];
        tracker.record(1, 0);
        tracker.record(4, 100);
        assert_eq!(tracker.repair_ms(2, 100), None);
        assert_eq!(tracker.collect_nacks(100, &mut out), 2);
        assert_eq!(tracker.repair_ms(2, 190), Some(90));
        assert_eq!(tracker.repair_ms(2, 50), None);
        tracker.mark_received(2);
        // Once received, duplicate RTX must not supply a stale sample.
        assert_eq!(tracker.repair_ms(2, 600), None);
        // Path change clears pending measurement timestamps without losing retries.
        tracker.on_path_changed();
        assert_eq!(tracker.repair_ms(3, 140), None);
        // Asked for twice: the reply could answer either request.
        assert_eq!(tracker.collect_nacks(150, &mut out), 1);
        assert_eq!(tracker.repair_ms(3, 190), None);
        assert_eq!(tracker.repair_ms(3 + NACK_WINDOW_CAP as u16, 190), None);
        // Prune preserves measurement timestamps so late RTX past playout still learns RTT.
        tracker.mark_received(3);
        tracker.record(6, 200);
        assert_eq!(tracker.collect_nacks(200, &mut out), 1);
        assert_eq!(tracker.repair_ms(5, 250), Some(50));
        tracker.prune_expired(|_| false);
        assert_eq!(tracker.repair_ms(5, 250), Some(50));
        assert_eq!(tracker.repair_ms(5, 1_201), None);
        // Reset clears all measurement state.
        tracker.record(8, 300);
        assert_eq!(tracker.collect_nacks(300, &mut out), 1);
        tracker.reset();
        assert_eq!(tracker.repair_ms(7, 350), None);
        // Custom retry interval survives on_path_changed, and last_emit_ms is cleared.
        let mut custom = NackTracker::new(20, 75, 1);
        custom.record(1, 500);
        custom.record(3, 520);
        assert_eq!(custom.collect_nacks(520, &mut out), 1);
        assert_eq!(custom.repair_ms(2, 560), Some(40));
        custom.on_path_changed();
        assert_eq!(custom.retry_interval_ms, 75);
        assert_eq!(custom.repair_ms(2, 560), None);
        custom.record(5, 100); // Clock rollback after path change must emit promptly.
        assert_eq!(custom.collect_nacks(100, &mut out), 1);
        // Inactive max_retries = 1 entry is cleared once evicted past NACK_WINDOW_CAP.
        custom.record(5 + NACK_WINDOW_CAP as u16 + 1, 200);
        assert_eq!(custom.repair_ms(4, 200), None);
        // Probe on sequence 0 must survive inserting unrelated sequences into unused slots.
        let mut wrap = NackTracker::new(20, 40, 3);
        wrap.set_probe_wait_ms(300);
        wrap.record(u16::MAX, 0);
        wrap.record(1, 20);
        assert_eq!(wrap.collect_nacks(20, &mut out), 1);
        assert_eq!(out[0], 0);
        wrap.record(3, 60);
        assert_eq!(wrap.collect_nacks(60, &mut out), 1);
        assert_eq!(out[0], 2);
        assert_eq!(wrap.repair_ms(0, 80), Some(60));
        // Clock rollback must not suppress a single-packet NACK via reorder wait.
        let mut rb = NackTracker::new(20, 40, 3).with_reorder_wait_ms(15);
        rb.record(10, 10_000);
        rb.record(12, 10_020);
        rb.on_path_changed();
        assert_eq!(rb.collect_nacks(100, &mut out), 1);
        assert_eq!(out[0], 11);
    }

    #[test]
    fn nack_reorder_wait_suppresses_single_packet_jitter_but_fires_bursts_immediately() {
        let mut tracker = NackTracker::default().with_reorder_wait_ms(15);
        let mut out = [0u16; NACK_MAX_BATCH];

        tracker.record(10, 100);
        // Single-packet gap at t=120 (age == 1) is held off until t=135.
        tracker.record(12, 120);
        assert_eq!(tracker.collect_nacks(120, &mut out), 0);
        assert_eq!(tracker.collect_nacks(134, &mut out), 0);
        let n = tracker.collect_nacks(135, &mut out);
        assert_eq!(&out[..n], &[11]);

        // Multi-packet gap (age >= 2) emits immediately with 0 ms wait.
        let mut burst = NackTracker::default().with_reorder_wait_ms(15);
        burst.record(20, 100);
        burst.record(23, 120);
        let n = burst.collect_nacks(120, &mut out);
        assert_eq!(&out[..n], &[21, 22]);
    }

    #[test]
    fn peek_nacks_does_not_mutate_state_until_commit() {
        let mut tracker = NackTracker::new(20, 40, 3);
        tracker.set_probe_wait_ms(300);
        let mut out = [0u16; NACK_MAX_BATCH];

        tracker.record(10, 100);
        tracker.record(12, 120);
        let (n, fresh) = tracker.peek_nacks(120, &mut out);
        assert_eq!(n, 1);
        assert_eq!(out[0], 11);
        assert_eq!(fresh, Some(11));
        assert_eq!(tracker.probe_seq, None);
        assert_eq!(tracker.last_emit_ms, None);
        let e = &tracker.missing[11usize % NACK_WINDOW_CAP];
        assert_eq!(e.retries, 0);
        assert_eq!(e.measure_sent_ms, None);

        // Next peek returns the same sequence immediately since nothing was committed.
        let (n2, _) = tracker.peek_nacks(120, &mut out);
        assert_eq!(n2, 1);
        assert_eq!(out[0], 11);

        tracker.commit_nacks(&out[..n2], 125);
        assert_eq!(tracker.probe_seq, Some(11));
        assert_eq!(tracker.last_emit_ms, Some(125));
        assert_eq!(tracker.repair_ms(11, 225), Some(100));
    }

    #[test]
    fn probe_seq_expires_on_clock_rollback() {
        let mut tracker = NackTracker::new(20, 40, 1);
        tracker.set_probe_wait_ms(300);
        let mut out = [0u16; NACK_MAX_BATCH];

        tracker.record(10, 500);
        tracker.record(12, 500);
        let n = tracker.collect_nacks(500, &mut out);
        assert_eq!(&out[..n], &[11]);
        assert_eq!(tracker.probe_seq, Some(11));
        // Inactive max_retries=1 probe entry with clock rolled back behind measure_sent_ms.
        tracker.record(14, 100);
        let n2 = tracker.collect_nacks(100, &mut out);
        assert_eq!(&out[..n2], &[13]);
        assert_eq!(tracker.probe_seq, Some(13));
    }
}
