//! Per-source adaptive jitter buffer (ARCHITECTURE.md §4, D32).
//!
//! Packets are keyed by unwrapped RTP timestamp. Each 20 ms tick, [`JitterBuffer::pop`]
//! returns what to render:
//! * `Frame`: the packet for this slot;
//! * `Lost`: a gap caused by loss, with the next buffered packet (if any) so the caller
//!   can try DRED recovery before falling back to PLC;
//! * `Silence`: intentional silence (DTX/mute: timestamp gap with contiguous sequence
//!   numbers, or the stream paused after a DTX packet); no unbounded PLC;
//! * `NotStarted`: nothing buffered yet.
//!
//! Delay adapts within [min, max]: the target tracks the observed jitter via a
//! NetEq-style relative arrival delay histogram (97th percentile, exponential forgetting)
//! paired with a reorder cost optimizer. Playout re-anchors to the target at the start
//! of each talkspurt; while talking, excess buffering beyond the target is trimmed one
//! frame at a time. This also bounds sender/receiver clock drift.

use alloc::vec::Vec;

use crate::delay::DelayEstimator;
use crate::FRAME_TS;

#[derive(Debug, Clone)]
pub struct JitterConfig {
    pub min_delay_ms: u32,
    pub max_delay_ms: u32,
    pub start_delay_ms: u32,
    /// Hard cap on buffered packets (memory bound).
    pub max_packets: usize,
    /// Consecutive `Lost` slots with nothing buffered before switching to `Silence`.
    pub max_plc_frames: u32,
    /// Catch-up mode (cargo feature `tsm`; docs/design/loss-resilience.md). When
    /// nothing has arrived for a slot, hold the playout position ([`Playout::Hold`])
    /// instead of concealing past it, so that packets delayed by a stall still play;
    /// never drop frames to cut excess delay (the caller time-compresses instead, see
    /// [`JitterBuffer::excess_ms`]). Without the feature this flag does nothing.
    pub catchup: bool,
    /// Catch-up mode: how far buffered audio may exceed the delay bound before a hard
    /// resync drops the oldest (the bound is `max_delay_ms + 100` otherwise).
    pub max_catchup_ms: u32,
    /// Catch-up mode: the longest hold before the stream counts as stopped. Only the
    /// first `max_plc_frames` of a hold are concealed; the rest is silence.
    pub max_hold_ms: u32,
}

impl Default for JitterConfig {
    fn default() -> Self {
        JitterConfig {
            min_delay_ms: 40,
            max_delay_ms: 200,
            start_delay_ms: 40,
            max_packets: 64,
            max_plc_frames: 8,
            catchup: false,
            max_catchup_ms: 600,
            max_hold_ms: 300,
        }
    }
}

/// Playout delay range of the adaptive jitter buffer. Delay moves within it on its own:
/// `min_ms` is always paid, `max_ms` only while the link needs it.
///
/// `max_ms` also bounds how long playout waits for a retransmission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlayoutDelay {
    pub min_ms: u32,
    pub max_ms: u32,
}

impl PlayoutDelay {
    /// Keeps the longest delay plus a full TCP hold (800 ms) under `max_packets`.
    const LIMIT_MS: u32 = 400;

    pub const DEFAULT: Self = Self {
        min_ms: 40,
        max_ms: 200,
    };

    /// Clamp to what the buffer can hold: `20 <= min <= 300`, `min <= max <= 400`.
    pub fn clamped(self) -> Self {
        let min_ms = self.min_ms.clamp(20, 300);
        Self {
            min_ms,
            max_ms: self.max_ms.clamp(min_ms, Self::LIMIT_MS),
        }
    }
}

impl Default for PlayoutDelay {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Time-scale modification action recommended by [`JitterBuffer::pop_tsm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeScale {
    /// Bit-exact decoded pass-through (zero modification).
    Normal,
    /// Smoothly lengthen a voiced/quiet frame by one pitch period (WSOLA expand).
    Expand,
    /// Smoothly shorten a voiced/quiet frame by one pitch period (WSOLA compress).
    Compress,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub ext_seq: u64,
    pub timestamp: u64,
    pub payload: Vec<u8>,
    /// DTX packet (Opus ≤ 2 bytes): the sender is entering/staying in silence.
    pub dtx: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Playout<'a> {
    Frame(Packet),
    Lost {
        /// Timestamp of the missing slot.
        timestamp: u64,
        /// Next buffered packet and how many samples after the missing slot it starts.
        next: Option<(&'a Packet, u64)>,
    },
    Silence,
    NotStarted,
    /// Conceal one frame without consuming any, growing the delay by a frame: towards
    /// the floor set with [`JitterBuffer::set_floor_ms`], or after a packet arrived too
    /// late to play (the margin is too small).
    Stretch,
    /// Catch-up mode: nothing arrived for this slot. Conceal one frame and keep the
    /// playout position: the slot is played when its packet comes.
    Hold,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct JitterStats {
    pub received: u64,
    pub late: u64,
    /// Frames stretched because packets arrived after their slot (margin too small).
    pub late_grows: u64,
    pub duplicate: u64,
    pub overflow: u64,
    pub frames: u64,
    pub lost: u64,
    pub silence: u64,
    pub trimmed: u64,
    /// Hard re-anchors because buffered audio exceeded the delay bound.
    pub resyncs: u64,
    pub stretched: u64,
    /// Catch-up mode: frames concealed while holding, and of those the frames whose
    /// packets never came (skipped when a later packet arrived: the hold had already
    /// covered their time).
    pub held: u64,
    pub merged: u64,
    pub target_ms: u32,
    pub current_ms: u32,
}

/// Buffered packets ordered by timestamp. At most `max_packets` (64) entries, so a sorted
/// `Vec` with binary search beats a tree in both speed and code size.
#[derive(Default)]
struct Frames(Vec<Packet>);

impl Frames {
    fn index(&self, ts: u64) -> Result<usize, usize> {
        self.0.binary_search_by_key(&ts, |p| p.timestamp)
    }
    fn contains_key(&self, ts: &u64) -> bool {
        self.index(*ts).is_ok()
    }
    /// Inserts unless a packet with the same timestamp is buffered.
    fn insert(&mut self, ts: u64, p: Packet) {
        if let Err(i) = self.index(ts) {
            self.0.insert(i, p);
        }
    }
    fn remove(&mut self, ts: &u64) -> Option<Packet> {
        self.index(*ts).ok().map(|i| self.0.remove(i))
    }
    fn first_ts(&self) -> Option<u64> {
        self.0.first().map(|p| p.timestamp)
    }
    fn at_or_after(&self, ts: u64) -> Option<&Packet> {
        self.0.get(self.index(ts).unwrap_or_else(|i| i))
    }
}

pub struct JitterBuffer {
    cfg: JitterConfig,
    range: PlayoutDelay,
    buf: Frames,
    pub(crate) spare_payloads: Vec<Vec<u8>>,
    next_ts: Option<u64>,
    last_seq: Option<u64>,
    last_played_ts: Option<u64>,
    in_silence: bool,
    /// True only after unplanned mid-speech starvation enters silence (not DTX).
    starved: bool,
    plc_run: u32,
    /// Catch-up mode: frames held since the last one played.
    held: u32,
    started_at_ms: Option<u64>,
    target_ms: u32,
    /// Lower bound on the target set by the owner (e.g. time to repair a loss).
    floor_ms: u32,
    last_stretch_ms: Option<u64>,
    /// A fresh packet arrived after its slot: grow the delay by a frame at the next
    /// chance. Without it, playout that lost its margin (the device stalled, a resync
    /// left none) would turn every slightly late packet into a loss for the rest of
    /// the call; the jitter estimate alone never adds margin back.
    grow: bool,
    /// Q3 IIR-filtered post-pop cushion in ms (1/8 alpha) to gate `TimeScale::Compress`
    /// against transient single-tick bursts.
    filtered_cushion_q3: u32,
    /// Whether `filtered_cushion_q3` holds a real sample (0 is a valid clean-link cushion).
    filtered_cushion_init: bool,
    /// Bitmask of the last 64 played frames relative to `last_played_ts` (bit 0 = `last_played_ts`).
    played_mask: u64,
    /// Relative arrival delay histogram and reorder cost optimizer.
    delay: DelayEstimator,
    pub stats: JitterStats,
}

impl JitterBuffer {
    pub fn new(mut cfg: JitterConfig) -> Self {
        cfg.max_delay_ms = cfg.max_delay_ms.max(cfg.min_delay_ms);
        let range = PlayoutDelay {
            min_ms: cfg.min_delay_ms,
            max_ms: cfg.max_delay_ms,
        };
        let target_ms = cfg.start_delay_ms;
        let max_packets = cfg.max_packets;
        JitterBuffer {
            cfg,
            range,
            buf: Frames(Vec::with_capacity(max_packets.saturating_add(1))),
            spare_payloads: Vec::new(),
            next_ts: None,
            last_seq: None,
            last_played_ts: None,
            in_silence: true,
            starved: false,
            plc_run: 0,
            held: 0,
            started_at_ms: None,
            target_ms,
            floor_ms: 0,
            last_stretch_ms: None,
            grow: false,
            filtered_cushion_q3: 0,
            filtered_cushion_init: false,
            played_mask: 0,
            delay: DelayEstimator::new(),
            stats: JitterStats::default(),
        }
    }

    pub(crate) fn recycle(&mut self, bytes: Vec<u8>) {
        if self.spare_payloads.len() < self.spare_payloads.capacity() {
            self.spare_payloads.push(bytes);
        }
    }

    fn discard(&mut self, count: usize) {
        let free = self.spare_payloads.capacity() - self.spare_payloads.len();
        self.spare_payloads
            .extend(self.buf.0.drain(..count).take(free).map(|p| p.payload));
    }

    fn clear_growth_filter(&mut self) {
        self.grow = false;
        self.filtered_cushion_q3 = 0;
        self.filtered_cushion_init = false;
    }

    fn resync_if_excess<'a>(&mut self, start: u64, slack: u32) -> Option<Playout<'a>> {
        let newest = self.talkspurt_end_ts(start)?;
        let level_ms = (newest.saturating_add(FRAME_TS).saturating_sub(start) / 48)
            .min(u32::MAX as u64) as u32;
        if level_ms <= self.cfg.max_delay_ms.max(self.floor_ms) + slack {
            return None;
        }
        let keep_from = (newest + FRAME_TS).saturating_sub(self.target_ms as u64 * 48);
        let anchor = self
            .buf
            .at_or_after(keep_from)
            .filter(|p| p.timestamp <= newest)
            .map_or(newest, |p| p.timestamp);
        let i = self.buf.index(anchor).unwrap_or_else(|i| i);
        self.discard(i);
        self.stats.resyncs += 1;
        self.clear_growth_filter();
        Some(self.take(anchor))
    }

    /// Forget everything (new source epoch, crypto reset, route change).
    pub fn reset(&mut self) {
        self.discard(self.buf.0.len());
        self.next_ts = None;
        self.last_seq = None;
        self.last_played_ts = None;
        self.in_silence = true;
        self.starved = false;
        self.plc_run = 0;
        self.held = 0;
        self.started_at_ms = None;
        self.target_ms = self.cfg.start_delay_ms;
        self.floor_ms = 0;
        self.last_stretch_ms = None;
        self.clear_growth_filter();
        self.played_mask = 0;
        self.delay.reset();
    }

    /// Keep at least `ms` of playout delay, above `max_delay_ms` if need be (0 = none).
    /// The receiver uses it to give lost packets time to be resent.
    pub fn set_floor_ms(&mut self, ms: u32) {
        self.floor_ms = ms;
    }

    /// Reset delay estimator and owner floor after a network path change (e.g. Wi-Fi to
    /// cellular handover) while preserving buffered packets and playout sequence state.
    pub fn on_path_changed(&mut self) {
        self.delay.reset();
        self.floor_ms = 0;
        self.clear_growth_filter();
    }

    pub(crate) fn is_ordered(&self) -> bool {
        self.cfg.catchup
    }

    /// An ordered stream can deliver a whole run of packets after a stall.
    /// Returns true when the mode changed and path state was reset.
    pub(crate) fn set_ordered(&mut self, ordered: bool) -> bool {
        if !cfg!(feature = "tsm") || self.cfg.catchup == ordered {
            return false;
        }
        self.cfg.catchup = ordered;
        self.set_range(self.range);
        self.on_path_changed();
        self.target_ms = self.cfg.start_delay_ms;
        true
    }

    pub(crate) fn range(&self) -> PlayoutDelay {
        self.range
    }

    /// Change the delay range. Buffered audio and the playout position are kept.
    pub(crate) fn set_range(&mut self, range: PlayoutDelay) {
        let range = range.clamped();
        self.range = range;
        // Hold must outlast a TCP stall; the resync bound must cover a full hold
        // and stay under max_packets (400 + 800 ms = 60 frames).
        let (min, max);
        (min, max, self.cfg.max_catchup_ms, self.cfg.max_hold_ms) = if self.cfg.catchup {
            (range.min_ms.max(60), range.max_ms.max(260), 800, 800)
        } else {
            (range.min_ms, range.max_ms, 600, 300)
        };
        self.cfg.min_delay_ms = min;
        self.cfg.start_delay_ms = min;
        self.cfg.max_delay_ms = max;
        self.target_ms = self.target_ms.clamp(min, max);
    }

    /// Consume a pending late-arrival margin grow once the caller applies WSOLA expand.
    pub fn note_expanded(&mut self) {
        if self.grow {
            self.grow = false;
            self.stats.late_grows += 1;
        }
    }

    pub fn target_ms(&self) -> u32 {
        self.target_ms
    }

    pub(crate) fn next_ts(&self) -> Option<u64> {
        self.next_ts
    }

    pub(crate) fn last_played_ts(&self) -> Option<u64> {
        self.last_played_ts
    }

    pub(crate) fn set_last_played_ts(&mut self, ts: Option<u64>) {
        self.last_played_ts = ts;
        self.played_mask = 0;
    }

    pub(crate) fn in_silence(&self) -> bool {
        self.in_silence
    }

    pub(crate) fn started_at_ms(&self) -> Option<u64> {
        self.started_at_ms
    }

    fn catchup(&self) -> bool {
        cfg!(feature = "tsm") && self.cfg.catchup
    }

    /// Catch-up mode: buffered audio beyond the target delay, in ms (0 otherwise). The
    /// caller plays it out faster (time compression) rather than dropping it.
    pub fn excess_ms(&self) -> u32 {
        if self.catchup() && self.next_ts.is_some() && !self.in_silence {
            self.level_ms().saturating_sub(self.target_ms)
        } else {
            0
        }
    }

    /// End timestamp of the current talkspurt starting at `start`, stopping at the first
    /// contiguous-sequence timestamp jump (DTX/mute boundary) or DTX packet.
    fn talkspurt_end_ts(&self, start: u64) -> Option<u64> {
        let (mut prev_seq, mut prev_ts) = if self.next_ts.is_some() {
            (self.last_seq, self.last_played_ts)
        } else {
            (None, None)
        };
        let mut last_pkt_ts = None;
        for p in &self.buf.0 {
            if p.timestamp < start {
                continue;
            }
            if let (Some(ps), Some(pts)) = (prev_seq, prev_ts) {
                if p.ext_seq == ps + 1 && p.timestamp >= pts.saturating_add(2 * FRAME_TS) {
                    break;
                }
            }
            last_pkt_ts = Some(p.timestamp);
            prev_seq = Some(p.ext_seq);
            prev_ts = Some(p.timestamp);
            if p.dtx {
                break;
            }
        }
        last_pkt_ts
    }

    /// Buffered audio ahead of the playout point, in ms, stopping at the first
    /// contiguous-sequence timestamp jump (DTX/mute boundary).
    pub fn level_ms(&self) -> u32 {
        let start = match (self.next_ts, self.buf.first_ts()) {
            (Some(n), _) => n,
            (None, Some(first)) => first,
            _ => return 0,
        };
        let end = self
            .talkspurt_end_ts(start)
            .map_or(start, |t| t.saturating_add(FRAME_TS));
        (end.saturating_sub(start) / 48).min(u32::MAX as u64) as u32
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buf.0.is_empty()
    }

    /// Maximum frames by which starvation concealment/hold can advance `last_played_ts`
    /// ahead of the first delayed slot.
    pub(crate) fn max_stall_advance_frames(&self) -> u32 {
        if self.catchup() {
            self.cfg.max_plc_frames.max(self.cfg.max_hold_ms / 20)
        } else {
            self.cfg.max_plc_frames
        }
    }

    /// Contiguous buffered audio (no missing slots) starting at `start`, in ms.
    fn contiguous_ms(&self, start: u64) -> u32 {
        let mut expected_ts = start;
        let mut ms = 0u32;
        for p in &self.buf.0 {
            if p.timestamp < expected_ts {
                continue;
            }
            if p.timestamp != expected_ts {
                break;
            }
            ms = ms.saturating_add(20);
            if p.dtx {
                break;
            }
            expected_ts = expected_ts.saturating_add(FRAME_TS);
        }
        ms
    }

    /// Drain all buffered packets in timestamp order without cloning.
    pub fn drain_packets(&mut self) -> Vec<Packet> {
        core::mem::take(&mut self.buf.0)
    }

    /// Look up a buffered packet by unwrapped RTP timestamp.
    pub fn buffered_packet(&self, ts: u64) -> Option<&Packet> {
        let i = self.buf.index(ts).ok()?;
        self.buf.0.get(i)
    }

    fn was_played(&self, ts: u64) -> bool {
        let Some(last) = self.last_played_ts else {
            return false;
        };
        if ts > last {
            return false;
        }
        let diff = last - ts;
        if diff % FRAME_TS != 0 {
            return false;
        }
        let bit = diff / FRAME_TS;
        bit < 64 && (self.played_mask >> bit) & 1 != 0
    }

    /// Insert a decrypted packet. `arrival_ms` is a local monotonic clock.
    pub fn push(&mut self, p: Packet, arrival_ms: u64) {
        let _ = self.push_checked(p, arrival_ms);
    }

    pub(crate) fn push_checked(&mut self, p: Packet, arrival_ms: u64) -> bool {
        if let Some(nt) = self.next_ts {
            // Sub-frame timestamp slip on the immediate next frame (clock rounding).
            let contiguous_next =
                self.last_seq.is_some_and(|s| p.ext_seq == s + 1) && !self.buf.contains_key(&nt);
            if contiguous_next
                && ((p.timestamp < nt
                    && nt - p.timestamp < FRAME_TS / 2
                    && self.last_played_ts.is_none_or(|l| p.timestamp > l))
                    || (p.timestamp > nt && p.timestamp - nt < FRAME_TS / 2))
            {
                self.next_ts = Some(p.timestamp);
            }
        }
        let is_dup = self.buf.contains_key(&p.timestamp) || self.was_played(p.timestamp);
        let is_ancient = self
            .last_played_ts
            .is_some_and(|l| l.saturating_sub(p.timestamp) >= 64 * FRAME_TS);
        if !is_dup && !is_ancient {
            if self.in_silence
                && !p.dtx
                && self.last_seq.is_some_and(|s| p.ext_seq == s + 1)
                && self
                    .last_played_ts
                    .is_some_and(|l| p.timestamp > l + 2 * FRAME_TS)
            {
                self.delay.on_talkspurt_start();
            }
            self.delay.observe(p.timestamp, arrival_ms);
        }
        // Only for a slot concealed after the last played frame: a copy of a frame that
        // already played (network duplicate, or a NACK resend after the original) says
        // nothing about the margin. Resends never get here: the NACK floor handles them.
        if self.next_ts.is_some()
            && !self.accepts(p.timestamp)
            && !is_dup
            && !is_ancient
            && self.last_played_ts.is_none_or(|l| p.timestamp > l)
        {
            self.grow = true;
        }
        self.insert(p, arrival_ms)
    }

    /// Insert a packet that was requested again (NACK). Its arrival time reflects the
    /// repair round trip, not network jitter, so it is left out of the delay estimate:
    /// otherwise every repair would raise the target delay.
    pub fn push_retransmit(&mut self, p: Packet, arrival_ms: u64) {
        self.insert(p, arrival_ms);
    }

    /// Insert a redundant copy (RED, RFC 2198) of a packet that may be missing: kept
    /// only if it can still play and is not buffered already; never counted as
    /// received, late or duplicate, and left out of the delay estimate. True if kept.
    pub fn push_redundant(&mut self, p: Packet) -> bool {
        if !self.accepts(p.timestamp) || self.buf.contains_key(&p.timestamp) {
            self.recycle(p.payload);
            return false;
        }
        let ts = p.timestamp;
        self.enqueue(p);
        self.has(ts)
    }

    /// Whether a packet with media timestamp `ts` is buffered.
    pub fn has(&self, ts: u64) -> bool {
        self.buf.contains_key(&ts)
    }

    /// Whether a packet with media timestamp `ts` could still be played (it is not
    /// behind the playout point). Used to stop requesting packets that would be late.
    pub fn accepts(&self, ts: u64) -> bool {
        !(self.next_ts.is_some_and(|n| ts < n) || self.last_played_ts.is_some_and(|l| ts <= l))
    }

    /// Whether a missing packet with media timestamp `ts` is worth requesting again
    /// (NACK): it could still be played ([`accepts`](Self::accepts)) and, in catch-up
    /// mode, no hold has already filled its time (the next packets to arrive end the
    /// hold, and the frames it covered are then skipped).
    pub fn wants(&self, ts: u64) -> bool {
        self.accepts(ts)
            && !(self.held > 0
                && self
                    .next_ts
                    .is_some_and(|n| ts < n + self.held as u64 * FRAME_TS))
    }

    fn insert(&mut self, p: Packet, arrival_ms: u64) -> bool {
        self.stats.received += 1;
        if !self.accepts(p.timestamp) {
            self.stats.late += 1;
            self.recycle(p.payload);
            return false;
        }
        if self.buf.contains_key(&p.timestamp) {
            self.stats.duplicate += 1;
            self.recycle(p.payload);
            return false;
        }
        if self.started_at_ms.is_none() {
            self.started_at_ms = Some(arrival_ms);
        }
        let ts = p.timestamp;
        self.enqueue(p);
        self.has(ts)
    }

    fn enqueue(&mut self, p: Packet) {
        self.buf.insert(p.timestamp, p);
        if self.buf.0.len() > self.cfg.max_packets {
            self.discard(1);
            self.stats.overflow += 1;
        }
    }

    fn update_target(&mut self) {
        let t = self
            .delay
            .estimate_ms()
            .map_or(self.cfg.start_delay_ms, |est| {
                (est + 20).clamp(self.cfg.min_delay_ms, self.cfg.max_delay_ms)
            });
        self.target_ms = t.max(self.floor_ms);
    }

    /// Produce the next 20 ms slot. Call exactly once per 20 ms of render time.
    pub fn pop(&mut self, now_ms: u64) -> Playout<'_> {
        self.pop_inner(now_ms, None).0
    }

    /// Produce the next 20 ms slot along with a WSOLA time-scale hint computed from
    /// the pre-pop buffer level plus `pcm_fifo_ms` (decoded samples already queued).
    pub fn pop_tsm(&mut self, now_ms: u64, pcm_fifo_ms: u32) -> (Playout<'_>, TimeScale) {
        self.pop_inner(now_ms, Some(pcm_fifo_ms))
    }

    fn pop_inner(&mut self, now_ms: u64, tsm_fifo_ms: Option<u32>) -> (Playout<'_>, TimeScale) {
        self.update_target();
        self.stats.target_ms = self.target_ms;
        let (mut playout, scale) = self.advance(now_ms, tsm_fifo_ms);
        self.stats.current_ms = self.level_ms();
        match &mut playout {
            Playout::Frame(_) => self.stats.frames += 1,
            Playout::Lost { timestamp, next } => {
                self.stats.lost += 1;
                *next = self
                    .buf
                    .at_or_after(*timestamp)
                    .map(|p| (p, p.timestamp - *timestamp));
            }
            Playout::Silence => self.stats.silence += 1,
            Playout::Stretch => self.stats.stretched += 1,
            Playout::Hold => self.stats.held += 1,
            Playout::NotStarted => {}
        }
        (playout, scale)
    }

    fn advance<'a>(&mut self, now_ms: u64, tsm_fifo_ms: Option<u32>) -> (Playout<'a>, TimeScale) {
        // Hard bound on playout delay: whatever the cause (late bursts after a congested
        // path, long gaps), never trail the newest buffered audio by more than
        // max_delay + 100 ms. Re-anchor at the target delay and drop what is older.
        let slack = if self.catchup() {
            self.cfg.max_catchup_ms
        } else {
            100
        };
        if let Some(next_ts) = self.next_ts {
            if let Some(playout) = self.resync_if_excess(next_ts, slack) {
                return (playout, TimeScale::Normal);
            }
        }
        let Some(next_ts) = self.next_ts else {
            // Start (or restart after silence) once the target delay has been buffered.
            let waiting = if self.last_seq.is_some() {
                Playout::Silence
            } else {
                Playout::NotStarted
            };
            let Some(first) = self.buf.first_ts() else {
                return (waiting, TimeScale::Normal);
            };
            let started = *self.started_at_ms.get_or_insert(now_ms);
            let prime_ms = if self.starved && tsm_fifo_ms.is_some() {
                self.target_ms.min(self.cfg.start_delay_ms)
            } else if self.last_seq.is_none() {
                self.target_ms
            } else if tsm_fifo_ms.is_none() {
                self.target_ms.min(self.cfg.start_delay_ms.max(60))
            } else {
                // Prime in whole frames without dropping below the configured minimum or repair floor.
                let whole_ms = self.target_ms / 20 * 20;
                let hi = self.cfg.max_delay_ms.max(self.floor_ms);
                let lo = self.cfg.min_delay_ms.max(20).min(hi);
                whole_ms.max(self.floor_ms).clamp(lo, hi)
            };
            if now_ms.saturating_sub(started) < prime_ms as u64
                && self.contiguous_ms(first) < prime_ms + 20
            {
                return (waiting, TimeScale::Normal);
            }
            // Resolve excessive startup backlog before emitting the first frame.
            if let Some(playout) = self.resync_if_excess(first, slack) {
                return (playout, TimeScale::Normal);
            }
            self.next_ts = Some(first);
            self.in_silence = false;
            return (self.take(first), TimeScale::Normal);
        };
        if self.buf.contains_key(&next_ts) {
            let is_dtx_next = self.buffered_packet(next_ts).is_some_and(|p| p.dtx);
            if let Some(fifo_ms) = tsm_fifo_ms {
                if self.in_silence || is_dtx_next {
                    return (self.take(next_ts), TimeScale::Normal);
                }
                // True post-pop cushion (queued packets after popping next_ts + PCM FIFO).
                let cushion_ms = self.level_ms().saturating_sub(20).saturating_add(fifo_ms);
                let sample_q3 = cushion_ms << 3;
                self.filtered_cushion_q3 = if !self.filtered_cushion_init {
                    self.filtered_cushion_init = true;
                    sample_q3
                } else {
                    (self.filtered_cushion_q3 * 7 + sample_q3 + 4) >> 3
                };
                let filtered_ms = self.filtered_cushion_q3 >> 3;
                let goal_cushion_ms = self.target_ms.saturating_sub(20);
                let scale = if cushion_ms.max(filtered_ms) + 15 <= goal_cushion_ms
                    || (self.grow && cushion_ms < self.cfg.max_delay_ms.max(self.floor_ms))
                {
                    TimeScale::Expand
                } else if cushion_ms.min(filtered_ms) > self.target_ms.saturating_add(25) {
                    TimeScale::Compress
                } else {
                    TimeScale::Normal
                };
                return (self.take(next_ts), scale);
            }
            // Never stretch during silence or on a DTX frame.
            if !self.in_silence && !is_dtx_next {
                let below_floor = self.floor_ms > 0 && self.level_ms() + 20 <= self.floor_ms;
                let below_target = self.catchup()
                    && self.target_ms > self.cfg.start_delay_ms
                    && self.level_ms() + 20 <= self.target_ms;
                let late = self.grow && self.level_ms() < self.cfg.max_delay_ms.max(self.floor_ms);
                if (below_floor || below_target || late)
                    && self
                        .last_stretch_ms
                        .is_none_or(|t| now_ms.saturating_sub(t) >= 100)
                {
                    if late {
                        self.grow = false;
                        self.stats.late_grows += 1;
                    }
                    self.last_stretch_ms = Some(now_ms);
                    return (Playout::Stretch, TimeScale::Normal);
                }
            }
            // Trim excess delay while talking: drop one frame if far above target (in
            // catch-up mode the caller compresses time instead).
            if !self.catchup()
                && self.level_ms() > self.target_ms + 60
                && self.buf.0.len() > 2
                && self.buf.contains_key(&(next_ts + FRAME_TS))
            {
                if let Some(removed) = self.buf.remove(&next_ts) {
                    self.last_seq = Some(removed.ext_seq);
                    self.recycle(removed.payload);
                }
                self.stats.trimmed += 1;
                let n = next_ts + FRAME_TS;
                self.next_ts = Some(n);
                return (self.take(n), TimeScale::Normal);
            } else {
                return (self.take(next_ts), TimeScale::Normal);
            }
        }
        #[cfg_attr(not(feature = "tsm"), allow(unused_mut))]
        let mut next_ts = next_ts;
        // Nothing for this slot.
        if let Some(p) = self.buf.at_or_after(next_ts) {
            let ts = p.timestamp;
            let contiguous = self.last_seq.is_some_and(|s| p.ext_seq == s + 1);
            #[cfg(feature = "tsm")]
            if self.held > 0 && !contiguous && !self.in_silence {
                // Resuming after a hold with packets missing: the hold already filled
                // the time of up to `held` of them, so skip those (merge) rather than
                // conceal them again and keep the extra delay.
                let skip = ((ts - next_ts) / FRAME_TS).min(self.held as u64);
                let carried_plc = self.held.min(self.cfg.max_plc_frames);
                self.held = 0;
                self.plc_run = self.plc_run.saturating_add(carried_plc);
                self.stats.merged += skip;
                next_ts += skip * FRAME_TS;
                self.next_ts = Some(next_ts);
                if ts == next_ts {
                    return (self.take(ts), TimeScale::Normal);
                }
            }
            if contiguous {
                if ts < next_ts + FRAME_TS {
                    // Sub-frame timestamp slip on the immediate next frame, not a DTX gap.
                    return (self.take(ts), TimeScale::Normal);
                }
                // Intentional silence (timestamp gap, contiguous sequence): re-anchor to the
                // next talkspurt so it plays out at the current target delay.
                self.in_silence = true;
                self.next_ts = None;
                self.clear_growth_filter();
                self.started_at_ms = Some(now_ms);
                self.held = 0;
                return (Playout::Silence, TimeScale::Normal);
            }
            // DTX silence with a lost onset packet: jump to the slot just before
            // the arriving packet so only the lost onset is concealed.
            if self.in_silence && ts > next_ts + FRAME_TS {
                next_ts = ts - FRAME_TS;
                self.grow = false;
            }
            // A missing onset ends silence. A partial frame gap must not
            // advance past the first packet on the new timestamp grid.
            self.in_silence = false;
            self.next_ts = Some((next_ts + FRAME_TS).min(ts));
            if self.plc_run >= self.cfg.max_plc_frames {
                return (Playout::Silence, TimeScale::Normal);
            }
            self.plc_run += 1;
            return (
                Playout::Lost {
                    timestamp: next_ts,
                    next: None,
                },
                TimeScale::Normal,
            );
        }
        // Buffer empty.
        if self.in_silence {
            // Clear next_ts so late/jittered DTX packets cannot freeze playout position.
            self.next_ts = None;
            self.clear_growth_filter();
            self.started_at_ms = None;
            return (Playout::Silence, TimeScale::Normal);
        }
        if self.catchup() && self.held < self.cfg.max_hold_ms / 20 {
            // Late or lost, it cannot be told yet: hold the position. Conceal the first
            // frames, then play silence (concealment past ~160 ms is no better).
            self.held += 1;
            return (
                if self.held <= self.cfg.max_plc_frames {
                    Playout::Hold
                } else {
                    Playout::Silence
                },
                TimeScale::Normal,
            );
        }
        if self.plc_run >= self.cfg.max_plc_frames || self.held > 0 {
            // Stream stopped (outage or DTX without a DTX packet): stop concealing.
            // Preserve the consumed boundary so delayed retransmissions of already
            // concealed slots cannot replay stale audio after starvation.
            if self.plc_run > 0 || self.held > 0 {
                let consumed = if self.held > 0 {
                    next_ts.saturating_add(self.held.saturating_sub(1) as u64 * FRAME_TS)
                } else {
                    next_ts.saturating_sub(FRAME_TS)
                };
                if self.last_played_ts.is_none_or(|l| consumed > l) {
                    self.last_played_ts = Some(consumed);
                    self.played_mask = 0;
                }
            }
            self.in_silence = true;
            self.starved = true;
            self.next_ts = None;
            self.clear_growth_filter();
            self.started_at_ms = None;
            self.held = 0;
            return (Playout::Silence, TimeScale::Normal);
        }
        if self.grow {
            // A fresh packet arrived late behind `next_ts` (e.g. RTT step-up during handover):
            // pause playout advancement for one frame instead of marching ahead and dropping
            // the delayed stream as late until starvation.
            self.grow = false;
            self.plc_run += 1;
            self.stats.late_grows += 1;
            return (Playout::Stretch, TimeScale::Normal);
        }
        self.plc_run += 1;
        self.next_ts = Some(next_ts + FRAME_TS);
        (
            Playout::Lost {
                timestamp: next_ts,
                next: None,
            },
            TimeScale::Normal,
        )
    }

    fn take<'a>(&mut self, ts: u64) -> Playout<'a> {
        let p = self.buf.remove(&ts).unwrap();
        let mut next_ts = ts + FRAME_TS;
        if let Some(next_p) = self.buf.at_or_after(ts + 1) {
            if next_p.ext_seq == p.ext_seq + 1
                && next_p.timestamp < next_ts
                && next_ts - next_p.timestamp < FRAME_TS / 2
            {
                next_ts = next_p.timestamp;
            }
        }
        let stale = self.buf.index(next_ts).unwrap_or_else(|i| i);
        if stale > 0 {
            self.discard(stale);
        }
        self.next_ts = Some(next_ts);
        self.last_seq = Some(p.ext_seq);
        if let Some(prev) = self.last_played_ts {
            if ts > prev {
                let delta = ts - prev;
                if delta % FRAME_TS != 0 {
                    self.played_mask = 1;
                } else {
                    let shift = delta / FRAME_TS;
                    self.played_mask = if shift >= 64 {
                        1
                    } else {
                        (self.played_mask << shift) | 1
                    };
                }
            }
        } else {
            self.played_mask = 1;
        }
        self.last_played_ts = Some(ts);
        self.plc_run = 0;
        self.starved = false;
        self.held = 0;
        self.in_silence = p.dtx;
        Playout::Frame(p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::string::String;
    use alloc::vec;

    fn pkt(seq: u64, ts_frames: u64) -> Packet {
        Packet {
            ext_seq: seq,
            timestamp: 1_000_000 + ts_frames * FRAME_TS,
            payload: vec![seq as u8; 40],
            dtx: false,
        }
    }

    /// Feed packets with given arrival times; run the playout clock; return the slot kinds.
    fn run(jb: &mut JitterBuffer, arrivals: &[(Packet, u64)], ticks: u64) -> Vec<char> {
        let mut out = Vec::new();
        let mut i = 0;
        for t in 0..ticks {
            let now = t * 20;
            while i < arrivals.len() && arrivals[i].1 <= now {
                jb.push(arrivals[i].0.clone(), arrivals[i].1);
                i += 1;
            }
            out.push(match jb.pop(now) {
                Playout::Frame(_) => 'F',
                Playout::Lost { .. } => 'L',
                Playout::Silence => 'S',
                Playout::NotStarted => '-',
                Playout::Stretch => 'X',
                Playout::Hold => 'H',
            });
        }
        out
    }

    #[test]
    fn regression_fractional_gap_keeps_next_frame() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.push(pkt(1, 0), 0);
        let mut next = pkt(3, 2);
        next.timestamp -= FRAME_TS / 2;
        jb.push(next, 30);
        assert!(matches!(jb.pop(100), Playout::Frame(_)));
        assert!(matches!(jb.pop(120), Playout::Lost { .. }));
        assert!(matches!(jb.pop(140), Playout::Frame(p) if p.ext_seq == 3));
    }

    #[test]
    fn floor_grows_delay_by_stretching_and_resends_skip_the_estimate() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut s = String::new();
        for i in 0..100u64 {
            if i == 20 {
                jb.set_floor_ms(100); // mid-talkspurt
            }
            jb.push(pkt(i, i), i * 20);
            s.push(match jb.pop(i * 20) {
                Playout::Frame(_) => 'F',
                Playout::Stretch => 'X',
                _ => '?',
            });
        }
        // Grows towards the floor one frame at a time, at most every 100 ms, then stops.
        assert!((2..=3).contains(&s.matches('X').count()), "{s}");
        let at: Vec<usize> = s.match_indices('X').map(|(i, _)| i).collect();
        assert!(at.windows(2).all(|w| w[1] - w[0] >= 5), "{s}");
        assert!(!s[50..].contains('X'), "{s}");
        assert_eq!(jb.target_ms(), 100);
        assert_eq!(jb.stats.lost, 0);
        // A resend arriving 300 ms late is late, and does not move the estimate.
        let target = jb.target_ms();
        assert!(!jb.accepts(pkt(50, 50).timestamp));
        jb.push_retransmit(pkt(50, 50), 2_300);
        assert_eq!(jb.stats.late, 1);
        jb.set_floor_ms(0);
        jb.pop(2_000);
        assert!(jb.target_ms() <= target);
        assert!(jb.accepts(pkt(200, 200).timestamp));
    }

    #[test]
    fn clean_stream_plays_every_frame_after_start_delay() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let arr: Vec<_> = (0..50).map(|i| (pkt(i, i), i * 20)).collect();
        let s: String = run(&mut jb, &arr, 52).into_iter().collect();
        assert!(s.starts_with("--F"), "{s}");
        assert_eq!(s.matches('F').count(), 50, "{s}");
        assert_eq!(jb.stats.lost, 0, "{s}");
    }

    #[test]
    fn loss_is_reported_with_next_packet_for_dred() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let arr: Vec<_> = (0..30)
            .filter(|i| *i != 10 && *i != 11)
            .map(|i| (pkt(i, i), i * 20))
            .collect();
        let mut lost_with_next = 0;
        let mut i = 0;
        for t in 0..40u64 {
            while i < arr.len() && arr[i].1 <= t * 20 {
                jb.push(arr[i].0.clone(), arr[i].1);
                i += 1;
            }
            if let Playout::Lost {
                next: Some((p, dist)),
                ..
            } = jb.pop(t * 20)
            {
                assert_eq!(p.ext_seq, 12);
                assert!(dist == 2 * FRAME_TS || dist == FRAME_TS);
                lost_with_next += 1;
            }
        }
        assert_eq!(lost_with_next, 2);
        assert_eq!(jb.stats.frames, 28);
    }

    #[test]
    fn dtx_gap_is_silence_not_loss() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        // Talk 0..10, DTX packet at 10, silence until frame 40 (seq contiguous), talk again.
        let mut arr: Vec<_> = (0..10).map(|i| (pkt(i, i), i * 20)).collect();
        let mut d = pkt(10, 10);
        d.dtx = true;
        d.payload = vec![0];
        arr.push((d, 200));
        arr.extend((0..10).map(|k| (pkt(11 + k, 40 + k), (40 + k) * 20)));
        let mut d2 = pkt(21, 50);
        d2.dtx = true;
        arr.push((d2, 1000));
        let s: String = run(&mut jb, &arr, 60).into_iter().collect();
        assert_eq!(jb.stats.lost, 0, "{s}");
        assert_eq!(s.matches('F').count(), 22, "{s}");
        assert!(s.contains("SSSS"), "{s}");
    }

    #[test]
    fn outage_conceals_briefly_then_goes_silent_then_recovers() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut arr: Vec<_> = (0..10).map(|i| (pkt(i, i), i * 20)).collect();
        arr.extend((30..40).map(|i| (pkt(i, i), i * 20))); // 400 ms outage, seq gap
        let s: String = run(&mut jb, &arr, 50).into_iter().collect();
        let first_l = s.find('L').unwrap();
        assert_eq!(&s[first_l..first_l + 5], "LLLLL", "{s}");
        assert!(s[first_l..].contains('S'), "{s}");
        assert!(s.matches('F').count() >= 18, "{s}");
    }

    #[test]
    fn jitter_raises_target_and_late_packets_counted() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut arr = Vec::new();
        for i in 0..200u64 {
            let jit = if i % 5 == 0 { 70 } else { (i * 7) % 15 };
            arr.push((pkt(i, i), i * 20 + jit));
        }
        arr.sort_by_key(|a| a.1);
        run(&mut jb, &arr, 210);
        assert!(jb.target_ms() >= 80, "target {}", jb.target_ms());
        assert!(jb.stats.frames > 150);
        jb.push(pkt(0, 0), 5000);
        assert!(jb.stats.late >= 1);
        jb.push(pkt(500, 500), 5000);
        jb.push(pkt(500, 500), 5000);
        assert!(jb.stats.duplicate >= 1);
    }

    #[test]
    fn bounded_memory_and_reordering() {
        let mut jb = JitterBuffer::new(JitterConfig {
            max_packets: 8,
            ..Default::default()
        });
        for i in 0..100 {
            jb.push(pkt(i, i), 0);
        }
        assert!(jb.buf.0.len() <= 8);
        assert!(jb.stats.overflow >= 92);
        // Reordered pair still plays in order.
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let arr = [
            (pkt(0, 0), 0),
            (pkt(2, 2), 40),
            (pkt(1, 1), 45),
            (pkt(3, 3), 60),
            (pkt(4, 4), 80),
        ];
        let mut seqs = Vec::new();
        let mut i = 0;
        for t in 0..10u64 {
            while i < arr.len() && arr[i].1 <= t * 20 {
                jb.push(arr[i].0.clone(), arr[i].1);
                i += 1;
            }
            if let Playout::Frame(p) = jb.pop(t * 20) {
                seqs.push(p.ext_seq);
            }
        }
        assert_eq!(seqs, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn playout_delay_is_hard_bounded_after_long_gap() {
        // Playing normally, then 8 s of media missing while newer packets keep arriving on
        // time: playout must not walk the gap and trail by ~8 s; it re-anchors.
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut now = 0u64;
        let mut seq = 0u64;
        for _ in 0..50 {
            jb.push(pkt(seq, seq), now + 30);
            seq += 1;
            now += 20;
            jb.pop(now);
        }
        seq += 400; // 8 s of media never delivered (e.g. shed by a congested path)
        for _ in 0..100 {
            jb.push(pkt(seq, seq), now + 30);
            seq += 1;
            now += 20;
            jb.pop(now);
        }
        assert!(jb.stats.resyncs >= 1, "expected a resync");
        assert!(
            jb.level_ms() <= jb.cfg.max_delay_ms,
            "level {} ms",
            jb.level_ms()
        );
        assert!(matches!(
            jb.pop(now + 20),
            Playout::Frame(_) | Playout::Lost { .. }
        ));
    }

    /// Profile for audio over a reliable stream: rides out retransmission stalls.
    #[cfg(feature = "tsm")]
    fn stream_config() -> JitterConfig {
        JitterConfig {
            min_delay_ms: 20,
            max_delay_ms: 260,
            start_delay_ms: 40,
            max_packets: 96,
            max_plc_frames: 2,
            catchup: true,
            max_catchup_ms: 1200,
            max_hold_ms: 800,
        }
    }

    #[cfg(feature = "tsm")]
    fn catchup() -> JitterBuffer {
        JitterBuffer::new(JitterConfig {
            catchup: true,
            ..Default::default()
        })
    }

    /// Packets 0..60 sent every 20 ms over a 20 ms path; those sent in `stall` (ms)
    /// all arrive when the stall ends (a clump); `lost` never arrive.
    #[cfg(feature = "tsm")]
    fn stalled(stall: core::ops::Range<u64>, lost: &[u64]) -> Vec<(Packet, u64)> {
        let mut arr: Vec<_> = (0..60u64)
            .filter(|i| !lost.contains(i))
            .map(|i| {
                let sent = i * 20;
                let at = if stall.contains(&sent) {
                    stall.end
                } else {
                    sent + 20
                };
                (pkt(i, i), at)
            })
            .collect();
        arr.sort_by_key(|a| a.1);
        arr
    }

    #[cfg(feature = "tsm")]
    #[test]
    fn catchup_holds_through_a_stall_and_plays_the_clump() {
        let arr = stalled(400..700, &[]);
        let mut jb = catchup();
        let s: String = run(&mut jb, &arr, 90).into_iter().collect();
        // Every packet plays: none late, none lost, no resync, no trim.
        assert_eq!(jb.stats.frames, 60, "{s}");
        assert_eq!(
            (
                jb.stats.late,
                jb.stats.lost,
                jb.stats.resyncs,
                jb.stats.trimmed
            ),
            (0, 0, 0, 0),
            "{s}"
        );
        // The stall is held: concealed for max_plc_frames, then silent.
        assert!(s.contains("HHHS"), "{s}");
        // The clump left ~300 ms buffered; excess is whatever exceeds the adaptive target.
        let mut jb = catchup();
        run(&mut jb, &arr, 37);
        assert!(jb.level_ms() >= 260, "level {}", jb.level_ms());
        assert_eq!(jb.excess_ms(), jb.level_ms().saturating_sub(jb.target_ms));
        assert!(jb.excess_ms() >= 60, "excess {}", jb.excess_ms());

        // Without catch-up the stall is concealed ahead, then dropped (late or resync).
        let mut jb = JitterBuffer::new(JitterConfig::default());
        run(&mut jb, &arr, 90);
        assert!(jb.stats.frames < 60, "{:?}", jb.stats);
        assert_eq!(jb.excess_ms(), 0);
    }

    #[cfg(feature = "tsm")]
    #[test]
    fn catchup_merges_a_hold_with_packets_that_never_come() {
        // Packets 20..26 are lost: the hold covers their time, and playout resumes at 26
        // with the delay it had before (no extra latency for a burst loss).
        let arr = stalled(0..0, &[20, 21, 22, 23, 24, 25]);
        let mut jb = catchup();
        let mut level_before = 0;
        let mut i = 0;
        let mut kinds = String::new();
        for t in 0..64u64 {
            while i < arr.len() && arr[i].1 <= t * 20 {
                jb.push(arr[i].0.clone(), arr[i].1);
                i += 1;
            }
            kinds.push(match jb.pop(t * 20) {
                Playout::Frame(_) => 'F',
                Playout::Hold => 'H',
                Playout::Lost { .. } => 'L',
                _ => '.',
            });
            if t == 18 {
                level_before = jb.level_ms();
            }
            if t == 45 {
                assert_eq!(jb.level_ms(), level_before, "{kinds}");
            }
        }
        assert_eq!(jb.stats.frames, 54, "{kinds}");
        assert_eq!(jb.stats.merged + jb.stats.lost, 6, "{:?} {kinds}", jb.stats);
        assert!(jb.stats.merged >= 4, "{:?}", jb.stats);
        assert_eq!(jb.stats.late, 0);
    }

    #[cfg(feature = "tsm")]
    #[test]
    fn catchup_keeps_dtx_and_mute_gaps_silent() {
        // DTX: the sender says it stops; no hold at all.
        let mut jb = catchup();
        let mut arr: Vec<_> = (0..10).map(|i| (pkt(i, i), i * 20)).collect();
        let mut d = pkt(10, 10);
        d.dtx = true;
        arr.push((d, 200));
        arr.extend((0..10).map(|k| (pkt(11 + k, 40 + k), (40 + k) * 20)));
        let mut d2 = pkt(21, 50);
        d2.dtx = true;
        arr.push((d2, 1000));
        let s: String = run(&mut jb, &arr, 60).into_iter().collect();
        assert_eq!((jb.stats.held, jb.stats.lost), (0, 0), "{s}");
        // Mute (no DTX packet; the sequence stays contiguous across the timestamp jump):
        // concealment is bounded as before, and talk resumes at the target delay with
        // nothing to catch up.
        let mut jb = catchup();
        let mut arr: Vec<_> = (0..10).map(|i| (pkt(i, i), i * 20)).collect();
        arr.extend((0..20).map(|k| (pkt(10 + k, 60 + k), (60 + k) * 20)));
        let mut d = pkt(30, 80);
        d.dtx = true;
        arr.push((d, 1600));
        let mut excess = 0;
        let mut i = 0;
        for t in 0..90u64 {
            while i < arr.len() && arr[i].1 <= t * 20 {
                jb.push(arr[i].0.clone(), arr[i].1);
                i += 1;
            }
            jb.pop(t * 20);
            excess = excess.max(jb.excess_ms());
        }
        assert!(
            jb.stats.held <= jb.cfg.max_plc_frames as u64,
            "{:?}",
            jb.stats
        );
        assert_eq!(
            (jb.stats.merged, jb.stats.late, jb.stats.lost),
            (0, 0, 0),
            "{:?}",
            jb.stats
        );
        assert_eq!(jb.stats.frames, 31);
        assert!(excess <= 20, "excess {excess}");
    }

    #[test]
    fn a_late_packet_grows_the_delay_by_a_frame() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let pkt = |i: u64| Packet {
            ext_seq: i,
            timestamp: i * FRAME_TS,
            payload: vec![0; 10],
            dtx: false,
        };
        // Playout with no margin: each packet arrives just after its slot was popped.
        let mut now = 0;
        for i in 0..3 {
            jb.push(pkt(i), now);
            now += 20;
        }
        while !matches!(jb.pop(now), Playout::Lost { .. }) {
            now += 20;
        }
        let slot = jb.next_ts.unwrap() / FRAME_TS - 1; // just concealed
        jb.push(pkt(slot), now + 5);
        assert_eq!(jb.stats.late, 1);
        // The next packets are on time: the first pop stretches instead of playing, and
        // the delay is one frame larger from then on.
        jb.push(pkt(slot + 1), now + 10);
        jb.push(pkt(slot + 2), now + 15);
        assert_eq!(jb.pop(now + 20), Playout::Stretch);
        assert!(matches!(jb.pop(now + 40), Playout::Frame(p) if p.ext_seq == slot + 1));
        assert_eq!(jb.level_ms(), 20);
        assert_eq!(jb.stats.late_grows, 1);
        // A copy of a frame that already played does not grow it, whether a network
        // duplicate or a resend that lost the race with its original.
        jb.push(pkt(slot + 1), now + 45);
        assert_eq!(jb.stats.late, 2);
        assert!(matches!(jb.pop(now + 60), Playout::Frame(p) if p.ext_seq == slot + 2));
        assert_eq!(jb.stats.late_grows, 1);
        // Nor does a resend that arrives late (the NACK floor handles repair).
        jb.push_retransmit(pkt(slot - 1), now + 70);
        jb.push(pkt(slot + 3), now + 75);
        assert!(matches!(jb.pop(now + 80), Playout::Frame(p) if p.ext_seq == slot + 3));
        assert_eq!(jb.stats.late_grows, 1);
    }

    #[cfg(feature = "tsm")]
    #[test]
    fn stream_profile_recovers_300_600_800ms_stalls_in_order() {
        for stall_ms in [300u64, 600, 800] {
            let total = 100u64;
            let stall_start = 400u64;
            let stall_end = stall_start + stall_ms;
            let mut arr: Vec<_> = (0..total)
                .map(|i| {
                    let sent = i * 20;
                    let at = if (stall_start..stall_end).contains(&sent) {
                        stall_end
                    } else {
                        sent + 20
                    };
                    (pkt(i, i), at)
                })
                .collect();
            arr.sort_by_key(|a| a.1);

            let mut jb = JitterBuffer::new(stream_config());
            let mut played = Vec::new();
            let mut peak_excess = 0u32;
            let mut held_during = 0u64;
            let mut i = 0;
            let ticks = total + stall_ms / 20 + 20;
            for t in 0..ticks {
                let now = t * 20;
                while i < arr.len() && arr[i].1 <= now {
                    jb.push(arr[i].0.clone(), arr[i].1);
                    i += 1;
                }
                match jb.pop(now) {
                    Playout::Frame(p) => {
                        played.push(p.ext_seq);
                        if played.len() as u64 == total {
                            held_during = jb.stats.held;
                        }
                    }
                    Playout::Lost { .. } => panic!("unexpected loss for {stall_ms}ms stall"),
                    _ => {}
                }
                peak_excess = peak_excess.max(jb.excess_ms());
            }
            let expected: Vec<u64> = (0..total).collect();
            assert_eq!(played, expected, "stall {stall_ms}ms");
            assert_eq!(
                (
                    jb.stats.late,
                    jb.stats.lost,
                    jb.stats.resyncs,
                    jb.stats.trimmed,
                    jb.stats.merged,
                ),
                (0, 0, 0, 0, 0),
                "stall {stall_ms}ms: {:?}",
                jb.stats
            );
            assert!(held_during <= 2, "stall {stall_ms}ms held {held_during}");
            assert!(
                peak_excess >= (stall_ms as u32).saturating_sub(jb.cfg.max_delay_ms + 40),
                "stall {stall_ms}ms peak_excess {peak_excess}"
            );
            assert_eq!(jb.level_ms(), 0, "backlog must drain after talkspurt");
        }
    }

    #[cfg(feature = "tsm")]
    #[test]
    fn stream_profile_dtx_expiry_and_resync() {
        // DTX: no hold, no loss.
        let mut jb = JitterBuffer::new(stream_config());
        let mut arr: Vec<_> = (0..10).map(|i| (pkt(i, i), i * 20)).collect();
        let mut d = pkt(10, 10);
        d.dtx = true;
        d.payload = vec![0];
        arr.push((d, 200));
        arr.extend((0..10).map(|k| (pkt(11 + k, 40 + k), (40 + k) * 20)));
        let mut d2 = pkt(21, 50);
        d2.dtx = true;
        d2.payload = vec![0];
        arr.push((d2, 1000));
        let s: String = run(&mut jb, &arr, 60).into_iter().collect();
        assert_eq!((jb.stats.held, jb.stats.lost), (0, 0), "{s}");
        assert_eq!(jb.stats.frames, 22, "{s}");

        // 820 ms stall (> max_hold_ms 800 ms): hold expires to silence and re-anchors.
        let mut jb = JitterBuffer::new(stream_config());
        for i in 0..10u64 {
            jb.push(pkt(i, i), i * 20);
            jb.pop(i * 20);
        }
        // Drain remaining buffered frames so buffer empties.
        let mut now = 200u64;
        while matches!(jb.pop(now), Playout::Frame(_)) {
            now += 20;
        }
        // We just popped the first Hold slot (held == 1). Hold 39 more slots (total 40 = 800 ms),
        // then the 41st slot (820 ms) expires the hold and drops next_ts.
        assert_eq!(jb.stats.held, 1);
        for _ in 1..40 {
            now += 20;
            let p = jb.pop(now);
            assert!(matches!(p, Playout::Hold | Playout::Silence), "{p:?}");
        }
        assert!(jb.next_ts.is_some());
        now += 20;
        assert_eq!(jb.pop(now), Playout::Silence);
        assert!(jb.next_ts.is_none(), "hold must expire after 820 ms");

        // > max_delay_ms + max_catchup_ms (260 + 1200 = 1460 ms) ahead of playout: resync.
        let mut jb = JitterBuffer::new(stream_config());
        for i in 0..5u64 {
            jb.push(pkt(i, i), i * 20);
            jb.pop(i * 20);
        }
        // Push a packet 1560 ms ahead of next_ts.
        jb.push(pkt(78, 78), 200);
        let p = jb.pop(200);
        assert!(
            matches!(p, Playout::Frame(ref f) if f.ext_seq == 78),
            "{p:?}"
        );
        assert_eq!(jb.stats.resyncs, 1);
    }

    #[cfg(feature = "tsm")]
    #[test]
    fn mid_call_restart_caps_reprime_wait() {
        let mut jb = JitterBuffer::new(stream_config());
        // Feed >20 frames with ~160 ms jitter so target_ms climbs high (~180 ms).
        let mut now = 0u64;
        for i in 0..30u64 {
            let jitter = if i >= 27 { 160 } else { 0 };
            jb.push(pkt(i, i), i * 20 + jitter);
            jb.pop(now);
            now += 20;
        }
        assert!(jb.target_ms() >= 160, "target_ms={}", jb.target_ms());
        // Drain into an outage (> max_hold_ms) so next_ts resets to None while last_seq stays Some.
        while jb.next_ts.is_some() {
            jb.pop(now);
            now += 20;
        }
        // Post-stall packet arrives: resumes after at most 60 ms instead of waiting 180 ms.
        jb.push(pkt(30, 80), now);
        assert_eq!(jb.pop(now), Playout::Silence);
        assert_eq!(jb.pop(now + 20), Playout::Silence);
        assert_eq!(jb.pop(now + 40), Playout::Silence);
        assert!(matches!(jb.pop(now + 60), Playout::Frame(ref f) if f.ext_seq == 30));
    }

    #[test]
    fn bundled_jitter_window_decays_by_time() {
        let mut jb = JitterBuffer::new(JitterConfig {
            max_delay_ms: 200,
            max_packets: 96,
            ..JitterConfig::default()
        });
        // Feed 3-frame bundled packets arriving every 60 ms (3 frames * 20 ms), with an initial 160 ms spike.
        let mut seq = 0u64;
        let mut ts = 0u64;
        let mut now = 0u64;
        for b in 0..45u64 {
            for k in 0..3u64 {
                let jitter = if b == 2 && k >= 1 { 160 } else { 0 };
                jb.push(pkt(seq, ts), now + jitter);
                seq += 1;
                ts += 1;
            }
            if b == 10 {
                jb.pop(now);
                assert!(
                    jb.target_ms() >= 140,
                    "spike should raise target_ms={}",
                    jb.target_ms()
                );
            }
            now += 60;
        }
        // Spike was at arrival ~280 ms; after 45 bursts (now = 2700 ms > 2000 ms), only the 40 ms
        // bundle spread (+20 ms margin = 60 ms) remains, decayed completely instead of 6 s hold.
        jb.pop(now);
        assert!(
            jb.target_ms() <= 60,
            "expected spike decay after 2s wall time, got target_ms={}",
            jb.target_ms()
        );
    }

    #[test]
    fn burst_talkspurt_after_dtx_pause_does_not_resync_tail() {
        let mut jb = JitterBuffer::new(JitterConfig {
            min_delay_ms: 20,
            max_delay_ms: 100,
            start_delay_ms: 40,
            ..JitterConfig::default()
        });
        // Prime and play frame 0 so next_ts = 1, last_seq = Some(0).
        jb.push(pkt(0, 0), 0);
        assert_eq!(jb.pop(0), Playout::NotStarted);
        jb.push(pkt(1, 1), 20);
        assert_eq!(jb.pop(20), Playout::NotStarted);
        jb.push(pkt(2, 2), 40);
        assert!(matches!(jb.pop(40), Playout::Frame(p) if p.ext_seq == 0));

        // Burst-deliver talkspurt 1 tail (seq 3..5) plus talkspurt 2 (seq 6..9) after a
        // 250+ ms contiguous-sequence DTX pause (14 frames = 280 ms jump).
        for seq in 3..6u64 {
            jb.push(pkt(seq, seq), 60);
        }
        for k in 0..4u64 {
            jb.push(pkt(6 + k, 20 + k), 60);
        }

        // Talkspurt 1 tail must play in full without hard resync draining it.
        assert!(jb.level_ms() <= 100, "level_ms={}", jb.level_ms());
        let mut played_tail = Vec::new();
        for t in 0..5u64 {
            if let Playout::Frame(p) = jb.pop(60 + t * 20) {
                played_tail.push(p.ext_seq);
            }
        }
        assert_eq!(played_tail, vec![1, 2, 3, 4, 5]);
        assert_eq!(jb.stats.resyncs, 0);
        assert_eq!(jb.stats.lost, 0);
        // After talkspurt 1 ends, the contiguous DTX jump re-anchors with Silence.
        assert_eq!(jb.pop(160), Playout::Silence);
        assert!(jb.next_ts.is_none());
    }

    #[test]
    fn trim_requires_following_frame_and_keeps_last_seq_contiguous() {
        let mut jb = JitterBuffer::new(JitterConfig {
            min_delay_ms: 20,
            max_delay_ms: 100,
            start_delay_ms: 40,
            ..JitterConfig::default()
        });
        // Prime and play frame 0 so next_ts = 1, last_seq = Some(0).
        for i in 0..3u64 {
            jb.push(pkt(i, i), i * 20);
        }
        assert!(matches!(jb.pop(40), Playout::Frame(p) if p.ext_seq == 0));

        // Now place a loss gap right after frame 1 (frame 2 absent, frames 3..10 present)
        // so level_ms() far exceeds target_ms + 60.
        let mut jb2 = JitterBuffer::new(JitterConfig {
            min_delay_ms: 20,
            max_delay_ms: 100,
            start_delay_ms: 40,
            ..JitterConfig::default()
        });
        jb2.push(pkt(0, 0), 0);
        jb2.push(pkt(1, 1), 20);
        assert!(matches!(jb2.pop(40), Playout::Frame(p) if p.ext_seq == 0));
        // Frame 2 is missing; frames 3..10 push level_ms well over target_ms + 60 (100 ms).
        for seq in 3..10u64 {
            jb2.push(pkt(seq, seq), 40);
        }
        assert!(jb2.level_ms() > jb2.target_ms() + 60);
        assert_eq!(jb2.stats.trimmed, 0);
        // Must play frame 1, NOT discard it and return Playout::Lost.
        let out = jb2.pop(60);
        assert!(
            matches!(out, Playout::Frame(ref p) if p.ext_seq == 1),
            "expected playable frame 1, got {out:?}"
        );
        assert_eq!(jb2.stats.trimmed, 0);
        assert_eq!(jb2.last_seq, Some(1));

        // Also verify when frame 2 IS present and trim fires, next playable frame plays
        // and last_seq advances contiguously to the played frame.
        jb.push(pkt(3, 3), 60);
        jb.push(pkt(4, 4), 60);
        jb.push(pkt(5, 5), 60);
        jb.push(pkt(6, 6), 60);
        jb.push(pkt(7, 7), 60);
        jb.push(pkt(8, 8), 60);
        assert!(jb.level_ms() > jb.target_ms() + 60);
        let out = jb.pop(60);
        assert!(
            matches!(out, Playout::Frame(ref p) if p.ext_seq == 2),
            "expected frame 2 after trimming frame 1, got {out:?}"
        );
        assert_eq!(jb.stats.trimmed, 1);
        assert_eq!(jb.last_seq, Some(2));
    }

    #[test]
    fn hard_resync_stops_at_dtx_talkspurt_boundary() {
        let mut jb = JitterBuffer::new(JitterConfig {
            min_delay_ms: 20,
            max_delay_ms: 100,
            start_delay_ms: 40,
            ..JitterConfig::default()
        });
        // Prime talkspurt 1 within the 200 ms hard bound, then exceed it before talkspurt 2.
        for i in 0..=9u64 {
            jb.push(pkt(i, i), 0);
        }
        assert!(matches!(jb.pop(40), Playout::Frame(p) if p.ext_seq == 0));
        jb.push(pkt(10, 10), 0);
        jb.push(pkt(11, 11), 0);

        // Append talkspurt 2 after a contiguous-sequence DTX timestamp jump (+1000 ms = 50 frames).
        let future_ts = 11 + 50;
        jb.push(pkt(12, future_ts), 10);
        jb.push(pkt(13, future_ts + 1), 10);

        // Hard resync triggers on talkspurt 1 (220 ms > 200 ms), and MUST re-anchor within
        // talkspurt 1 instead of wiping it and jumping across the DTX boundary to future_ts.
        let out = jb.pop(60);
        match out {
            Playout::Frame(p) => {
                assert!(
                    p.timestamp <= 1_000_000 + 11 * FRAME_TS,
                    "hard resync jumped across DTX boundary to ts={} (seq={})",
                    p.timestamp,
                    p.ext_seq
                );
                assert!(p.ext_seq >= 1, "expected resync to advance past frame 0");
            }
            other => panic!("expected Frame within talkspurt 1, got {other:?}"),
        }
        assert_eq!(jb.stats.resyncs, 1);
        // Talkspurt 2 packets must still be preserved after the DTX gap.
        assert!(jb
            .buffered_packet(1_000_000 + future_ts * FRAME_TS)
            .is_some());
        assert!(jb
            .buffered_packet(1_000_000 + (future_ts + 1) * FRAME_TS)
            .is_some());
    }

    #[test]
    fn dtx_does_not_stretch_and_lost_onset_emits_lost() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.set_floor_ms(80);
        let dtx_pkt = |seq: u64, i: u64| Packet {
            ext_seq: seq,
            timestamp: 1_000 + i * FRAME_TS,
            payload: alloc::vec![0],
            dtx: true,
        };
        jb.push(dtx_pkt(1, 0), 0);
        // Play first DTX frame past prime window.
        assert!(matches!(jb.pop(100), Playout::Frame(_)));
        // Next DTX frame must NOT trigger runaway Playout::Stretch even with floor_ms=80.
        jb.push(dtx_pkt(2, 1), 110);
        assert!(matches!(jb.pop(120), Playout::Frame(_)));
        // Lose seq 3 (first voiced packet after DTX) and arrive seq 4 -> emit Lost, not Silence.
        jb.push(
            Packet {
                ext_seq: 4,
                timestamp: 1_000 + 3 * FRAME_TS,
                payload: alloc::vec![0xaa; 40],
                dtx: false,
            },
            140,
        );
        assert!(matches!(jb.pop(140), Playout::Lost { .. }));
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn speech_restart_respects_whole_frames_and_ordered_stalls() {
        for (ordered, jitter, wait) in [(false, 10, 40), (true, 10, 60), (true, 100, 120)] {
            let mut jb = JitterBuffer::new(JitterConfig::default());
            jb.set_ordered(ordered);
            let mut now = 0;
            let mut arrival = 0;
            for seq in 0..30 {
                arrival = arrival.max(20 * seq + if seq == 16 { jitter } else { 0 });
                while now < arrival {
                    jb.pop_tsm(now, 0);
                    now += 20;
                }
                let mut p = pkt(seq, seq);
                p.dtx = seq == 29;
                jb.push(p, arrival);
            }
            for now in (now..1000).step_by(20) {
                jb.pop_tsm(now, 0);
            }
            jb.push(pkt(30, 80), 1600);
            for t in (0..wait).step_by(20) {
                assert_eq!(
                    jb.pop_tsm(1600 + t, 0).0,
                    Playout::Silence,
                    "ordered={ordered} jitter={jitter} t={t}"
                );
            }
            assert!(
                matches!(jb.pop_tsm(1600 + wait, 0).0, Playout::Frame(_)),
                "ordered={ordered} jitter={jitter} wait={wait}"
            );
        }
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn ordered_stream_compresses_after_jitter_subsides() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.set_ordered(true);
        // Prime with 8 queued frames (160 ms) while target_ms is at start_delay_ms (40 ms).
        for i in 0..8u64 {
            jb.push(pkt(i, i), i * 20);
        }
        let mut compressed = false;
        for step in 0..40u64 {
            let now = 160 + step * 20;
            jb.push(pkt(8 + step, 8 + step), now);
            if jb.pop_tsm(now, 0).1 == TimeScale::Compress {
                compressed = true;
                break;
            }
        }
        assert!(
            compressed,
            "expected ordered stream to compress excess cushion once target <= start_delay_ms"
        );
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn set_ordered_rides_out_tcp_hol_stalls_without_late_drops() {
        for stall_ms in [340u64, 480, 600, 780] {
            let mut jb = JitterBuffer::new(JitterConfig::default());
            jb.set_ordered(true);
            let total = 80u64;
            let mut arr: Vec<(Packet, u64)> = (0..total)
                .map(|i| {
                    let sent = i * 20;
                    let at = if (400..400 + stall_ms).contains(&sent) {
                        400 + stall_ms + 20
                    } else {
                        sent + 20
                    };
                    (pkt(i, i), at)
                })
                .collect();
            arr.sort_by_key(|a| (a.1, a.0.ext_seq));
            let mut idx = 0usize;
            for t in 0..(total + 60) {
                let now = t * 20;
                while idx < arr.len() && arr[idx].1 <= now {
                    jb.push(arr[idx].0.clone(), arr[idx].1);
                    idx += 1;
                }
                let _ = jb.pop_tsm(now, 0);
            }
            assert_eq!(jb.stats.frames, total, "stall={stall_ms}ms: {:?}", jb.stats);
            assert_eq!(
                (
                    jb.stats.late,
                    jb.stats.lost,
                    jb.stats.resyncs,
                    jb.stats.overflow
                ),
                (0, 0, 0, 0),
                "stall={stall_ms}ms: {:?}",
                jb.stats
            );
        }
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn ordered_stall_past_hold_cap_drops_once_and_recovers() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.set_ordered(true);
        let stall_start = 400u64;
        let stall_ms = 1000u64;
        let total = 120u64;
        let mut arr: Vec<(Packet, u64)> = (0..total)
            .map(|i| {
                let sent = i * 20;
                let at = if (stall_start..stall_start + stall_ms).contains(&sent) {
                    stall_start + stall_ms + 20
                } else {
                    sent + 20
                };
                (pkt(i, i), at)
            })
            .collect();
        arr.sort_by_key(|a| (a.1, a.0.ext_seq));
        let mut idx = 0usize;
        let mut played_seqs = Vec::new();
        for t in 0..(total + 80) {
            let now = t * 20;
            while idx < arr.len() && arr[idx].1 <= now {
                jb.push(arr[idx].0.clone(), arr[idx].1);
                idx += 1;
            }
            if let (Playout::Frame(p), _) = jb.pop_tsm(now, 0) {
                played_seqs.push(p.ext_seq);
            }
        }
        let hold_frames = (jb.cfg.max_hold_ms / 20) as u64;
        assert_eq!(jb.stats.late, hold_frames, "{:?}", jb.stats);
        assert_eq!(jb.stats.resyncs, 0, "{:?}", jb.stats);
        assert_eq!(jb.stats.overflow, 0, "{:?}", jb.stats);
        assert_eq!(jb.stats.frames + jb.stats.late, total, "{:?}", jb.stats);
        let post_stall_start = (stall_start + stall_ms) / 20;
        for seq in post_stall_start..total {
            assert!(
                played_seqs.contains(&seq),
                "missing post-stall seq {seq} (stats={:?})",
                jb.stats
            );
        }
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn ordered_back_to_back_stalls_stay_under_packet_cap() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.set_ordered(true);
        let total = 150u64;
        let mut arr: Vec<(Packet, u64)> = (0..total)
            .map(|i| {
                let sent = i * 20;
                let at = if (400..1100).contains(&sent) {
                    1120
                } else if (1300..2000).contains(&sent) {
                    2020
                } else {
                    sent + 20
                };
                (pkt(i, i), at)
            })
            .collect();
        arr.sort_by_key(|a| (a.1, a.0.ext_seq));
        let mut idx = 0usize;
        for t in 0..(total + 100) {
            let now = t * 20;
            while idx < arr.len() && arr[idx].1 <= now {
                jb.push(arr[idx].0.clone(), arr[idx].1);
                idx += 1;
            }
            let _ = jb.pop_tsm(now, 0);
        }
        assert_eq!(jb.stats.frames, total, "{:?}", jb.stats);
        assert_eq!(
            (
                jb.stats.late,
                jb.stats.lost,
                jb.stats.resyncs,
                jb.stats.overflow
            ),
            (0, 0, 0, 0),
            "{:?}",
            jb.stats
        );
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn set_ordered_round_trip_restores_unordered_bounds() {
        let defaults = JitterConfig::default();
        let mut jb = JitterBuffer::new(defaults.clone());
        jb.set_ordered(true);
        jb.set_ordered(false);

        assert!(!jb.cfg.catchup);
        assert_eq!(jb.cfg.min_delay_ms, defaults.min_delay_ms);
        assert_eq!(jb.cfg.start_delay_ms, defaults.start_delay_ms);
        assert_eq!(jb.cfg.max_delay_ms, defaults.max_delay_ms);
        assert_eq!(jb.cfg.max_catchup_ms, defaults.max_catchup_ms);
        assert_eq!(jb.cfg.max_hold_ms, defaults.max_hold_ms);

        let mut fresh = JitterBuffer::new(defaults);
        let mut now = 0u64;
        let mut seq = 0u64;
        for _ in 0..50 {
            jb.push(pkt(seq, seq), now + 30);
            fresh.push(pkt(seq, seq), now + 30);
            seq += 1;
            now += 20;
            jb.pop(now);
            fresh.pop(now);
        }
        seq += 400;
        for _ in 0..100 {
            jb.push(pkt(seq, seq), now + 30);
            fresh.push(pkt(seq, seq), now + 30);
            seq += 1;
            now += 20;
            jb.pop(now);
            fresh.pop(now);
        }
        assert_eq!(jb.stats.resyncs, fresh.stats.resyncs);
        assert!(jb.stats.resyncs >= 1);
        assert_eq!(jb.level_ms(), fresh.level_ms());
        assert!(jb.level_ms() <= jb.cfg.max_delay_ms);
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn set_ordered_false_mid_stall_preserves_held_for_merge() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        assert!(jb.set_ordered(true));
        for i in 0..5u64 {
            jb.push(pkt(i, i), i * 20);
            let _ = jb.pop_tsm(i * 20, 0);
        }
        // Stall: drain buffered packets until the jitter buffer starts holding.
        let mut now = 100u64;
        while jb.held < 3 {
            let _ = jb.pop_tsm(now, 0);
            now += 20;
        }
        let held_before = jb.held;
        assert!(held_before >= 3);

        // Switching ordered -> unordered mid-stall must keep held frames so the next
        // arriving packet merges instead of concealing those slots again.
        assert!(jb.set_ordered(false));
        assert_eq!(jb.held, held_before);

        let resume_idx = (jb.next_ts.unwrap() - 1_000_000) / FRAME_TS + held_before as u64;
        jb.push(pkt(resume_idx, resume_idx), now);
        let (p, _) = jb.pop_tsm(now, 0);
        assert!(
            matches!(p, Playout::Frame(_)),
            "expected merged frame, got {p:?}"
        );
        assert_eq!(jb.stats.merged, held_before as u64);
    }

    #[test]
    fn pop_tsm_clean_passthrough_dtx_prime_starved_resume_and_path_change() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let speech = |seq: u64, i: u64| Packet {
            ext_seq: seq,
            timestamp: 50_000 + i * FRAME_TS,
            payload: alloc::vec![0xbb; 40],
            dtx: false,
        };

        // Clean stream: post-pop cushion (20..40 ms) stays strictly Normal with zero TSM,
        // even while target_ms settles from start_delay_ms = 40 -> 20 ms.
        let mut steady_ticks = 0usize;
        for i in 0..30u64 {
            let t = i * 20;
            jb.push(speech(i, i), t);
            let (p, scale) = jb.pop_tsm(t, 0);
            if matches!(p, Playout::Frame(_)) {
                assert_eq!(scale, TimeScale::Normal, "unexpected TSM at tick {i}");
                if i >= 20 {
                    steady_ticks += 1;
                }
            }
        }
        assert!(steady_ticks >= 10);

        // Intentional DTX restart on clean link (target_ms = 20 ms) keeps 40 ms cushion.
        jb.push(
            Packet {
                ext_seq: 30,
                timestamp: 50_000 + 30 * FRAME_TS,
                payload: alloc::vec![0],
                dtx: true,
            },
            600,
        );
        // Drain frame 29, pop DTX frame 30, then pop empty silence slot so next_ts = None.
        let _ = jb.pop_tsm(600, 0);
        let _ = jb.pop_tsm(620, 0);
        let _ = jb.pop_tsm(640, 0);
        jb.push(speech(31, 40), 800);
        assert!(matches!(
            jb.pop_tsm(800, 0),
            (Playout::Silence, TimeScale::Normal)
        ));
        assert!(matches!(
            jb.pop_tsm(820, 0),
            (Playout::Silence, TimeScale::Normal)
        ));
        assert!(matches!(
            jb.pop_tsm(840, 0),
            (Playout::Frame(_), TimeScale::Normal)
        ));

        // On jittery/lossy links (floor_ms = 80 ms), DTX restart preserves learned 80 ms target.
        jb.push(
            Packet {
                ext_seq: 32,
                timestamp: 50_000 + 41 * FRAME_TS,
                payload: alloc::vec![0],
                dtx: true,
            },
            840,
        );
        let _ = jb.pop_tsm(840, 0);
        let _ = jb.pop_tsm(860, 0);
        jb.set_floor_ms(80);
        jb.push(speech(33, 50), 900);
        assert!(matches!(
            jb.pop_tsm(900, 0),
            (Playout::Silence, TimeScale::Normal)
        ));
        assert!(matches!(
            jb.pop_tsm(960, 0),
            (Playout::Silence, TimeScale::Normal)
        ));
        assert!(matches!(
            jb.pop_tsm(980, 0),
            (Playout::Frame(_), TimeScale::Normal)
        ));
        jb.set_floor_ms(0);

        // Force unplanned starvation/outage transition -> next packet primes 40 ms cushion.
        for t in (1_000..1_340).step_by(20) {
            let _ = jb.pop_tsm(t, 0);
        }
        assert!(jb.starved);
        jb.push(speech(50, 69), 1_340);
        assert!(matches!(
            jb.pop_tsm(1_340, 0),
            (Playout::Silence, TimeScale::Normal)
        ));
        assert!(matches!(
            jb.pop_tsm(1_360, 0),
            (Playout::Silence, TimeScale::Normal)
        ));
        assert!(matches!(jb.pop_tsm(1_380, 0), (Playout::Frame(_), _)));
        assert!(!jb.starved);

        // Expand/compress deadband + IIR persistence filter around target_ms = 80 (floor):
        // post-pop cushion <= 65 is Expand; a single-tick burst spike does NOT Compress,
        // while sustained excess above the 25 ms margin does.
        jb.set_floor_ms(80);
        jb.push(speech(51, 70), 1_400);
        jb.push(speech(52, 71), 1_400);
        let (_, scale_expand) = jb.pop_tsm(1_400, 0); // cushion 20 <= 80 - 15
        assert_eq!(scale_expand, TimeScale::Expand);

        // Push a steady 100 ms post-pop cushion (6 frames total = 120 pre-pop -> 100 post-pop).
        for seq in 53..58u64 {
            jb.push(speech(seq, 72 + (seq - 53)), 1_420);
        }
        let (_, scale_normal) = jb.pop_tsm(1_420, 0);
        assert_eq!(scale_normal, TimeScale::Normal);

        // Single-tick spike (140 ms post-pop) must NOT immediately Compress while IIR lags.
        for seq in 58..61u64 {
            jb.push(speech(seq, 77 + (seq - 58)), 1_440);
        }
        let (_, scale_spike) = jb.pop_tsm(1_440, 0);
        assert_eq!(scale_spike, TimeScale::Normal);

        // Sustained excess eventually triggers compression.
        let mut compressed = false;
        for (next_seq, step) in (61u64..).zip(1..20u64) {
            jb.push(speech(next_seq, 77 + (next_seq - 58)), 1_440 + step * 20);
            if jb.pop_tsm(1_440 + step * 20, 0).1 == TimeScale::Compress {
                compressed = true;
                break;
            }
        }
        assert!(compressed, "expected Compress after sustained excess");

        // Path change resets owner floor & delay estimator while preserving buffered packets.
        jb.on_path_changed();
        assert_eq!(jb.floor_ms, 0);
        assert_eq!(jb.filtered_cushion_q3, 0);
        assert!(jb.level_ms() > 0);
        assert!(matches!(jb.pop_tsm(1_920, 0), (Playout::Frame(_), _)));
    }

    #[test]
    fn four_frame_empty_buffer_burst_conceals_without_starving() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut arr: Vec<_> = (0..6u64).map(|i| (pkt(i, i), i * 20)).collect();
        arr.extend((10..15u64).map(|i| (pkt(i, i), i * 20)));
        let s: String = run(&mut jb, &arr, 20).into_iter().collect();
        let first_l = s.find('L').unwrap();
        assert_eq!(&s[first_l..first_l + 4], "LLLL", "{s}");
        assert!(
            !s[first_l..].contains('S'),
            "4-frame burst must not hard-silence: {s}"
        );
        assert!(jb.stats.frames >= 10, "{s}");
    }

    #[test]
    fn one_extra_packet_at_the_compression_threshold_preserves_speech() {
        let mut jb = JitterBuffer::new(JitterConfig {
            start_delay_ms: 20,
            ..JitterConfig::default()
        });
        for i in 0..3 {
            jb.push(pkt(i, i), i * 20);
        }
        jb.pop_tsm(40, 0);
        jb.push(pkt(3, 3), 60);
        assert_eq!(jb.pop_tsm(60, 0).1, TimeScale::Normal);
        jb.push(pkt(4, 4), 80);
        jb.push(pkt(5, 5), 80);
        assert_eq!(jb.pop_tsm(80, 0).1, TimeScale::Normal);
    }

    #[test]
    fn zero_cushion_keeps_iir_debounce_armed_against_single_burst() {
        let speech = |seq: u64, slot: u64| Packet {
            ext_seq: seq,
            timestamp: slot * FRAME_TS,
            payload: vec![seq as u8],
            dtx: false,
        };
        let mut jb = JitterBuffer::new(JitterConfig {
            start_delay_ms: 20,
            ..JitterConfig::default()
        });
        // Prime with frame 0, then pop frame 1 with nothing behind it so the IIR
        // initializes to a real 0 ms cushion sample.
        jb.push(speech(0, 0), 0);
        assert!(matches!(jb.pop_tsm(20, 0), (Playout::Frame(_), _)));
        jb.push(speech(1, 1), 40);
        assert!(matches!(jb.pop_tsm(40, 0), (Playout::Frame(_), _)));
        assert!(jb.filtered_cushion_init);
        assert_eq!(jb.filtered_cushion_q3, 0);

        // A single 4-frame burst arrives (80 ms post-pop > start_delay 20 + 25),
        // but IIR must debounce instead of firing Compress on the first burst tick.
        for i in 2..=6u64 {
            jb.push(speech(i, i), 60);
        }
        let (p2, scale) = jb.pop_tsm(60, 0);
        assert!(matches!(p2, Playout::Frame(_)));
        assert_eq!(
            scale,
            TimeScale::Normal,
            "single burst after zero cushion must be debounced by IIR"
        );
    }

    #[test]
    fn clean_jittered_stream_does_not_fire_spurious_tsm() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut now = 0u64;
        let mut next_seq = 0u64;
        let mut next_slot = 0u64;
        let mut pending: Vec<(u64, Packet)> = Vec::new();
        let mut expands = 0usize;
        let mut compresses = 0usize;
        for tick in 0..120u64 {
            // Re-anchor after a DTX pause mid-run as well.
            if tick == 60 {
                pending.clear();
                let mut dtx = pkt(next_seq, next_slot);
                dtx.dtx = true;
                jb.push(dtx, now);
                next_seq += 1;
                next_slot += 10;
                for k in 0..12 {
                    let _ = jb.pop_tsm(now + k * 20, 0);
                }
                now += 240;
            }
            let jitter = (tick * 3) % 9; // 0..8 ms clean arrival jitter
            if !(60..62).contains(&tick) {
                pending.push((now + jitter, pkt(next_seq, next_slot)));
                next_seq += 1;
                next_slot += 1;
            }
            pending.sort_by_key(|(arr, _)| *arr);
            let mut i = 0;
            while i < pending.len() {
                if pending[i].0 <= now {
                    let (arr, p) = pending.remove(i);
                    jb.push(p, arr);
                } else {
                    i += 1;
                }
            }
            let (_, scale) = jb.pop_tsm(now, 0);
            if scale == TimeScale::Expand {
                expands += 1;
            } else if scale == TimeScale::Compress {
                compresses += 1;
            }
            now += 20;
        }
        assert_eq!(expands, 0, "unexpected Expand on clean jittered stream");
        assert_eq!(
            compresses, 0,
            "unexpected Compress on clean jittered stream"
        );
    }

    #[test]
    fn single_tick_dip_is_debounced_before_expand() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.set_floor_ms(100);
        // Build a healthy cushion (post-pop 80 ms == goal_cushion_ms 80 ms).
        for i in 0..6u64 {
            jb.push(pkt(i, i), i * 20);
        }
        assert_eq!(jb.pop_tsm(100, 0).1, TimeScale::Normal);
        assert_eq!(jb.pop_tsm(120, 0).1, TimeScale::Normal);
        // Single-tick dip to low post-pop cushion while filtered_ms stays high.
        assert_eq!(jb.pop_tsm(140, 0).1, TimeScale::Normal);
        // Sustained deficit with floor_ms eventually triggers Expand.
        let mut expanded = false;
        for step in 0..15u64 {
            jb.push(pkt(6 + step, 6 + step), 160 + step * 20);
            if jb.pop_tsm(160 + step * 20, 0).1 == TimeScale::Expand {
                expanded = true;
                break;
            }
        }
        assert!(expanded, "expected Expand after sustained floor deficit");
    }

    #[test]
    fn seven_frame_burst_loss_conceals_without_starving() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut arr: Vec<_> = (0..6u64).map(|i| (pkt(i, i), i * 20)).collect();
        arr.extend((13..18u64).map(|i| (pkt(i, i), i * 20)));
        let s: String = run(&mut jb, &arr, 24).into_iter().collect();
        let first_l = s.find('L').expect("expected loss run");
        assert_eq!(&s[first_l..first_l + 7], "LLLLLLL", "{s}");
        assert!(!jb.starved);
    }

    #[test]
    fn played_mask_resets_on_unaligned_timestamp_jump() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.push(pkt(1, 0), 0);
        jb.push(pkt(2, 1), 20);
        let mut unaligned = pkt(3, 2);
        unaligned.timestamp += FRAME_TS / 2;
        jb.push(unaligned, 40);
        assert!(matches!(jb.take(1_000_000), Playout::Frame(_)));
        assert!(matches!(jb.take(1_000_000 + FRAME_TS), Playout::Frame(_)));
        assert_eq!(jb.played_mask, 0b11);
        let unaligned_ts = 1_000_000 + 2 * FRAME_TS + FRAME_TS / 2;
        assert!(matches!(jb.take(unaligned_ts), Playout::Frame(_)));
        assert_eq!(jb.played_mask, 1);
    }

    #[test]
    fn pop_tsm_max_delay_below_20ms_does_not_panic() {
        let mut jb = JitterBuffer::new(JitterConfig {
            min_delay_ms: 0,
            max_delay_ms: 10,
            start_delay_ms: 10,
            ..JitterConfig::default()
        });
        let mut dtx = pkt(1, 0);
        dtx.dtx = true;
        jb.push(dtx, 0);
        assert!(matches!(jb.pop_tsm(20, 0).0, Playout::Frame(_)));
        assert!(matches!(jb.pop_tsm(40, 0).0, Playout::Silence));
        jb.push(pkt(2, 4), 100);
        let _ = jb.pop_tsm(100, 0);
        assert!(matches!(jb.pop_tsm(120, 0).0, Playout::Frame(_)));
    }

    #[test]
    fn advance_caps_plc_run_behind_future_buffered_packet() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        for i in 0..4u64 {
            jb.push(pkt(i, i), i * 20);
        }
        assert!(matches!(jb.pop(40), Playout::Frame(_)));
        assert!(matches!(jb.pop(60), Playout::Frame(_)));
        assert!(matches!(jb.pop(80), Playout::Frame(_)));
        assert!(matches!(jb.pop(100), Playout::Frame(_)));
        // 12-frame gap (240 ms) stays under the 300 ms resync bound.
        jb.push(pkt(16, 16), 120);
        let mut lost = 0u32;
        let mut silence = 0u32;
        let mut got_16 = false;
        for step in 0..16u64 {
            match jb.pop(120 + step * 20) {
                Playout::Lost { .. } => lost += 1,
                Playout::Silence => silence += 1,
                Playout::Frame(p) if p.ext_seq == 16 => {
                    got_16 = true;
                    break;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(got_16);
        assert_eq!(lost, jb.cfg.max_plc_frames);
        assert!(silence >= 4);
    }

    #[test]
    fn push_redundant_initializes_startup_clock_on_pop() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        assert!(jb.push_redundant(pkt(0, 0)));
        assert_eq!(jb.pop(100), Playout::NotStarted);
        assert!(matches!(jb.pop(140), Playout::Frame(p) if p.ext_seq == 0));
    }

    #[test]
    fn grow_resets_on_resync_dtx_and_starvation() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.push(pkt(0, 0), 0);
        jb.push(pkt(1, 1), 20);
        jb.push(pkt(2, 2), 40);
        assert!(matches!(jb.pop(40), Playout::Frame(_)));
        assert!(matches!(jb.pop(60), Playout::Frame(_)));
        jb.grow = true;
        jb.push(pkt(30, 30), 80);
        assert!(matches!(jb.pop(80), Playout::Frame(_)));
        assert!(!jb.grow, "hard resync must clear grow");

        jb.grow = true;
        jb.push(pkt(31, 35), 100);
        assert_eq!(jb.pop(100), Playout::Silence);
        assert!(!jb.grow, "contiguous DTX gap must clear grow");

        jb.push(pkt(32, 36), 120);
        assert!(matches!(jb.pop(180), Playout::Frame(_)));
        assert!(matches!(jb.pop(200), Playout::Frame(_)));
        jb.grow = true;
        for step in 0..10u64 {
            let _ = jb.pop(220 + step * 20);
        }
        assert!(jb.starved);
        assert!(!jb.grow, "starvation must clear grow");
    }

    #[test]
    fn starvation_rejects_delayed_retransmit_of_concealed_frame() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.push(pkt(0, 0), 0);
        jb.push(pkt(1, 1), 20);
        assert!(matches!(jb.pop(40), Playout::Frame(_)));
        assert!(matches!(jb.pop(60), Playout::Frame(_)));
        for step in 0..8u64 {
            assert!(matches!(jb.pop(80 + step * 20), Playout::Lost { .. }));
        }
        assert_eq!(jb.pop(240), Playout::Silence);
        assert!(jb.starved);
        let first_concealed = pkt(2, 2);
        assert!(!jb.accepts(first_concealed.timestamp));
        jb.push_retransmit(first_concealed, 260);
        assert_eq!(jb.pop(260), Playout::Silence);
        assert_eq!(jb.stats.late, 1);
    }

    #[test]
    fn startup_burst_resolves_backlog_before_first_frame() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        for seq in 0..17u64 {
            jb.push(pkt(seq, seq), 0);
        }
        let first_seq = match jb.pop(0) {
            Playout::Frame(f) => f.ext_seq,
            _ => panic!("expected first frame"),
        };
        assert_eq!(jb.stats.resyncs, 1);
        jb.push(pkt(17, 17), 20);
        let second_seq = match jb.pop(20) {
            Playout::Frame(f) => f.ext_seq,
            _ => panic!("expected second frame"),
        };
        assert_eq!(
            second_seq,
            first_seq + 1,
            "startup burst must not emit frame 0 then skip ahead on pop 2"
        );
    }

    #[test]
    fn early_startup_requires_contiguous_audio() {
        let mut jb = JitterBuffer::new(JitterConfig {
            start_delay_ms: 40,
            ..JitterConfig::default()
        });
        jb.push(pkt(0, 0), 0);
        jb.push(pkt(2, 2), 0);
        assert_eq!(jb.pop(0), Playout::NotStarted);
        jb.push(pkt(1, 1), 20);
        assert!(matches!(jb.pop(20), Playout::Frame(p) if p.ext_seq == 0));
        assert!(matches!(jb.pop(40), Playout::Frame(p) if p.ext_seq == 1));
    }

    #[test]
    #[cfg(feature = "tsm")]
    fn dtx_restart_absorbs_arrival_hitch() {
        for (ordered, hitch_ms) in [(false, 40u64), (true, 60u64)] {
            let mut jb = JitterBuffer::new(JitterConfig::default());
            jb.set_ordered(ordered);
            for seq in 0..30u64 {
                let mut p = pkt(seq, seq);
                p.dtx = seq == 29;
                jb.push(p, seq * 20);
                let _ = jb.pop_tsm(seq * 20, 0);
            }
            for t in (600..1_000).step_by(20) {
                let _ = jb.pop_tsm(t, 0);
            }
            let base_slot = 50u64;
            let mut now = 1_000u64;
            let mut pending: Vec<(u64, Packet)> = Vec::new();
            for k in 0..15u64 {
                let arr = 1_000 + k * 20 + if k >= 3 { hitch_ms } else { 0 };
                pending.push((arr, pkt(30 + k, base_slot + k)));
            }
            let mut idx = 0usize;
            while jb.stats.frames < 45 && now < 2_000 {
                while idx < pending.len() && pending[idx].0 <= now {
                    jb.push(pending[idx].1.clone(), pending[idx].0);
                    idx += 1;
                }
                let _ = jb.pop_tsm(now, 0);
                now += 20;
            }
            assert_eq!(
                jb.stats.lost, 0,
                "ordered={ordered} hitch={hitch_ms}: {:?}",
                jb.stats
            );
            assert_eq!(
                jb.stats.held, 0,
                "ordered={ordered} hitch={hitch_ms}: {:?}",
                jb.stats
            );
            assert_eq!(
                jb.stats.frames, 45,
                "ordered={ordered} hitch={hitch_ms}: {:?}",
                jb.stats
            );
        }
    }

    #[test]
    fn subframe_contiguous_ts_shift_and_slip_preserve_audio() {
        for (shift, permanent, buffered) in [
            (1i64, true, false),
            (-1i64, true, false),
            (1i64, false, false),
            (-1i64, false, false),
            (-1i64, false, true),
            (-1i64, true, true),
        ] {
            let mut jb = JitterBuffer::new(JitterConfig::default());
            for seq in 0..60u64 {
                let mut p = pkt(seq, seq);
                let off = if permanent {
                    if seq >= 25 {
                        shift
                    } else {
                        0
                    }
                } else if seq == 25 {
                    shift
                } else {
                    0
                };
                p.timestamp = (p.timestamp as i64 + off) as u64;
                if buffered {
                    jb.push(p, seq * 20);
                    if seq >= 2 {
                        let _ = jb.pop_tsm((seq - 2) * 20, 0);
                    }
                } else {
                    jb.push(p, seq * 20);
                    let _ = jb.pop_tsm(seq * 20, 0);
                }
            }
            let mut t = 1_200u64;
            while jb.stats.frames < 60 && t < 1_600 {
                let _ = jb.pop_tsm(t, 0);
                t += 20;
            }
            assert_eq!(
                (jb.stats.lost, jb.stats.late, jb.stats.frames),
                (0, 0, 60),
                "shift={shift} permanent={permanent} buffered={buffered}: {:?}",
                jb.stats
            );
        }
        // A real DTX jump (+19200 samples) still triggers silence re-anchoring.
        let mut jb = JitterBuffer::new(JitterConfig::default());
        for seq in 0..10u64 {
            jb.push(pkt(seq, seq), seq * 20);
            let _ = jb.pop_tsm(seq * 20, 0);
        }
        let mut resumed = pkt(10, 10);
        resumed.timestamp += 19_200;
        jb.push(resumed, 400);
        let mut saw_silence = false;
        for step in 0..5u64 {
            if jb.pop_tsm(400 + step * 20, 0).0 == Playout::Silence {
                saw_silence = true;
                break;
            }
        }
        assert!(saw_silence, "expected silence re-anchor on +19200 DTX jump");
    }

    #[test]
    fn push_checked_returns_false_when_overflow_evicts_inserted_packet() {
        let cfg = JitterConfig {
            max_packets: 4,
            ..JitterConfig::default()
        };
        let mut jb = JitterBuffer::new(cfg);
        for seq in 2..=5u64 {
            assert!(jb.push_checked(pkt(seq, seq), seq * 20));
        }
        // A reordered packet sorting to the front of a full buffer is evicted by discard(1).
        assert!(!jb.push_checked(pkt(1, 1), 120));
        assert!(!jb.has(1_000_000 + FRAME_TS));
        assert!(jb.has(1_000_000 + 2 * FRAME_TS));
    }

    #[test]
    fn level_ms_and_resync_clamp_huge_timestamp_span() {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        jb.next_ts = Some(0);
        let huge_ts = (u32::MAX as u64 + 1_000) * 48;
        jb.buf.insert(
            huge_ts,
            Packet {
                ext_seq: 1,
                timestamp: huge_ts,
                payload: vec![1, 2, 3, 4],
                dtx: false,
            },
        );
        assert_eq!(jb.level_ms(), u32::MAX);
        assert!(matches!(
            jb.resync_if_excess(0, 100),
            Some(Playout::Frame(_))
        ));
    }

    #[test]
    fn positive_subframe_slip_aligns_next_ts_and_preserves_talkspurt_level() {
        let mut jb = JitterBuffer::new(JitterConfig {
            min_delay_ms: 20,
            start_delay_ms: 20,
            ..JitterConfig::default()
        });
        jb.push(pkt(1, 0), 0);
        assert!(matches!(jb.pop(20), Playout::Frame(_)));
        assert_eq!(jb.next_ts, Some(1_000_000 + FRAME_TS));

        let mut p2 = pkt(2, 1);
        p2.timestamp += 200;
        let mut p3 = pkt(3, 2);
        p3.timestamp += 200;
        assert!(jb.push_checked(p2, 40));
        assert!(jb.push_checked(p3, 60));
        assert_eq!(jb.next_ts, Some(1_000_000 + FRAME_TS + 200));
        assert_eq!(jb.level_ms(), 40);
        assert!(matches!(jb.pop(60), Playout::Frame(p) if p.ext_seq == 2));
        assert!(matches!(jb.pop(80), Playout::Frame(p) if p.ext_seq == 3));
    }
}
