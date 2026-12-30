//! Lightweight delay-gradient and loss-based rate controller with RED coupling.
//!
//! `#![no_std]`, zero allocations, integer only. Trades Opus target bitrate down
//! as RFC 2198 RED depth rises so packet loss does not multiply wire rate straight
//! into a congested bottleneck, and backs off both bitrate and RED depth when
//! queuing delay or congestion loss builds up.

/// Output decision for one frame interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateDecision {
    pub opus_bitrate_bps: u32,
    pub red_depth: u8,
}

/// Minimum Opus voice target bitrate (bps) before shedding RED depth.
pub const MIN_OPUS_BPS: u32 = 12_000;
/// Maximum Opus voice target bitrate (bps) managed by [`BitrateController`].
pub const MAX_OPUS_BPS: u32 = 64_000;
/// Default Opus voice target bitrate (bps).
pub const DEFAULT_OPUS_BPS: u32 = 32_000;
/// Floor on estimated total wire budget (bps), including packetization overhead.
pub const MIN_WIRE_BPS: u32 = 32_000;
/// Approximate 50 pps QUIC/IP/UDP/RTP framing overhead (bps).
pub const OVERHEAD_BPS: u32 = 16_000;
/// Rolling minimum-RTT window (ms).
pub const RTT_WINDOW_MS: u64 = 10_000;
/// Queuing delay threshold (ms) above `min_rtt` that triggers backoff.
pub const QUEUE_HIGH_MS: u32 = 50;
/// Queuing delay ceiling (ms) required before probing upward again.
pub const QUEUE_LOW_MS: u32 = 25;
/// Hold window (ms) after a congestion signal before probing upward or restoring full RED.
pub const CONGESTION_HOLD_MS: u64 = 3_500;
/// Minimum spacing (ms) between consecutive delay-based backoffs.
pub const BACKOFF_COOLDOWN_MS: u64 = 400;
/// Minimum spacing (ms) between additive-increase probe steps.
pub const PROBE_STEP_MS: u64 = 500;
/// Additive-increase step (bps) during clean recovery.
pub const PROBE_INC_BPS: u32 = 6_000;

/// How long the RTT baseline settles before the spare RED frame is added, so that a queue
/// it causes on a thin link is noticed at once.
pub const SPARE_RED_SETTLE_MS: u64 = 1_000;
/// How long depth 1 then shares a reduced rate, so that a thin link shows a small queue
/// instead of a long one. Also applies while the spare frame is held back.
pub const SPARE_RED_PROBE_MS: u64 = 4_000;
/// How long a queue keeps the spare RED frame off a link without loss. Doubles up to
/// [`SPARE_RED_MAX_HOLD_MS`] each time bringing it back builds a queue again.
pub const SPARE_RED_HOLD_MS: u64 = 60_000;
pub const SPARE_RED_MAX_HOLD_MS: u64 = 960_000;

/// RED-coupled Opus target bitrate ceiling.
///
/// Depth 1 is the clean-link default and keeps the full rate. Deeper RED steps the
/// primary down so that redundancy does not multiply wire throughput into loss.
pub const fn red_coupled_bitrate_bps(base_bps: u32, red_depth: u8) -> u32 {
    let base = if base_bps < MIN_OPUS_BPS {
        MIN_OPUS_BPS
    } else {
        base_bps
    };
    let scaled = match red_depth {
        0 | 1 => base,
        2 => base.saturating_mul(5) / 8,
        _ => base / 2,
    };
    if scaled < MIN_OPUS_BPS {
        MIN_OPUS_BPS
    } else {
        scaled
    }
}

/// Delay-gradient and loss-based bandwidth controller paired with RED coupling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitrateController {
    base_bitrate_bps: u32,
    max_wire_bps: u32,
    wire_budget_bps: u32,
    smoothed_rtt_ms: u32,
    min_rtt_ms: Option<u32>,
    min_rtt_at_ms: u64,
    last_rtt_sample_ms: Option<u64>,
    last_q_delay_ms: u32,
    last_backoff_ms: Option<u64>,
    last_probe_ms: Option<u64>,
    congested_until_ms: u64,
    /// When the spare RED frame may be sent (`None` until the first RTT sample).
    spare_red_at_ms: Option<u64>,
    spare_red_hold_ms: u64,
}

impl Default for BitrateController {
    fn default() -> Self {
        Self::new(DEFAULT_OPUS_BPS)
    }
}

impl BitrateController {
    pub const fn new(base_bitrate_bps: u32) -> Self {
        let base = if base_bitrate_bps < MIN_OPUS_BPS {
            MIN_OPUS_BPS
        } else if base_bitrate_bps > MAX_OPUS_BPS {
            MAX_OPUS_BPS
        } else {
            base_bitrate_bps
        };
        let max_wire = max_wire_for_base(base);
        Self {
            base_bitrate_bps: base,
            max_wire_bps: max_wire,
            wire_budget_bps: max_wire,
            smoothed_rtt_ms: 0,
            min_rtt_ms: None,
            min_rtt_at_ms: 0,
            last_rtt_sample_ms: None,
            last_q_delay_ms: 0,
            last_backoff_ms: None,
            last_probe_ms: None,
            congested_until_ms: 0,
            spare_red_at_ms: None,
            spare_red_hold_ms: SPARE_RED_HOLD_MS,
        }
    }

    /// Update the configured base Opus bitrate without wiping active congestion state.
    pub fn set_base_bitrate(&mut self, bps: u32) {
        let base = bps.clamp(MIN_OPUS_BPS, MAX_OPUS_BPS);
        self.base_bitrate_bps = base;
        self.max_wire_bps = max_wire_for_base(base);
        if self.wire_budget_bps > self.max_wire_bps {
            self.wire_budget_bps = self.max_wire_bps;
        }
    }

    /// Clear all congestion and RTT history (e.g. unpublish or SSRC change).
    pub fn reset(&mut self) {
        *self = Self::new(self.base_bitrate_bps);
    }

    /// Forget the previous link's RTT baseline across a handover or path change so
    /// an inherently higher base RTT on cellular is not misread as queue buildup.
    pub fn on_path_changed(&mut self) {
        self.reset_rtt_baseline();
        self.congested_until_ms = 0;
        self.spare_red_at_ms = None;
        self.spare_red_hold_ms = SPARE_RED_HOLD_MS;
        self.last_backoff_ms = None;
        self.last_probe_ms = None;
    }

    pub fn reset_rtt_baseline(&mut self) {
        self.min_rtt_ms = None;
        self.min_rtt_at_ms = 0;
        self.last_rtt_sample_ms = None;
        self.last_q_delay_ms = 0;
    }

    /// Observe an RTT sample (ms) at monotonic time `now_ms`.
    pub fn on_rtt(&mut self, rtt_ms: u32, now_ms: u64) {
        if rtt_ms == 0 {
            return;
        }
        if !self.observe_rtt(rtt_ms, 0, now_ms) {
            self.maybe_probe(0, now_ms);
        }
    }

    fn maybe_probe(&mut self, fraction_lost: u8, now_ms: u64) {
        if fraction_lost < 64
            && self.last_q_delay_ms < QUEUE_LOW_MS
            && now_ms >= self.congested_until_ms
            && self
                .last_probe_ms
                .is_none_or(|last| now_ms.saturating_sub(last) >= PROBE_STEP_MS)
        {
            self.wire_budget_bps =
                (self.wire_budget_bps.saturating_add(PROBE_INC_BPS)).min(self.max_wire_bps);
            self.last_probe_ms = Some(now_ms);
        }
    }

    fn hold_spare_red(&mut self, now_ms: u64) {
        let hold = if self.spare_red_at_ms.is_some_and(|at| now_ms >= at) {
            let hold = self.spare_red_hold_ms;
            self.spare_red_hold_ms = (hold * 2).min(SPARE_RED_MAX_HOLD_MS);
            hold
        } else {
            SPARE_RED_HOLD_MS
        };
        let until = now_ms.saturating_add(hold);
        self.spare_red_at_ms = Some(self.spare_red_at_ms.map_or(until, |at| at.max(until)));
    }

    fn can_back_off(&self, now_ms: u64) -> bool {
        self.last_backoff_ms
            .is_none_or(|last| now_ms.saturating_sub(last) >= BACKOFF_COOLDOWN_MS)
    }

    fn observe_rtt(&mut self, sample_ms: u32, fraction_lost: u8, now_ms: u64) -> bool {
        if sample_ms == 0 {
            return false;
        }
        // Filter both the sample and its baseline. An early packet can
        // otherwise make normal RTT variation look like a standing queue.
        let rtt_ms = if self.min_rtt_ms.is_some() {
            ((2 * self.smoothed_rtt_ms as u64 + sample_ms as u64 + 1) / 3) as u32
        } else {
            sample_ms
        };
        self.smoothed_rtt_ms = rtt_ms;
        self.last_rtt_sample_ms = Some(now_ms);
        let min_rtt = match self.min_rtt_ms {
            None => {
                let settled = now_ms.saturating_add(SPARE_RED_SETTLE_MS);
                self.spare_red_at_ms =
                    Some(self.spare_red_at_ms.map_or(settled, |at| at.max(settled)));
                self.min_rtt_at_ms = now_ms;
                rtt_ms
            }
            Some(prev)
                if rtt_ms <= prev || now_ms.saturating_sub(self.min_rtt_at_ms) >= RTT_WINDOW_MS =>
            {
                self.min_rtt_at_ms = now_ms;
                rtt_ms
            }
            Some(prev) => prev,
        };
        self.min_rtt_ms = Some(min_rtt);
        // A single delayed SR or RR is common on a jittery link. Require
        // sustained queuing and apply at most one cut per feedback interval.
        self.last_q_delay_ms = rtt_ms.min(sample_ms).saturating_sub(min_rtt);
        if self.last_q_delay_ms >= QUEUE_HIGH_MS && self.can_back_off(now_ms) {
            // A deep or persistent queue must cut the primary rate even
            // when the sender is not using its RED headroom.
            let budget =
                if self.last_q_delay_ms >= 2 * QUEUE_HIGH_MS || now_ms < self.congested_until_ms {
                    self.wire_budget_bps
                        .min(self.base_bitrate_bps + OVERHEAD_BPS)
                } else {
                    self.wire_budget_bps
                };
            let budget = if fraction_lost >= 13 {
                budget * 2 / 3
            } else {
                budget * 3 / 4
            };
            self.wire_budget_bps = budget.max(MIN_WIRE_BPS);
            self.hold_spare_red(now_ms);
            self.last_backoff_ms = Some(now_ms);
            self.congested_until_ms = self
                .congested_until_ms
                .max(now_ms.saturating_add(CONGESTION_HOLD_MS));
            return true;
        }
        false
    }

    /// Incorporate RTCP Receiver Report `fraction_lost` (0..=255) and optional RTT (ms).
    pub fn on_feedback(&mut self, fraction_lost: u8, rtt_ms: Option<u32>, now_ms: u64) {
        let backed_off = rtt_ms.is_some_and(|rtt| self.observe_rtt(rtt, fraction_lost, now_ms));
        if self
            .last_rtt_sample_ms
            .is_none_or(|m| now_ms.saturating_sub(m) > RTT_WINDOW_MS)
        {
            self.last_q_delay_ms = 0;
        }
        if !backed_off && fraction_lost >= 64 && self.can_back_off(now_ms) {
            self.wire_budget_bps = (self.wire_budget_bps.saturating_mul(7) / 8).max(MIN_WIRE_BPS);
            self.last_backoff_ms = Some(now_ms);
            self.congested_until_ms = self.congested_until_ms.max(now_ms.saturating_add(2_500));
        }
        self.maybe_probe(fraction_lost, now_ms);
    }

    /// RED depth to send without any loss: one spare frame, unless it recently filled a queue.
    pub fn base_red_depth(&self, now_ms: u64) -> u8 {
        u8::from(self.spare_red_at_ms.is_some_and(|at| now_ms >= at))
    }

    /// Compute the effective Opus target bitrate and RED depth for `now_ms`.
    pub fn evaluate(&self, requested_red_depth: u8, now_ms: u64) -> RateDecision {
        let payload_bps = self.wire_budget_bps.saturating_sub(OVERHEAD_BPS);
        let mut cap = requested_red_depth.min(3);
        if now_ms < self.congested_until_ms && self.wire_budget_bps <= 72_000 {
            cap = cap.min(1);
            if self.wire_budget_bps <= 44_000 {
                cap = 0;
            }
        }
        let mut chosen_depth = 0u8;
        for d in (0..=cap).rev() {
            if payload_bps / (1 + d as u32) >= MIN_OPUS_BPS {
                chosen_depth = d;
                break;
            }
        }
        let budget_share = payload_bps / (1 + chosen_depth as u32);
        let mut coupled_cap = red_coupled_bitrate_bps(self.base_bitrate_bps, chosen_depth);
        if chosen_depth == 1
            && self
                .spare_red_at_ms
                .is_none_or(|at| now_ms < at.saturating_add(SPARE_RED_PROBE_MS))
        {
            coupled_cap = coupled_cap * 3 / 4;
        }
        let opus_bitrate_bps = budget_share
            .min(coupled_cap)
            .clamp(MIN_OPUS_BPS, self.base_bitrate_bps);
        RateDecision {
            opus_bitrate_bps,
            red_depth: chosen_depth,
        }
    }

    pub const fn wire_budget_bps(&self) -> u32 {
        self.wire_budget_bps
    }
}

const fn max_wire_for_base(base_bps: u32) -> u32 {
    let scaled = base_bps.saturating_mul(4);
    if scaled < 96_000 {
        96_000
    } else {
        scaled
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_link_keeps_full_bitrate_and_zero_red() {
        let c = BitrateController::new(32_000);
        let d = c.evaluate(0, 1_000);
        assert_eq!(d.red_depth, 0);
        assert_eq!(d.opus_bitrate_bps, 32_000);
    }

    #[test]
    fn random_loss_without_queue_keeps_red_and_steps_opus_down() {
        let mut c = BitrateController::new(32_000);
        for step in 0..4 {
            c.on_feedback(26, Some(40), 1_000 + step * 500);
        }
        let d1 = c.evaluate(1, 3_000);
        let d2 = c.evaluate(2, 3_000);
        let d3 = c.evaluate(3, 3_000);
        assert_eq!(
            d1,
            RateDecision {
                opus_bitrate_bps: 24_000,
                red_depth: 1
            }
        );
        assert_eq!(
            d2,
            RateDecision {
                opus_bitrate_bps: 20_000,
                red_depth: 2
            }
        );
        assert_eq!(
            d3,
            RateDecision {
                opus_bitrate_bps: 16_000,
                red_depth: 3
            }
        );
    }

    #[test]
    fn spare_red_frame_waits_for_a_baseline_and_backs_off_from_a_queue() {
        let mut c = BitrateController::new(32_000);
        assert_eq!(
            c.base_red_depth(5_000),
            0,
            "no RTT yet, a queue would go unseen"
        );
        c.on_feedback(0, Some(40), 5_000);
        assert_eq!(c.base_red_depth(5_999), 0);
        assert_eq!(c.base_red_depth(6_000), 1);
        assert_eq!(c.evaluate(1, 6_000).opus_bitrate_bps, 24_000);
        assert_eq!(c.evaluate(1, 10_000).opus_bitrate_bps, 32_000);

        // The spare frame fills the link: drop it, and wait twice as long the next time.
        let mut t = 10_000;
        for hold in [60_000, 120_000] {
            c.on_feedback(0, Some(300), t);
            assert_eq!(c.base_red_depth(t + hold - 1), 0);
            assert_eq!(c.base_red_depth(t + hold), 1);
            for _ in 0..hold / 500 {
                t += 500;
                c.on_feedback(0, Some(40), t);
            }
        }

        // A new network gets a fresh start.
        c.on_feedback(0, Some(300), t);
        c.on_path_changed();
        c.on_feedback(0, Some(80), t + 500);
        assert_eq!(c.base_red_depth(t + 1_500), 1);
    }

    #[test]
    fn isolated_rtt_spikes_do_not_strip_burst_protection() {
        let mut c = BitrateController::default();
        for i in 1..=12 {
            let rtt = if i % 2 == 0 { 90 } else { 35 };
            c.on_feedback(38, Some(rtt), i * 500);
        }
        assert_eq!(
            c.evaluate(3, 6_000),
            RateDecision {
                opus_bitrate_bps: 16_000,
                red_depth: 3
            }
        );
        c.on_feedback(0, Some(400), 6_500);
        assert!(c.evaluate(0, 6_500).opus_bitrate_bps < DEFAULT_OPUS_BPS);
    }

    #[test]
    fn bottleneck_caps_red_and_reduces_opus_bitrate() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(0, Some(40), 1_000);
        // Queue spike + tail loss simulating a 64 kbps bottleneck.
        for i in 1..=5 {
            c.on_feedback(20, Some(150), 1_000 + i * 500);
        }
        let d = c.evaluate(3, 3_600);
        assert!(d.red_depth <= 1, "expected RED capped <= 1, got {d:?}");
        assert!(
            d.opus_bitrate_bps <= 20_000,
            "expected Opus <= 20 kbps, got {d:?}"
        );
    }

    #[test]
    fn clean_recovery_probes_back_to_base_bitrate() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(0, Some(30), 1_000);
        for i in 1..=4 {
            c.on_feedback(20, Some(140), 1_000 + i * 500);
        }
        let low = c.wire_budget_bps();
        assert!(low < 96_000);

        // Drain congestion hold with clean feedback at baseline RTT.
        let mut t = 3_500;
        for _ in 0..30 {
            c.on_feedback(0, Some(30), t);
            t += 500;
        }
        assert!(c.wire_budget_bps() > low);
        let recovered = c.evaluate(0, t);
        assert_eq!(recovered.opus_bitrate_bps, 32_000);
    }

    #[test]
    fn path_change_prevents_false_congestion_on_rtt_shift() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(0, Some(20), 1_000);
        let mut unchanged = c;
        for i in 2..=5 {
            unchanged.on_feedback(0, Some(100), i * 1_000);
        }
        assert!(unchanged.evaluate(0, 5_000).opus_bitrate_bps < 32_000);
        c.on_path_changed();
        // Cellular baseline RTT is 70 ms higher than Wi-Fi, with no congestion.
        c.on_feedback(0, Some(90), 2_000);
        assert_eq!(c.wire_budget_bps(), 128_000);
        let d = c.evaluate(0, 2_000);
        assert_eq!(d.opus_bitrate_bps, 32_000);
    }

    #[test]
    fn extreme_loss_without_rtt_reduces_budget_and_set_base_clamps() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(80, None, 1_000);
        assert!(c.wire_budget_bps() < 128_000);
        c.set_base_bitrate(8_000);
        assert_eq!(c.evaluate(0, 1_000).opus_bitrate_bps, MIN_OPUS_BPS);
    }

    #[test]
    fn severe_loss_with_low_rtt_still_backs_off() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(0, Some(40), 1_000);
        let start = c.wire_budget_bps();
        c.on_feedback(80, Some(40), 1_500);
        assert!(c.wire_budget_bps() < start);
    }

    #[test]
    fn backoff_cooldown_holds_at_timestamp_zero() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(80, None, 0);
        let after_first = c.wire_budget_bps();
        assert!(after_first < 128_000);
        c.on_feedback(80, None, 0);
        assert_eq!(c.wire_budget_bps(), after_first);
    }

    #[test]
    fn moderate_random_loss_probes_above_min_wire_bps_for_red() {
        let mut c = BitrateController::new(32_000);
        c.on_feedback(0, Some(30), 1_000);
        for i in 1..=8 {
            c.on_feedback(20, Some(220), 1_000 + i * 500);
        }
        assert_eq!(c.wire_budget_bps(), MIN_WIRE_BPS);
        assert_eq!(c.evaluate(2, 5_000).red_depth, 0);

        let mut t = 5_500;
        for _ in 0..30 {
            c.on_feedback(20, Some(30), t);
            t += 500;
        }
        assert!(c.wire_budget_bps() > MIN_WIRE_BPS);
        assert!(c.evaluate(2, t).red_depth >= 1);
    }

    #[test]
    fn on_rtt_only_recovers_after_transient_spike() {
        let mut c = BitrateController::new(32_000);
        c.on_rtt(30, 1_000);
        for i in 1..=6 {
            c.on_rtt(200, 1_000 + i * 500);
        }
        let low = c.wire_budget_bps();
        assert!(low < 128_000);

        let mut t = 4_500;
        for _ in 0..40 {
            c.on_rtt(30, t);
            t += 500;
        }
        assert!(c.wire_budget_bps() > low);
        assert_eq!(c.evaluate(0, t).opus_bitrate_bps, 32_000);
    }
}
