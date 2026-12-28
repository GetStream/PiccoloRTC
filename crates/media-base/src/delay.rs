//! NetEq-style relative arrival delay estimator (`no_std`, zero allocations, integer only).
//!
//! Tracks two exponentially forgotten Q30 histograms over 10 ms bins (0..=630 ms):
//! * in-order arrival delay relative to a rolling 2 s minimum transit time, estimated
//!   at the 97th percentile (smooth rise on jitter spikes, smooth exponential decay after);
//! * reordered packet delay paired with a ramped EWMA reorder probability, optimized
//!   against the latency-vs-loss trade-off (`20 ms` per `1%` loss).
//!
//! Relative arrival delay cancels steady sender/receiver clock offset and tracks the
//! minimum over a rolling window, so monotonic clock drift does not inflate the target.

use crate::FRAME_TS;

const WINDOW_MS: u64 = 2_000;
const RING_CAP: usize = 128; // power of 2; > 2 s at 50 pps
const HIST_BUCKETS: usize = 64;
const BUCKET_MS: u32 = 10;

const Q15: u32 = 1 << 15;
const Q30: u32 = 1 << 30;
const ARRIVAL_FORGET_Q15: u32 = 32_210; // ~0.983 (NetEq kBaseForgetFactor)
const REORDER_FORGET_Q15: u32 = 32_604; // ~0.995
const QUANTILE_Q30: u32 = (Q30 as u64 * 97 / 100) as u32;
const MS_PER_UNIT_LOSS: u64 = 2_000; // 20 ms / 1% (NetEq kMsPerLossPercent)
const MIN_SAMPLES: u32 = 15;

const TS_PER_MS: u64 = FRAME_TS / 20; // 48 samples/ms at 48 kHz

/// Fixed-capacity monotonic increasing deque of `(arrival_ms, transit_ms)` pairs.
///
/// The front always holds the minimum transit time observed within the last `WINDOW_MS`.
struct MinTransitRing {
    entries: [(u64, i64); RING_CAP],
    head: usize,
    len: usize,
}

impl MinTransitRing {
    const fn new() -> Self {
        Self {
            entries: [(0, 0); RING_CAP],
            head: 0,
            len: 0,
        }
    }

    fn reset(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    #[inline]
    fn idx(&self, offset: usize) -> usize {
        (self.head + offset) & (RING_CAP - 1)
    }

    fn observe(&mut self, arrival_ms: u64, transit: i64) -> u32 {
        while self.len > 0 && arrival_ms.saturating_sub(self.entries[self.head].0) > WINDOW_MS {
            self.head = (self.head + 1) & (RING_CAP - 1);
            self.len -= 1;
        }
        while self.len > 0 && self.entries[self.idx(self.len - 1)].1 >= transit {
            self.len -= 1;
        }
        if self.len == RING_CAP {
            self.head = (self.head + 1) & (RING_CAP - 1);
            self.len -= 1;
        }
        let back = self.idx(self.len);
        self.entries[back] = (arrival_ms, transit);
        self.len += 1;
        transit
            .abs_diff(self.entries[self.head].1)
            .min(u32::MAX as u64) as u32
    }
}

/// Fixed-point Q30 histogram with ramped exponential forgetting.
///
/// Every update scales existing bins down by `forget_q15` and places the exact
/// remainder `Q30 - sum` into the observed bin, preserving `sum(buckets) == Q30`
/// with zero rounding drift.
struct DelayHistogram {
    buckets: [u32; HIST_BUCKETS],
    base_forget_q15: u32,
    samples: u32,
}

impl DelayHistogram {
    const fn new(base_forget_q15: u32) -> Self {
        Self {
            buckets: [0; HIST_BUCKETS],
            base_forget_q15,
            samples: 0,
        }
    }

    fn reset(&mut self) {
        self.buckets = [0; HIST_BUCKETS];
        self.samples = 0;
    }

    fn add(&mut self, bucket: usize) {
        self.samples = self.samples.saturating_add(1);
        let ramp_q15 = Q15.saturating_sub(Q15 / self.samples);
        let forget_q15 = ramp_q15.min(self.base_forget_q15) as u64;
        let mut sum = 0u32;
        for b in &mut self.buckets {
            let scaled = ((*b as u64 * forget_q15) >> 15) as u32;
            *b = scaled;
            sum += scaled;
        }
        let idx = bucket.min(HIST_BUCKETS - 1);
        self.buckets[idx] += Q30 - sum;
    }

    fn quantile_ms(&self, prob_q30: u32) -> u32 {
        let mut acc = 0u32;
        for (i, &w) in self.buckets.iter().enumerate() {
            acc += w;
            if acc >= prob_q30 {
                return i as u32 * BUCKET_MS;
            }
        }
        (HIST_BUCKETS - 1) as u32 * BUCKET_MS
    }
}

pub(crate) struct DelayEstimator {
    transit: MinTransitRing,
    arrival_hist: DelayHistogram,
    reorder_hist: DelayHistogram,
    reorder_prob_q30: u32,
    max_ts: Option<u64>,
    samples: u32,
    cached_ms: u32,
}

impl DelayEstimator {
    pub(crate) const fn new() -> Self {
        Self {
            transit: MinTransitRing::new(),
            arrival_hist: DelayHistogram::new(ARRIVAL_FORGET_Q15),
            reorder_hist: DelayHistogram::new(REORDER_FORGET_Q15),
            reorder_prob_q30: 0,
            max_ts: None,
            samples: 0,
            cached_ms: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.transit.reset();
        self.arrival_hist.reset();
        self.reorder_hist.reset();
        self.reorder_prob_q30 = 0;
        self.max_ts = None;
        self.samples = 0;
        self.cached_ms = 0;
    }

    /// Reset only the rolling minimum transit baseline across an intentional
    /// silence/DTX boundary, preserving the learned arrival and reorder histograms.
    pub(crate) fn on_talkspurt_start(&mut self) {
        self.transit.reset();
    }

    /// Observe a non-duplicate, non-retransmitted packet with unwrapped RTP timestamp `ts`
    /// and local monotonic arrival time `arrival_ms`.
    pub(crate) fn observe(&mut self, ts: u64, arrival_ms: u64) {
        let transit = (arrival_ms as i128 - (ts / TS_PER_MS) as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        let rel_ms = self.transit.observe(arrival_ms, transit);
        let bucket = (rel_ms / BUCKET_MS) as usize;
        let reordered = self.max_ts.is_some_and(|m| ts < m);
        self.max_ts = Some(self.max_ts.map_or(ts, |m| m.max(ts)));

        self.samples = self.samples.saturating_add(1);
        let ramp_q15 = Q15.saturating_sub(Q15 / self.samples);
        let forget_q15 = ramp_q15.min(ARRIVAL_FORGET_Q15) as u64;
        let decayed = ((self.reorder_prob_q30 as u64 * forget_q15) >> 15) as u32;
        self.reorder_prob_q30 = if reordered {
            decayed + (Q30 - ((Q30 as u64 * forget_q15) >> 15) as u32)
        } else {
            decayed
        };

        if reordered {
            self.reorder_hist.add(bucket);
        } else {
            self.arrival_hist.add(bucket);
        }

        let arrival_ms = if self.arrival_hist.samples > 0 {
            self.arrival_hist.quantile_ms(QUANTILE_Q30)
        } else {
            0
        };
        let reorder_ms = self.optimal_reorder_ms();
        let raw = arrival_ms.max(reorder_ms);
        self.cached_ms = if raw >= self.cached_ms {
            raw
        } else {
            self.cached_ms - BUCKET_MS.min(self.cached_ms - raw)
        };
    }

    fn optimal_reorder_ms(&self) -> u32 {
        if self.reorder_hist.samples == 0 || self.reorder_prob_q30 == 0 {
            return 0;
        }
        let mut tail_q30 = Q30;
        let mut best_cost = u64::MAX;
        let mut best_b = 0usize;
        for (b, &w) in self.reorder_hist.buckets.iter().enumerate() {
            tail_q30 = tail_q30.saturating_sub(w);
            let loss_prob_q30 = (self.reorder_prob_q30 as u64 * tail_q30 as u64) >> 30;
            let cost = (b as u64 * BUCKET_MS as u64) + ((loss_prob_q30 * MS_PER_UNIT_LOSS) >> 30);
            if cost < best_cost {
                best_cost = cost;
                best_b = b;
            }
        }
        best_b as u32 * BUCKET_MS
    }

    /// Estimated jitter cushion in ms, or `None` before enough evidence arrives.
    pub(crate) fn estimate_ms(&self) -> Option<u32> {
        (self.samples >= MIN_SAMPLES).then_some(self.cached_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regression_large_transit_delta_does_not_wrap() {
        let mut ring = MinTransitRing::new();
        ring.observe(0, -1);
        assert_eq!(ring.observe(1, i64::MAX), u32::MAX);
    }

    #[test]
    fn histogram_conserves_exact_probability_mass() {
        let mut h = DelayHistogram::new(ARRIVAL_FORGET_Q15);
        for i in 0..500u32 {
            h.add((i * 13 % HIST_BUCKETS as u32) as usize);
            let sum: u64 = h.buckets.iter().map(|&v| v as u64).sum();
            assert_eq!(sum, Q30 as u64, "step {i}");
        }
        h.reset();
        assert_eq!(h.samples, 0);
        assert!(h.buckets.iter().all(|&v| v == 0));
    }

    #[test]
    fn spike_rises_quickly_and_decays_smoothly() {
        let mut est = DelayEstimator::new();
        for i in 0..50u64 {
            est.observe(i * FRAME_TS, i * 20);
        }
        assert_eq!(est.estimate_ms(), Some(0));

        // Inject a short burst of 120 ms spikes.
        let mut seq = 50u64;
        let mut peak = 0u32;
        for k in 0..10u64 {
            let jitter = if k % 2 == 0 { 120 } else { 0 };
            est.observe(seq * FRAME_TS, seq * 20 + jitter);
            peak = peak.max(est.estimate_ms().unwrap());
            seq += 1;
        }
        assert!(peak >= 110, "expected spike response, got peak={peak}");

        // Return to clean arrivals and verify gradual decay with no large cliff drop.
        let mut prev = est.estimate_ms().unwrap();
        let mut max_drop = 0u32;
        for _ in 0..400 {
            est.observe(seq * FRAME_TS, seq * 20);
            let cur = est.estimate_ms().unwrap();
            max_drop = max_drop.max(prev.saturating_sub(cur));
            prev = cur;
            seq += 1;
        }
        assert!(
            max_drop <= 20,
            "expected smooth decay without cliff, max_drop={max_drop}"
        );
        assert!(prev <= 10, "expected decay back near 0, got {prev}");
    }

    #[test]
    fn clock_skew_does_not_inflate_estimate() {
        for skew_ppm in [-500i64, 500i64] {
            let mut est = DelayEstimator::new();
            for i in 0..3_000u64 {
                // Sender clock drifts ±500 ppm relative to receiver arrival clock.
                let media_ms = i as i64 * 20;
                let drift_ms = (media_ms * skew_ppm) / 1_000_000;
                let arrival_ms = (1_000 + media_ms + drift_ms) as u64;
                est.observe(i * FRAME_TS, arrival_ms);
            }
            assert_eq!(
                est.estimate_ms(),
                Some(0),
                "skew {skew_ppm} ppm inflated delay"
            );
        }
    }

    #[test]
    fn reorder_optimizer_covers_frequent_reordering_and_ignores_rare_outliers() {
        // Frequent 8% reordering by 40 ms: optimal delay covers 40 ms.
        let mut est = DelayEstimator::new();
        for i in 0..500u64 {
            if i > 0 && i % 12 == 0 {
                // Deliver i+1 on time, then i delayed by 40 ms (reordered behind i+1).
                est.observe((i + 1) * FRAME_TS, (i + 1) * 20);
                est.observe(i * FRAME_TS, i * 20 + 40);
            } else if i % 12 != 1 {
                est.observe(i * FRAME_TS, i * 20);
            }
        }
        let frequent = est.estimate_ms().unwrap();
        assert!(
            frequent >= 40,
            "expected reorder optimizer to cover 40 ms reordering, got {frequent}"
        );

        // Rare 0.5% reordering by 200 ms: optimizer refuses to bloat delay.
        let mut est = DelayEstimator::new();
        for i in 0..1_000u64 {
            if i > 0 && i % 200 == 0 {
                est.observe((i + 1) * FRAME_TS, (i + 1) * 20);
                est.observe(i * FRAME_TS, i * 20 + 200);
            } else if i % 200 != 1 {
                est.observe(i * FRAME_TS, i * 20);
            }
        }
        let rare = est.estimate_ms().unwrap();
        assert!(
            rare <= 20,
            "expected reorder optimizer to reject 0.5% 200 ms outliers, got {rare}"
        );
    }

    #[test]
    fn transit_handles_timestamps_and_arrivals_above_i64_max() {
        let mut est = DelayEstimator::new();
        let base_ts = u64::MAX - (MIN_SAMPLES as u64 * FRAME_TS);
        let base_arrival = base_ts / TS_PER_MS;
        // Large ts and matching arrival_ms keep relative delay at 0 ms.
        for i in 0..MIN_SAMPLES as u64 {
            est.observe(base_ts + i * FRAME_TS, base_arrival + i * 20);
        }
        assert_eq!(est.estimate_ms(), Some(0));

        // Large arrival_ms (> i64::MAX) with ts=0 clamps to i64::MAX without wrapping.
        let mut pos = DelayEstimator::new();
        for _ in 0..MIN_SAMPLES {
            pos.observe(0, u64::MAX);
        }
        assert_eq!(pos.estimate_ms(), Some(0));

        // Huge negative transit delta (arrival_ms=0, ts=u64::MAX) stays ordered without wrapping.
        let mut neg = DelayEstimator::new();
        for _ in 0..MIN_SAMPLES - 1 {
            neg.observe(u64::MAX, 0);
        }
        neg.observe(u64::MAX, 40);
        assert_eq!(neg.estimate_ms(), Some(40));
    }
}
