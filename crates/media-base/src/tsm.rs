//! Time-scale modification of decoded audio, for playout catch-up and growth
//! (docs/design/loss-resilience.md).
//!
//! WSOLA-style, one pitch period at a time, like NetEQ's accelerate and preemptive
//! expand:
//! * [`compress`] drops one period from a voiced (periodic) or quiet frame by
//!   cross-fading two adjacent periods. The frame plays shorter at the same pitch.
//! * [`expand`] repeats one period the same way. The frame plays longer.
//!
//! A loud frame that is not periodic (fricatives, noise) is left alone: cutting or
//! repeating it audibly breaks it. Time domain only: a decimated autocorrelation finds
//! the period; no FFT, no square roots, fixed stack buffers.
use alloc::vec::Vec;

/// Shortest period searched: 2.5 ms (400 Hz).
pub const MIN_PERIOD: usize = 120;
/// Longest period searched: 10 ms (100 Hz). A frame needs two of them.
pub const MAX_PERIOD: usize = 480;
const DECIM: usize = 4;
/// Default cross-fade length for [`merge`]: 5 ms at 48 kHz.
pub const MERGE_OVERLAP: usize = 240;
/// Minimum signed squared correlation to phase-align a recovered frame with concealed audio.
const MERGE_CORR_SQ: f32 = 0.5 * 0.5;
/// Normalized correlation two adjacent periods need to be merged (compress) or
/// repeated (expand). Squared, because the search compares squares.
const VOICED_SQ: f32 = 0.85 * 0.85;
const EXPAND_SQ: f32 = 0.6 * 0.6;
/// Mean square below which a frame counts as quiet (about -50 dBFS): any cut is
/// inaudible there, periodic or not.
const QUIET: f32 = 1e-5;

fn mean_sq(x: &[f32]) -> f32 {
    x.iter().map(|v| v * v).sum::<f32>() / x.len().max(1) as f32
}

/// Signed squared normalized correlation of `a` and `b` (same length).
fn corr_sq(a: &[f32], b: &[f32]) -> f32 {
    let (mut num, mut ea, mut eb) = (0f64, 0f64, 0f64);
    for (&x, &y) in a.iter().zip(b) {
        let (x, y) = (x as f64, y as f64);
        num += x * y;
        ea += x * x;
        eb += y * y;
    }
    let denom = ea * eb;
    if denom <= 0.0 || !denom.is_finite() {
        return 0.0;
    }
    (num * num.abs() / denom) as f32
}

fn decimate(x: &[f32], out: &mut [f32]) {
    for (v, chunk) in out.iter_mut().zip(x.chunks_exact(DECIM)) {
        *v = chunk.iter().sum();
    }
}

fn first_peak(scores: &[f32], best: f32) -> usize {
    // Prefer the shortest lag within 10% of the best signed score.
    let threshold = best - best.abs() * 0.1;
    let mut k = scores.iter().position(|&v| v >= threshold).unwrap_or(0);
    while k + 1 < scores.len() && scores[k + 1] > scores[k] {
        k += 1;
    }
    k
}

fn crossfade(a: &[f32], b: &[f32], out: &mut Vec<f32>) {
    for (i, (x, y)) in a.iter().zip(b).enumerate() {
        let w = (i as f32 + 0.5) / a.len() as f32;
        out.push(x * (1.0 - w) + y * w);
    }
}

/// The pitch period of `x` (samples, 48 kHz) and the signed squared correlation of
/// its first two periods, or None if `x` is shorter than two longest periods.
/// Coarse search on a 4x decimated copy, then refined at full rate.
pub fn period(x: &[f32]) -> Option<(usize, f32)> {
    if x.len() < 2 * MAX_PERIOD {
        return None;
    }
    let mut d = [0f32; 2 * MAX_PERIOD / DECIM];
    decimate(x, &mut d);
    const QS: usize = (MAX_PERIOD - MIN_PERIOD) / DECIM + 1;
    let mut c = [0f32; QS];
    for (k, v) in c.iter_mut().enumerate() {
        let q = MIN_PERIOD / DECIM + k;
        *v = corr_sq(&d[..q], &d[q..2 * q]);
    }
    let best = c.iter().copied().fold(f32::MIN, f32::max);
    let best_q = MIN_PERIOD / DECIM + first_peak(&c, best);
    let lo = (best_q * DECIM).saturating_sub(DECIM - 1).max(MIN_PERIOD);
    let hi = (best_q * DECIM + DECIM - 1).min(MAX_PERIOD);
    let (mut p, mut best) = (lo, f32::MIN);
    for q in lo..=hi {
        let c = corr_sq(&x[..q], &x[q..2 * q]);
        if c > best {
            (p, best) = (q, c);
        }
    }
    Some((p, best))
}

/// Appends `x` to `out` shortened by one period, if `x` is voiced with a period of at
/// most `max_remove` samples, or quiet (then `max_remove`, at most [`MAX_PERIOD`], is
/// cut). Otherwise appends `x` unchanged. Returns the samples removed.
pub fn compress(x: &[f32], max_remove: usize, out: &mut Vec<f32>) -> usize {
    let p = match period(x) {
        _ if max_remove < MIN_PERIOD => 0,
        Some((p, c)) if c >= VOICED_SQ && p <= max_remove => p,
        Some(_) if mean_sq(x) < QUIET => max_remove.min(MAX_PERIOD),
        _ => 0,
    };
    if p == 0 {
        out.extend_from_slice(x);
        return 0;
    }
    // x[..p] fades out while x[p..2p] fades in: the output continues from the sample
    // before x[0] and ends the fade on x[2p - 1], followed by x[2p].
    crossfade(&x[..p], &x[p..2 * p], out);
    out.extend_from_slice(&x[2 * p..]);
    p
}

/// Appends `x` to `out` lengthened by whole periods, at least `min_insert` samples
/// (at least one period), if `x` is periodic enough to repeat one (or quiet).
/// Otherwise appends `x` unchanged. Returns the samples inserted.
pub fn expand(x: &[f32], min_insert: usize, out: &mut Vec<f32>) -> usize {
    let p = match period(x) {
        Some((p, c)) if c >= EXPAND_SQ => p,
        Some(_) if mean_sq(x) < QUIET => MAX_PERIOD,
        _ => 0,
    };
    if p == 0 {
        out.extend_from_slice(x);
        return 0;
    }
    // x[..p], then k times x[p..2p] fading out into a copy of x[..p], then x[p..]:
    // each block starts like x[p] and ends like x[p - 1], so every join continues the
    // original waveform (a sustained vowel, k periods longer).
    let k = min_insert.div_ceil(p).max(1);
    out.extend_from_slice(&x[..p]);
    for _ in 0..k {
        crossfade(&x[p..2 * p], &x[..p], out);
    }
    out.extend_from_slice(&x[p..]);
    k * p
}

/// Phase-aligns the first real `decoded` frame after concealment/expand (`expanded` tail)
/// using a decimated correlation search and cross-fades across [`MERGE_OVERLAP`] samples.
/// Appends the merged frame to `out` and returns the samples skipped from `decoded` to
/// align phase (0 if no strong periodic match was found).
pub fn merge(expanded: &[f32], decoded: &[f32], out: &mut Vec<f32>) -> usize {
    merge_with_max_lag(expanded, decoded, MAX_PERIOD, out)
}

/// Like [`merge`], but caps the phase-alignment skip to `max_lag` samples so callers
/// can avoid draining their PCM FIFO when the next packet is not yet buffered.
pub fn merge_with_max_lag(
    expanded: &[f32],
    decoded: &[f32],
    max_lag: usize,
    out: &mut Vec<f32>,
) -> usize {
    if decoded.is_empty() {
        return 0;
    }
    if expanded.len() < 2 || decoded.len() < 2 {
        out.extend_from_slice(decoded);
        return 0;
    }
    let ov = MERGE_OVERLAP.min(expanded.len()).min(decoded.len());
    let max_lag = max_lag.min(MAX_PERIOD).min(decoded.len() - ov);
    let mut best_lag = 0usize;

    if ov >= DECIM * 4
        && max_lag >= DECIM
        && mean_sq(&expanded[..ov]) >= QUIET
        && mean_sq(decoded) >= QUIET
    {
        let ov_d = ov / DECIM;
        let dd_len = (ov + max_lag) / DECIM;
        let mut de = [0f32; MERGE_OVERLAP / DECIM];
        let mut dd = [0f32; (MERGE_OVERLAP + MAX_PERIOD) / DECIM];
        decimate(expanded, &mut de[..ov_d]);
        decimate(decoded, &mut dd[..dd_len]);
        const MAX_Q: usize = MAX_PERIOD / DECIM + 1;
        let max_q = (max_lag / DECIM).min(dd_len.saturating_sub(ov_d));
        let mut c = [0f32; MAX_Q];
        let mut best_c = f32::MIN;
        for (q, slot) in c[..=max_q].iter_mut().enumerate() {
            let v = corr_sq(&de[..ov_d], &dd[q..q + ov_d]);
            *slot = v;
            if v > best_c {
                best_c = v;
            }
        }
        if best_c >= MERGE_CORR_SQ {
            let k = first_peak(&c[..=max_q], best_c);
            let lo = (k * DECIM).saturating_sub(DECIM - 1);
            let hi = (k * DECIM + DECIM - 1).min(max_lag);
            let mut refined_best = f32::MIN;
            let mut refined_lag = 0usize;
            for q in lo..=hi {
                let v = corr_sq(&expanded[..ov], &decoded[q..q + ov]);
                if v > refined_best {
                    refined_best = v;
                    refined_lag = q;
                }
            }
            if refined_best >= MERGE_CORR_SQ {
                best_lag = refined_lag;
            }
        }
    }

    crossfade(&expanded[..ov], &decoded[best_lag..], out);
    out.extend_from_slice(&decoded[best_lag + ov..]);
    best_lag
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A vowel-like tone: harmonics of `f0` Hz with falling amplitudes, phase `start`.
    fn voiced(f0: f32, n: usize, start: usize) -> Vec<f32> {
        (start..start + n)
            .map(|i| {
                let t = i as f32 / 48_000.0;
                (1..=6)
                    .map(|h| {
                        0.3 / h as f32 * libm_sin(2.0 * core::f32::consts::PI * f0 * h as f32 * t)
                    })
                    .sum()
            })
            .collect()
    }

    // core has no sin(); a 7th-order Taylor series after range reduction is plenty here.
    fn libm_sin(x: f32) -> f32 {
        let tau = 2.0 * core::f32::consts::PI;
        let mut r = x - tau * ((x / tau) as i64 as f32);
        if r > core::f32::consts::PI {
            r -= tau;
        } else if r < -core::f32::consts::PI {
            r += tau;
        }
        // sin(r) = sin(±π - r): fold into [-π/2, π/2], where the series is accurate.
        let h = core::f32::consts::FRAC_PI_2;
        if r > h {
            r = core::f32::consts::PI - r;
        } else if r < -h {
            r = -core::f32::consts::PI - r;
        }
        let r2 = r * r;
        r * (1.0 - r2 / 6.0 * (1.0 - r2 / 20.0 * (1.0 - r2 / 42.0)))
    }

    fn tone(f0: f32, n: usize) -> Vec<f32> {
        (0..n)
            .map(|i| 0.5 * libm_sin(2.0 * core::f32::consts::PI * f0 * i as f32 / 48_000.0))
            .collect()
    }

    fn noise(n: usize, amp: f32, mut seed: u32) -> Vec<f32> {
        (0..n)
            .map(|_| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                ((seed >> 8) as f32 / (1 << 24) as f32 * 2.0 - 1.0) * amp
            })
            .collect()
    }

    fn max_step(x: &[f32]) -> f32 {
        x.windows(2)
            .map(|w| (w[1] - w[0]).abs())
            .fold(0.0, f32::max)
    }

    /// Mean distance between upward zero crossings (the period, for a clean tone).
    fn crossing_period(x: &[f32]) -> f32 {
        let ups: Vec<usize> = x
            .windows(2)
            .enumerate()
            .filter(|(_, w)| w[0] < 0.0 && w[1] >= 0.0)
            .map(|(i, _)| i)
            .collect();
        (ups[ups.len() - 1] - ups[0]) as f32 / (ups.len() - 1) as f32
    }

    #[test]
    fn regression_negative_correlations_choose_strongest_lobe() {
        let mut x = [-0.002; 2 * MAX_PERIOD];
        x[0] = 1.0;
        x[120..124].fill(-0.0015);
        let (lag, score) = period(&x).unwrap();
        assert_eq!(lag, MAX_PERIOD);
        assert!(score < 0.0);
    }

    #[test]
    fn corr_sq_avoids_f32_underflow_and_overflow() {
        let tiny_a = [2e-13f32; MIN_PERIOD];
        let tiny_b = [2e-13f32; MIN_PERIOD];
        let c = corr_sq(&tiny_a, &tiny_b);
        assert!(c.is_finite() && (c - 1.0).abs() < 1e-5, "tiny corr={c}");

        let mut alt = [2e-13f32; MIN_PERIOD];
        for (i, s) in alt.iter_mut().enumerate() {
            if i % 2 == 1 {
                *s = -*s;
            }
        }
        let c_uncorr = corr_sq(&tiny_a, &alt);
        assert!(c_uncorr.is_finite() && c_uncorr.abs() < 1e-5, "{c_uncorr}");

        let huge = [1e12f32; MIN_PERIOD];
        let c_huge = corr_sq(&huge, &huge);
        assert!(
            c_huge.is_finite() && (c_huge - 1.0).abs() < 1e-5,
            "{c_huge}"
        );
    }

    #[test]
    fn finds_the_period_of_a_voiced_frame() {
        for (f0, want) in [(200.0, 240), (120.0, 400), (380.0, 126)] {
            let (p, c) = period(&voiced(f0, 960, 17)).unwrap();
            assert!(p.abs_diff(want) <= 1, "f0 {f0}: period {p}, want {want}");
            assert!(c > 0.95, "f0 {f0}: corr² {c}");
        }
        assert!(period(&[0.0; 959]).is_none());
    }

    #[test]
    fn compress_removes_one_period_without_clicks_or_pitch_change() {
        let x = voiced(200.0, 960, 0);
        let mut out = Vec::new();
        assert_eq!(compress(&x, 480, &mut out), 240);
        assert_eq!(out.len(), 720);
        assert!(
            max_step(&out) <= max_step(&x) * 1.1,
            "{} vs {}",
            max_step(&out),
            max_step(&x)
        );
        // The next frame continues where the input would have: the output ends on x[959].
        assert_eq!(out[719], x[959]);
        let mut out = Vec::new();
        assert_eq!(compress(&tone(200.0, 960), 480, &mut out), 240);
        let p = crossing_period(&out);
        assert!((p - 240.0).abs() < 2.0, "period {p}");
    }

    #[test]
    fn compress_respects_the_removal_cap() {
        let x = voiced(110.0, 960, 3); // period 436: more than a 320-sample cap
        let mut out = Vec::new();
        assert_eq!(compress(&x, 320, &mut out), 0);
        assert_eq!(out, x);
        out.clear();
        assert!(compress(&x, 480, &mut out) > 400);
    }

    #[test]
    fn loud_noise_is_left_alone_quiet_noise_is_cut() {
        let x = noise(960, 0.3, 1);
        let mut out = Vec::new();
        assert_eq!(compress(&x, 480, &mut out), 0);
        assert_eq!(out, x);
        out.clear();
        assert_eq!(expand(&x, 1, &mut out), 0);
        assert_eq!(out, x);
        let q = noise(960, 1e-3, 2);
        out.clear();
        assert_eq!(compress(&q, 320, &mut out), 320);
        assert_eq!(out.len(), 640);
    }

    #[test]
    fn expand_repeats_one_period_without_clicks_or_pitch_change() {
        let x = voiced(150.0, 960, 5); // period 320
        let mut out = Vec::new();
        let n = expand(&x, 1, &mut out);
        assert!(n.abs_diff(320) <= 1, "{n}");
        assert_eq!(out.len(), 960 + n);
        assert!(max_step(&out) <= max_step(&x) * 1.1);
        assert_eq!(out[out.len() - 1], x[959]);
        let mut out = Vec::new();
        assert_eq!(expand(&tone(150.0, 960), 1, &mut out), 320);
        let p = crossing_period(&out);
        assert!((p - 320.0).abs() < 2.0, "period {p}");
        // A frame's worth: three periods of 320, still continuous at the same pitch.
        let mut out = Vec::new();
        assert_eq!(expand(&tone(150.0, 960), 960, &mut out), 960);
        assert!(max_step(&out) <= max_step(&tone(150.0, 960)) * 1.1);
        let p = crossing_period(&out);
        assert!((p - 320.0).abs() < 2.0, "period {p}");
    }

    #[test]
    fn consecutive_frames_stay_continuous() {
        // Compress every other frame of a long tone: the joins between frames and the
        // cross-fades never step more than the tone itself does.
        let mut out = Vec::new();
        for k in 0..10 {
            let x = voiced(180.0, 960, k * 960);
            if k % 2 == 0 {
                compress(&x, 480, &mut out);
            } else {
                out.extend_from_slice(&x);
            }
        }
        let x = voiced(180.0, 960, 0);
        assert!(max_step(&out) <= max_step(&x) * 1.1);
        assert!(out.len() < 9600 && out.len() > 9600 - 5 * 480);
    }

    fn rms_sq(x: &[f32]) -> f32 {
        mean_sq(x)
    }

    #[test]
    fn merge_aligns_phase_across_pitches_and_offsets() {
        for f0 in [110.0f32, 180.0, 260.0, 370.0] {
            let p = (48_000.0 / f0) as usize;
            let natural = voiced(f0, 960, 0);
            let nat_step = max_step(&natural);
            let nat_rms_sq = rms_sq(&natural[..MERGE_OVERLAP]);
            for off in [0, p / 4, p / 2, (3 * p) / 4] {
                let expanded = voiced(f0, MERGE_OVERLAP, 0);
                let decoded = voiced(f0, 960, off);
                let mut out = Vec::new();
                let _lag = merge(&expanded, &decoded, &mut out);
                assert!(max_step(&out) <= nat_step * 1.15, "f0={f0} off={off}");
                assert!(
                    rms_sq(&out[..MERGE_OVERLAP]) >= nat_rms_sq * 0.5625,
                    "f0={f0} off={off} destructive phase dip"
                );
                assert_eq!(out[out.len() - 1], decoded[decoded.len() - 1]);
            }
        }
    }

    #[test]
    fn merge_handles_noise_silence_and_short_inputs() {
        let mut out = Vec::new();
        assert_eq!(merge(&[0.0; MERGE_OVERLAP], &[], &mut out), 0);
        assert!(out.is_empty());

        assert_eq!(merge(&[0.1], &[0.2, 0.3, 0.4], &mut out), 0);
        assert_eq!(out, [0.2, 0.3, 0.4]);

        out.clear();
        let n1 = noise(MERGE_OVERLAP, 0.25, 11);
        let n2 = noise(960, 0.25, 29);
        let _ = merge(&n1, &n2, &mut out);
        assert!(!out.is_empty());
        assert_eq!(out[out.len() - 1], n2[n2.len() - 1]);

        out.clear();
        let q = [0.0; MERGE_OVERLAP];
        let v = voiced(200.0, 960, 0);
        assert_eq!(merge(&q, &v, &mut out), 0);
        assert_eq!(out.len(), v.len());

        out.clear();
        let v_tail = voiced(200.0, MERGE_OVERLAP, 0);
        assert_eq!(merge(&v_tail, &[0.0; 960], &mut out), 0);
        assert_eq!(out.len(), 960);
    }
}
