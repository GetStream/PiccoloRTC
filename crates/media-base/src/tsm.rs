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
/// Normalized correlation two adjacent periods need to be merged (compress) or
/// repeated (expand). Squared, because the search compares squares.
const VOICED_SQ: f32 = 0.85 * 0.85;
const EXPAND_SQ: f32 = 0.6 * 0.6;
/// Mean square below which a frame counts as quiet (about -50 dBFS): any cut is
/// inaudible there, periodic or not.
const QUIET: f32 = 1e-5;

fn mean_sq(x: &[f32]) -> f32 {
    let mut acc = [0.0f32; 4];
    let chunks = x.chunks_exact(4);
    let rem = chunks.remainder();
    for c in chunks {
        acc[0] += c[0] * c[0];
        acc[1] += c[1] * c[1];
        acc[2] += c[2] * c[2];
        acc[3] += c[3] * c[3];
    }
    let mut sum = (acc[0] + acc[1]) + (acc[2] + acc[3]);
    for &v in rem {
        sum += v * v;
    }
    sum / x.len().max(1) as f32
}

/// Signed squared normalized correlation of `a` and `b` (same length).
fn corr_sq(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let (mut num, mut ea, mut eb) = ([0.0f64; 2], [0.0f64; 2], [0.0f64; 2]);
    let a_chunks = a[..n].chunks_exact(2);
    let b_chunks = b[..n].chunks_exact(2);
    let a_rem = a_chunks.remainder();
    let b_rem = b_chunks.remainder();
    for (ca, cb) in a_chunks.zip(b_chunks) {
        let (x0, y0) = (ca[0] as f64, cb[0] as f64);
        let (x1, y1) = (ca[1] as f64, cb[1] as f64);
        num[0] += x0 * y0;
        num[1] += x1 * y1;
        ea[0] += x0 * x0;
        ea[1] += x1 * x1;
        eb[0] += y0 * y0;
        eb[1] += y1 * y1;
    }
    let mut num_s = num[0] + num[1];
    let mut ea_s = ea[0] + ea[1];
    let mut eb_s = eb[0] + eb[1];
    for (&x, &y) in a_rem.iter().zip(b_rem) {
        let (x, y) = (x as f64, y as f64);
        num_s += x * y;
        ea_s += x * x;
        eb_s += y * y;
    }
    let denom = ea_s * eb_s;
    if denom <= 0.0 || !denom.is_finite() {
        return 0.0;
    }
    (num_s * num_s.abs() / denom) as f32
}

fn decimate(x: &[f32], out: &mut [f32]) {
    for (v, chunk) in out.iter_mut().zip(x.chunks_exact(DECIM)) {
        *v = (chunk[0] + chunk[1]) + (chunk[2] + chunk[3]);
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
    let n = a.len().min(b.len());
    if n == 0 {
        return;
    }
    let start = out.len();
    out.resize(start + n, 0.0);
    let dst = &mut out[start..start + n];
    let inv = 1.0 / n as f32;
    let a_chunks = a[..n].chunks_exact(4);
    let b_chunks = b[..n].chunks_exact(4);
    let a_rem = a_chunks.remainder();
    let b_rem = b_chunks.remainder();
    let dst_chunks = dst.chunks_exact_mut(4);
    let dst_split = n - (n % 4);
    let mut i = 0usize;
    for (o, (ca, cb)) in dst_chunks.zip(a_chunks.zip(b_chunks)) {
        let base = i as f32 + 0.5;
        let w0 = base * inv;
        let w1 = (base + 1.0) * inv;
        let w2 = (base + 2.0) * inv;
        let w3 = (base + 3.0) * inv;
        o[0] = ca[0] * (1.0 - w0) + cb[0] * w0;
        o[1] = ca[1] * (1.0 - w1) + cb[1] * w1;
        o[2] = ca[2] * (1.0 - w2) + cb[2] * w2;
        o[3] = ca[3] * (1.0 - w3) + cb[3] * w3;
        i += 4;
    }
    for (j, (o, (&x, &y))) in dst[dst_split..]
        .iter_mut()
        .zip(a_rem.iter().zip(b_rem))
        .enumerate()
    {
        let w = ((dst_split + j) as f32 + 0.5) * inv;
        *o = x * (1.0 - w) + y * w;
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
}
