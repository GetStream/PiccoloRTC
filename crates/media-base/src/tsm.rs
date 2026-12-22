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
const MAX_FRAME: usize = 2 * MAX_PERIOD * 2; // 40 ms, the most `period` looks at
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
    let (mut num, mut ea, mut eb) = (0f32, 0f32, 0f32);
    for (x, y) in a.iter().zip(b) {
        num += x * y;
        ea += x * x;
        eb += y * y;
    }
    if ea <= 0.0 || eb <= 0.0 {
        return 0.0;
    }
    num * num.abs() / (ea * eb)
}

/// The pitch period of `x` (samples, 48 kHz) and the signed squared correlation of
/// its first two periods, or None if `x` is shorter than two longest periods.
/// Coarse search on a 4x decimated copy, then refined at full rate.
pub fn period(x: &[f32]) -> Option<(usize, f32)> {
    if x.len() < 2 * MAX_PERIOD {
        return None;
    }
    let n = x.len().min(MAX_FRAME) / DECIM;
    let mut d = [0f32; MAX_FRAME / DECIM];
    for (i, v) in d[..n].iter_mut().enumerate() {
        *v = x[i * DECIM..(i + 1) * DECIM].iter().sum();
    }
    const QS: usize = (MAX_PERIOD - MIN_PERIOD) / DECIM + 1;
    let mut c = [0f32; QS];
    for (k, v) in c.iter_mut().enumerate() {
        let q = MIN_PERIOD / DECIM + k;
        *v = corr_sq(&d[..q], &d[q..2 * q]);
    }
    // Multiples of the period correlate as well as the period: take the shortest lag
    // within 10% of the best.
    let best = c.iter().copied().fold(f32::MIN, f32::max);
    let mut k = c.iter().position(|&v| v >= best * 0.9).unwrap_or(0);
    while k + 1 < QS && c[k + 1] > c[k] {
        k += 1; // the peak of that lobe
    }
    let best_q = MIN_PERIOD / DECIM + k;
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
    for i in 0..p {
        let w = (i as f32 + 0.5) / p as f32;
        out.push(x[i] * (1.0 - w) + x[p + i] * w);
    }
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
        for i in 0..p {
            let w = (i as f32 + 0.5) / p as f32;
            out.push(x[p + i] * (1.0 - w) + x[i] * w);
        }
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
