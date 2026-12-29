//! Local multi-source mixing with per-source gain and an output peak limiter.

/// Mixes up to N sources into one mono block and applies a look-ahead-free peak
/// limiter (fast attack, slow release) so the sum never clips.
use alloc::vec;
use alloc::vec::Vec;

pub struct Mixer {
    acc: Vec<f32>,
    gain: f32,
    release: f32,
    pub limited_blocks: u64,
}

impl Mixer {
    pub fn new(block: usize) -> Self {
        Mixer {
            acc: vec![0.0; block],
            gain: 1.0,
            release: 0.0005,
            limited_blocks: 0,
        }
    }

    pub fn begin(&mut self) {
        self.acc.fill(0.0);
    }

    pub fn add(&mut self, src: &[f32], gain: f32) {
        if !gain.is_finite() {
            return;
        }
        for (a, s) in self.acc.iter_mut().zip(src) {
            let v = s * gain;
            if v.is_finite() {
                *a += v;
            }
        }
    }

    /// Finish the block into `out` (same length as the block).
    pub fn finish(&mut self, out: &mut [f32]) {
        const CEIL: f32 = 0.95;
        let mut limited = false;
        for (o, &a) in out.iter_mut().zip(&self.acc) {
            let s = if a.is_finite() { a } else { 0.0 };
            self.gain = (self.gain + self.release).min(1.0);
            if s.abs() * self.gain > CEIL {
                self.gain = CEIL / s.abs();
                limited = true;
            }
            *o = (s * self.gain).clamp(-CEIL, CEIL);
        }
        if limited {
            self.limited_blocks += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_and_limits() {
        let mut m = Mixer::new(4);
        let mut out = [0.0; 4];
        m.begin();
        m.add(&[0.1, 0.2, -0.1, 0.0], 1.0);
        m.add(&[0.1, 0.1, -0.1, 0.0], 0.5);
        m.finish(&mut out);
        assert!((out[0] - 0.15).abs() < 1e-6 && (out[2] + 0.15).abs() < 1e-6);
        m.begin();
        for _ in 0..8 {
            m.add(&[0.9, -0.9, 0.9, -0.9], 1.0);
        }
        m.finish(&mut out);
        assert!(out.iter().all(|s| s.abs() <= 0.95 + 1e-6));
        assert_eq!(m.limited_blocks, 1);
    }

    #[test]
    fn sanitizes_nan_and_inf() {
        let mut m = Mixer::new(4);
        let mut out = [0.0; 4];
        m.begin();
        m.add(&[f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.25], 1.0);
        m.finish(&mut out);
        assert_eq!(out, [0.0, 0.0, 0.0, 0.25]);
    }

    #[test]
    fn non_finite_source_does_not_silence_other_sources() {
        let mut m = Mixer::new(4);
        let mut out = [0.0; 4];
        m.begin();
        m.add(&[0.25, 0.25, 0.25, 0.25], 1.0);
        m.add(&[f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.5], 0.0);
        m.add(&[f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.0], 1.0);
        m.add(&[0.5, 0.5, 0.5, 0.5], f32::NAN);
        m.finish(&mut out);
        assert_eq!(out, [0.25, 0.25, 0.25, 0.25]);
    }
}
