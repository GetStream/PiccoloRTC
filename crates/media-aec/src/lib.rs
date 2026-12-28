//! Safe, zero-allocation steady-state wrapper around `sonora`'s pure-Rust SIMD AEC3.
//!
//! Operates on 48 kHz mono float PCM in 10 ms (480-sample) or 20 ms (960-sample)
//! frames. All buffers are preallocated at construction time.
#![forbid(unsafe_code)]

use sonora::config::EchoCanceller as AecConfig;
use sonora::{AudioProcessing, Config, StreamConfig};

/// Supported sample rate in Hz.
pub const SAMPLE_RATE_HZ: u32 = 48_000;
/// 10 ms mono frame at 48 kHz (native AEC3 step size).
pub const SUBFRAME_SAMPLES: usize = 480;
/// 20 ms mono frame at 48 kHz (PiccoloRTC audio engine frame size).
pub const FRAME_SAMPLES: usize = 960;
/// Upper bound for reported OS playout-to-capture delay in ms.
pub const MAX_STREAM_DELAY_MS: i32 = 500;

/// Latest acoustic echo cancellation diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct AecMetrics {
    /// Echo Return Loss in dB (`10 log10(P_far / P_echo)`).
    pub erl_db: Option<f64>,
    /// Echo Return Loss Enhancement in dB (`10 log10(P_echo / P_out)`).
    pub erle_db: Option<f64>,
    /// Instantaneous estimated echo delay in ms.
    pub delay_ms: Option<i32>,
}

/// Mono 48 kHz pure-Rust SIMD Echo Canceller 3.
pub struct EchoCanceller {
    apm: AudioProcessing,
    stream_delay_ms: i32,
    render_in: [f32; SUBFRAME_SAMPLES],
    render_out: [f32; SUBFRAME_SAMPLES],
    capture_in: [f32; SUBFRAME_SAMPLES],
    capture_out: [f32; SUBFRAME_SAMPLES],
}

impl Default for EchoCanceller {
    fn default() -> Self {
        Self::new()
    }
}

impl EchoCanceller {
    /// Construct a new 48 kHz mono AEC3 instance with preallocated scratch buffers.
    pub fn new() -> Self {
        let mut apm = build_apm();
        let _ = apm.set_stream_delay_ms(0);
        Self {
            apm,
            stream_delay_ms: 0,
            render_in: [0.0; SUBFRAME_SAMPLES],
            render_out: [0.0; SUBFRAME_SAMPLES],
            capture_in: [0.0; SUBFRAME_SAMPLES],
            capture_out: [0.0; SUBFRAME_SAMPLES],
        }
    }

    /// Update the estimated OS playout-to-capture delay in ms (clamped to `0..=500`).
    pub fn set_stream_delay_ms(&mut self, delay_ms: i32) {
        let clamped = delay_ms.clamp(0, MAX_STREAM_DELAY_MS);
        self.stream_delay_ms = clamped;
        let _ = self.apm.set_stream_delay_ms(clamped);
    }

    /// Current clamped stream delay hint in ms.
    pub fn stream_delay_ms(&self) -> i32 {
        self.stream_delay_ms
    }

    /// Feed one 10 ms (480-sample) far-end render frame into the echo reference.
    /// Wrong-length slices are ignored safely. Non-finite samples are zeroed.
    pub fn analyze_render_10ms(&mut self, pcm: &[f32]) {
        if pcm.len() != SUBFRAME_SAMPLES {
            return;
        }
        copy_sanitized(pcm, &mut self.render_in);
        let _ = self
            .apm
            .process_render_f32(&[&self.render_in[..]], &mut [&mut self.render_out[..]]);
    }

    /// Feed one 20 ms (960-sample) far-end render frame as two consecutive 10 ms subframes.
    pub fn analyze_render_20ms(&mut self, pcm: &[f32]) {
        if pcm.len() != FRAME_SAMPLES {
            return;
        }
        self.analyze_render_10ms(&pcm[..SUBFRAME_SAMPLES]);
        self.analyze_render_10ms(&pcm[SUBFRAME_SAMPLES..]);
    }

    /// Cancel echo from one 10 ms (480-sample) microphone capture frame in place.
    /// Wrong-length slices are ignored safely. Non-finite samples are zeroed.
    pub fn process_capture_10ms(&mut self, pcm: &mut [f32]) {
        if pcm.len() != SUBFRAME_SAMPLES {
            return;
        }
        copy_sanitized(pcm, &mut self.capture_in);
        let _ = self.apm.set_stream_delay_ms(self.stream_delay_ms);
        let _ = self
            .apm
            .process_capture_f32(&[&self.capture_in[..]], &mut [&mut self.capture_out[..]]);
        copy_sanitized(&self.capture_out, pcm);
    }

    /// Cancel echo from one 20 ms (960-sample) microphone capture frame in place.
    pub fn process_capture_20ms(&mut self, pcm: &mut [f32]) {
        if pcm.len() != FRAME_SAMPLES {
            return;
        }
        self.process_capture_10ms(&mut pcm[..SUBFRAME_SAMPLES]);
        self.process_capture_10ms(&mut pcm[SUBFRAME_SAMPLES..]);
    }

    /// Reset adaptive filter state while preserving the configured stream delay.
    pub fn reset(&mut self) {
        self.apm = build_apm();
        let _ = self.apm.set_stream_delay_ms(self.stream_delay_ms);
        self.render_in.fill(0.0);
        self.render_out.fill(0.0);
        self.capture_in.fill(0.0);
        self.capture_out.fill(0.0);
    }

    /// Return current ERL, ERLE, and delay estimate reported by AEC3.
    pub fn metrics(&self) -> AecMetrics {
        let s = self.apm.statistics();
        AecMetrics {
            erl_db: s.echo_return_loss,
            erle_db: s.echo_return_loss_enhancement,
            delay_ms: s.delay_ms,
        }
    }
}

fn build_apm() -> AudioProcessing {
    let stream_cfg = StreamConfig::new(SAMPLE_RATE_HZ, 1);
    let config = Config {
        echo_canceller: Some(AecConfig::default()),
        ..Config::default()
    };
    AudioProcessing::builder()
        .config(config)
        .capture_config(stream_cfg)
        .render_config(stream_cfg)
        .build()
}

fn copy_sanitized(src: &[f32], dst: &mut [f32]) {
    for (d, &s) in dst.iter_mut().zip(src.iter()) {
        *d = if s.is_finite() { s } else { 0.0 };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::f32::consts::TAU;

    fn next_noise(state: &mut u32) -> f32 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        *state = x;
        ((x as f32) / (u32::MAX as f32)) * 2.0 - 1.0
    }

    fn speech_like_signal(total_samples: usize, seed: u32, carrier_hz: f32) -> Vec<f32> {
        let mut rng = seed;
        let mut out = vec![0.0f32; total_samples];
        let mut lp = 0.0f32;
        for (i, s) in out.iter_mut().enumerate() {
            let t = i as f32 / SAMPLE_RATE_HZ as f32;
            let raw = next_noise(&mut rng);
            lp += 0.18 * (raw - lp);
            let burst = (0.5 + 0.5 * (TAU * 3.2 * t).sin()).powf(1.5);
            let harmonic =
                0.35 * (TAU * carrier_hz * t).sin() + 0.25 * (TAU * (carrier_hz * 2.13) * t).sin();
            *s = (0.65 * lp + 0.35 * harmonic) * burst * 0.55;
        }
        out
    }

    fn rms(samples: &[f32]) -> f64 {
        let sum: f64 = samples.iter().map(|&x| f64::from(x) * f64::from(x)).sum();
        (sum / samples.len().max(1) as f64).sqrt()
    }

    fn run_echo_case(delay_ms: usize, poison_first: bool) -> (f64, bool) {
        let total_frames = 125; // 2.5 s of 20 ms frames
        let total_samples = total_frames * FRAME_SAMPLES;
        let delay_samples = delay_ms * (SAMPLE_RATE_HZ as usize / 1000);
        let far = speech_like_signal(total_samples, 0x1234_5678, 290.0);

        let mut aec = EchoCanceller::new();
        aec.set_stream_delay_ms(delay_ms as i32);

        if poison_first {
            let bad_render = [f32::NAN; FRAME_SAMPLES];
            let mut bad_capture = [f32::INFINITY; FRAME_SAMPLES];
            bad_capture[1] = f32::NEG_INFINITY;
            aec.analyze_render_20ms(&bad_render);
            aec.process_capture_20ms(&mut bad_capture);
            assert!(bad_capture.iter().all(|s| s.is_finite()));
        }

        let measure_start = 75 * FRAME_SAMPLES; // final 1.0 s
        let mut raw_sq = 0.0f64;
        let mut out_sq = 0.0f64;
        let mut all_finite = true;
        let mut cap = [0.0f32; FRAME_SAMPLES];

        for frame in 0..total_frames {
            let start = frame * FRAME_SAMPLES;
            let render = &far[start..start + FRAME_SAMPLES];
            for (i, c) in cap.iter_mut().enumerate() {
                let idx = start + i;
                *c = if idx >= delay_samples {
                    far[idx - delay_samples] * 0.6
                } else {
                    0.0
                };
            }
            let raw_frame = cap;
            aec.analyze_render_20ms(render);
            aec.process_capture_20ms(&mut cap);

            if !cap.iter().all(|s| s.is_finite()) {
                all_finite = false;
            }
            if start >= measure_start {
                raw_sq += raw_frame
                    .iter()
                    .map(|&x| f64::from(x) * f64::from(x))
                    .sum::<f64>();
                out_sq += cap
                    .iter()
                    .map(|&x| f64::from(x) * f64::from(x))
                    .sum::<f64>();
            }
        }
        let atten_db = 10.0 * (raw_sq / out_sq.max(1e-12)).log10();
        (atten_db, all_finite)
    }

    #[test]
    fn cancels_delayed_far_end_echo() {
        for delay_ms in [40usize, 80usize] {
            let (atten_db, all_finite) = run_echo_case(delay_ms, false);
            assert!(all_finite, "non-finite output for delay={delay_ms} ms");
            assert!(
                atten_db >= 15.0,
                "expected >= 15 dB echo attenuation at {delay_ms} ms delay, got {atten_db:.2} dB"
            );
        }
    }

    #[test]
    fn preserves_near_end_during_double_talk() {
        let converge_frames = 75; // 1.5 s
        let dt_frames = 50; // 1.0 s
        let total_frames = converge_frames + dt_frames;
        let total_samples = total_frames * FRAME_SAMPLES;
        let delay_samples = 40 * (SAMPLE_RATE_HZ as usize / 1000);

        let far = speech_like_signal(total_samples, 0xCAFE_BABE, 260.0);
        let near = speech_like_signal(total_samples, 0x9E37_79B9, 640.0);

        let mut aec = EchoCanceller::new();
        aec.set_stream_delay_ms(40);

        let mut cap = [0.0f32; FRAME_SAMPLES];
        let mut near_out = Vec::with_capacity(dt_frames * FRAME_SAMPLES);
        let mut near_ref = Vec::with_capacity(dt_frames * FRAME_SAMPLES);

        for frame in 0..total_frames {
            let start = frame * FRAME_SAMPLES;
            let render = &far[start..start + FRAME_SAMPLES];
            for (i, c) in cap.iter_mut().enumerate() {
                let idx = start + i;
                let echo = if idx >= delay_samples {
                    far[idx - delay_samples] * 0.6
                } else {
                    0.0
                };
                let ne = if frame >= converge_frames {
                    near[idx]
                } else {
                    0.0
                };
                *c = echo + ne;
            }
            aec.analyze_render_20ms(render);
            aec.process_capture_20ms(&mut cap);
            if frame >= converge_frames {
                near_out.extend_from_slice(&cap);
                near_ref.extend_from_slice(&near[start..start + FRAME_SAMPLES]);
            }
        }
        let ref_rms = rms(&near_ref);
        let out_rms = rms(&near_out);
        assert!(
            out_rms >= ref_rms * 0.4,
            "near-end suppressed too heavily: out_rms={out_rms:.4}, ref_rms={ref_rms:.4}"
        );
        assert!(near_out.iter().all(|s| s.is_finite()));
    }

    #[test]
    fn sanitizes_non_finite_samples_without_poisoning() {
        let (atten_db, all_finite) = run_echo_case(40, true);
        assert!(all_finite, "non-finite output after NaN/Inf input");
        assert!(
            atten_db >= 15.0,
            "AEC poisoned after NaN/Inf input: atten={atten_db:.2} dB"
        );
    }

    #[test]
    fn ignores_wrong_length_and_clamps_delay() {
        let mut aec = EchoCanceller::new();
        aec.set_stream_delay_ms(-25);
        assert_eq!(aec.stream_delay_ms(), 0);
        aec.set_stream_delay_ms(9999);
        assert_eq!(aec.stream_delay_ms(), MAX_STREAM_DELAY_MS);

        let mut short = [0.25f32; 12];
        aec.analyze_render_10ms(&short);
        aec.analyze_render_20ms(&short);
        aec.process_capture_10ms(&mut short);
        aec.process_capture_20ms(&mut short);
        assert!(short.iter().all(|&x| x == 0.25));

        aec.reset();
        assert_eq!(aec.stream_delay_ms(), MAX_STREAM_DELAY_MS);
        let _ = aec.metrics();
    }
}
