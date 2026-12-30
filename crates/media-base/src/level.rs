//! Compact `#![no_std]` audio level metering with RFC 6464 dBov precedence,
//! perceptual dB scaling, asymmetric one-pole ballistics, and speaking hysteresis.

/// Minimum supported audio level callback interval (ms).
pub const MIN_AUDIO_LEVEL_INTERVAL_MS: u32 = 20;
/// Maximum supported audio level callback interval (ms).
pub const MAX_AUDIO_LEVEL_INTERVAL_MS: u32 = 2_000;
/// Default audio level callback interval (ms).
pub const DEFAULT_AUDIO_LEVEL_INTERVAL_MS: u32 = 100;
/// Default RFC 8285 extension ID for RFC 6464 `ssrc-audio-level`.
pub const DEFAULT_AUDIO_LEVEL_EXT_ID: u8 = 1;
/// Duration (ms) to suppress PCM fallback after receiving an RFC 6464 sample.
pub const EXT_HOLD_MS: u64 = 500;
/// Initial adaptive ambient noise floor estimate (dBov).
const DEFAULT_NOISE_FLOOR_DBOV: f32 = 65.0;
/// Lower bound for the adaptive noise floor (keeps loud speech from becoming noise).
const MIN_NOISE_FLOOR_DBOV: f32 = 46.0;
/// Upper bound for the adaptive noise floor (prevents silence from dragging thresholds too low).
const MAX_NOISE_FLOOR_DBOV: f32 = 75.0;
/// Consecutive loud frames required to enter `is_speaking` (rejects single-frame clicks).
const SPEECH_ENTER_FRAMES: u32 = 2;

/// 128-entry LUT mapping dBov attenuation (0..=127) to linear RMS (`10^(-d/20)`).
#[allow(clippy::excessive_precision)]
const DBOV_RMS: [f32; 128] = [
    1.00000000, 0.89125094, 0.79432823, 0.70794578, 0.63095734, 0.56234133, 0.50118723, 0.44668359,
    0.39810717, 0.35481339, 0.31622777, 0.28183829, 0.25118864, 0.22387211, 0.19952623, 0.17782794,
    0.15848932, 0.14125375, 0.12589254, 0.11220185, 0.10000000, 0.08912509, 0.07943282, 0.07079458,
    0.06309573, 0.05623413, 0.05011872, 0.04466836, 0.03981072, 0.03548134, 0.03162278, 0.02818383,
    0.02511886, 0.02238721, 0.01995262, 0.01778279, 0.01584893, 0.01412538, 0.01258925, 0.01122018,
    0.01000000, 0.00891251, 0.00794328, 0.00707946, 0.00630957, 0.00562341, 0.00501187, 0.00446684,
    0.00398107, 0.00354813, 0.00316228, 0.00281838, 0.00251189, 0.00223872, 0.00199526, 0.00177828,
    0.00158489, 0.00141254, 0.00125893, 0.00112202, 0.00100000, 0.00089125, 0.00079433, 0.00070795,
    0.00063096, 0.00056234, 0.00050119, 0.00044668, 0.00039811, 0.00035481, 0.00031623, 0.00028184,
    0.00025119, 0.00022387, 0.00019953, 0.00017783, 0.00015849, 0.00014125, 0.00012589, 0.00011220,
    0.00010000, 0.00008913, 0.00007943, 0.00007079, 0.00006310, 0.00005623, 0.00005012, 0.00004467,
    0.00003981, 0.00003548, 0.00003162, 0.00002818, 0.00002512, 0.00002239, 0.00001995, 0.00001778,
    0.00001585, 0.00001413, 0.00001259, 0.00001122, 0.00001000, 0.00000891, 0.00000794, 0.00000708,
    0.00000631, 0.00000562, 0.00000501, 0.00000447, 0.00000398, 0.00000355, 0.00000316, 0.00000282,
    0.00000251, 0.00000224, 0.00000200, 0.00000178, 0.00000158, 0.00000141, 0.00000126, 0.00000112,
    0.00000100, 0.00000089, 0.00000079, 0.00000071, 0.00000063, 0.00000056, 0.00000050, 0.0,
];

/// `#![no_std]` square root (Newton-Raphson) for RMS metering.
pub(crate) fn sqrt_f32(x: f32) -> f32 {
    if !x.is_finite() || x <= 0.0 {
        return 0.0;
    }
    // IEEE-754 exponent halving keeps the initial guess accurate for quiet signals.
    let mut g = f32::from_bits((x.to_bits() >> 1) + (0x3f80_0000 >> 1));
    for _ in 0..8 {
        g = 0.5 * (g + x / g);
    }
    g
}

#[inline]
pub fn dbov_to_energy(dbov: u8) -> f32 {
    let r = DBOV_RMS[dbov.min(127) as usize];
    r * r
}

/// Convert linear RMS `[0.0, 1.0]` to continuous dBov attenuation `[0.0, 127.0]`.
pub fn rms_to_dbov(rms: f32) -> f32 {
    if !rms.is_finite() || rms <= 0.0 {
        return 127.0;
    }
    if rms >= 1.0 {
        return 0.0;
    }
    if rms <= DBOV_RMS[126] {
        return 127.0;
    }
    let mut lo = 0usize;
    let mut hi = 126usize;
    while lo + 1 < hi {
        let mid = (lo + hi) >> 1;
        if DBOV_RMS[mid] <= rms {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    let upper = DBOV_RMS[lo];
    let lower = DBOV_RMS[hi];
    let frac = (upper - rms) / (upper - lower);
    lo as f32 + frac
}

/// Map continuous dBov attenuation to perceptual normalized level `[0.0, 1.0]` (60 dB floor).
#[inline]
pub fn dbov_to_level(dbov_f: f32) -> f32 {
    ((60.0 - dbov_f) / 60.0).clamp(0.0, 1.0)
}

/// Output of one [`LevelTracker::flush`] window.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LevelOutput {
    pub level: f32,
    pub dbov: u8,
    pub is_speaking: bool,
    pub from_extension: bool,
}

/// Smoothed per-track audio level entry returned by `MediaEngine::poll_audio_levels`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TrackAudioLevel {
    pub participant_id: u32,
    pub track_id: u32,
    pub ssrc: u32,
    pub level: f32,
    pub dbov: u8,
    pub is_speaking: bool,
    pub is_local: bool,
    pub from_extension: bool,
}

/// Zero-alloc per-track energy accumulator, asymmetric smoother, and speaking detector.
#[derive(Debug, Clone, Copy)]
pub struct LevelTracker {
    energy_sum: f32,
    frame_count: u32,
    ext_frames: u32,
    voice_votes: u32,
    last_ext_ms: u64,
    smoothed: f32,
    is_speaking: bool,
    speech_frames: u32,
    peak_speech_frames: u32,
    silence_ms: u32,
    noise_floor_dbov: f32,
    emitted_active: bool,
    last_from_ext: bool,
}

impl Default for LevelTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl LevelTracker {
    pub const fn new() -> Self {
        Self {
            energy_sum: 0.0,
            frame_count: 0,
            ext_frames: 0,
            voice_votes: 0,
            last_ext_ms: 0,
            smoothed: 0.0,
            is_speaking: false,
            speech_frames: 0,
            peak_speech_frames: 0,
            silence_ms: 0,
            noise_floor_dbov: DEFAULT_NOISE_FLOOR_DBOV,
            emitted_active: false,
            last_from_ext: false,
        }
    }

    #[inline]
    fn enter_thresholds(&self) -> (f32, f32) {
        (
            (self.noise_floor_dbov - 10.0).clamp(34.0, 45.0),
            (self.noise_floor_dbov - 6.0).clamp(40.0, 55.0),
        )
    }

    #[inline]
    fn hold_thresholds(&self) -> (f32, f32) {
        (
            (self.noise_floor_dbov - 6.0).clamp(38.0, 55.0),
            (self.noise_floor_dbov - 3.0).clamp(42.0, 60.0),
        )
    }

    #[inline]
    fn record_speech_frame(&mut self, loud: bool) {
        if loud {
            self.speech_frames = self.speech_frames.saturating_add(1);
            self.peak_speech_frames = self.peak_speech_frames.max(self.speech_frames);
        } else {
            self.speech_frames = 0;
        }
    }

    pub fn record_ext(&mut self, dbov: u8, voice: bool, now_ms: u64) {
        let dbov_clamped = dbov.min(127);
        self.energy_sum += dbov_to_energy(dbov_clamped);
        self.frame_count = self.frame_count.saturating_add(1);
        self.ext_frames = self.ext_frames.saturating_add(1);
        if voice {
            self.voice_votes = self.voice_votes.saturating_add(1);
        }
        let (enter_dbov, enter_voice_dbov) = self.enter_thresholds();
        let dbov_f = f32::from(dbov_clamped);
        self.record_speech_frame(dbov_f <= enter_dbov || (voice && dbov_f <= enter_voice_dbov));
        self.last_ext_ms = now_ms.max(1);
    }

    #[inline]
    pub fn using_ext(&self, now_ms: u64) -> bool {
        self.last_ext_ms != 0
            && now_ms >= self.last_ext_ms
            && now_ms - self.last_ext_ms <= EXT_HOLD_MS
    }

    pub fn record_rms(&mut self, rms: f32) {
        let r = if rms.is_finite() {
            rms.clamp(0.0, 1.0)
        } else {
            0.0
        };
        self.energy_sum += r * r;
        self.frame_count = self.frame_count.saturating_add(1);
        let (enter_dbov, _) = self.enter_thresholds();
        self.record_speech_frame(rms_to_dbov(r) <= enter_dbov);
    }

    pub fn force_silence(&mut self) {
        self.energy_sum = 0.0;
        self.frame_count = 0;
        self.ext_frames = 0;
        self.voice_votes = 0;
        self.smoothed = 0.0;
        self.is_speaking = false;
        self.speech_frames = 0;
        self.peak_speech_frames = 0;
        self.silence_ms = 0;
        self.last_from_ext = false;
    }

    pub fn reset(&mut self) {
        *self = Self::new();
    }

    #[inline]
    pub fn emitted_active(&self) -> bool {
        self.emitted_active
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        self.frame_count > 0 || self.smoothed > 0.0 || self.is_speaking || self.emitted_active
    }

    pub fn flush(&mut self, dt_ms: u32) -> Option<LevelOutput> {
        let frames = self.frame_count;
        let (raw_dbov_f, raw_level, from_ext, ext_voice) = if frames > 0 {
            let mean_energy = self.energy_sum / frames as f32;
            let dbov_f = rms_to_dbov(sqrt_f32(mean_energy));
            let ext = self.ext_frames > 0;
            let voice =
                self.ext_frames > 0 && self.voice_votes.saturating_mul(2) >= self.ext_frames;
            (dbov_f, dbov_to_level(dbov_f), ext, voice)
        } else {
            (127.0, 0.0, false, false)
        };
        let peak_frames = self.peak_speech_frames;
        self.peak_speech_frames = 0;
        if frames == 0 {
            self.speech_frames = 0;
        }
        self.energy_sum = 0.0;
        self.frame_count = 0;
        self.ext_frames = 0;
        self.voice_votes = 0;

        let dt = (dt_ms as f32).clamp(1.0, MAX_AUDIO_LEVEL_INTERVAL_MS as f32);
        if frames > 0 && raw_dbov_f < 120.0 {
            if raw_dbov_f > self.noise_floor_dbov {
                let target = raw_dbov_f.min(MAX_NOISE_FLOOR_DBOV);
                let a = dt / (400.0 + dt);
                self.noise_floor_dbov += a * (target - self.noise_floor_dbov);
            } else if raw_dbov_f >= MIN_NOISE_FLOOR_DBOV {
                let a = dt / (1_200.0 + dt);
                self.noise_floor_dbov += a * (raw_dbov_f - self.noise_floor_dbov);
            }
        }
        let tau = if raw_level > self.smoothed {
            35.0
        } else {
            200.0
        };
        let alpha = dt / (tau + dt);
        self.smoothed += alpha * (raw_level - self.smoothed);
        if self.smoothed < 0.005 {
            self.smoothed = 0.0;
        }

        let (hold_dbov, hold_voice_dbov) = self.hold_thresholds();
        let above_hold = raw_dbov_f <= hold_dbov || (ext_voice && raw_dbov_f <= hold_voice_dbov);

        if !self.is_speaking {
            if peak_frames >= SPEECH_ENTER_FRAMES {
                self.is_speaking = true;
                self.silence_ms = 0;
            }
        } else if above_hold {
            self.silence_ms = 0;
        } else {
            self.silence_ms = self.silence_ms.saturating_add(dt_ms);
            if self.silence_ms >= 300 {
                self.is_speaking = false;
                self.speech_frames = 0;
                self.silence_ms = 0;
            }
        }

        let dbov = if self.smoothed <= 0.0 {
            127
        } else {
            ((60.0 * (1.0 - self.smoothed)) + 0.5).clamp(0.0, 127.0) as u8
        };

        let active = self.smoothed > 0.0 || self.is_speaking;
        if active {
            self.emitted_active = true;
            if frames > 0 {
                self.last_from_ext = from_ext;
            }
            Some(LevelOutput {
                level: self.smoothed,
                dbov,
                is_speaking: self.is_speaking,
                from_extension: self.last_from_ext,
            })
        } else if self.emitted_active {
            self.emitted_active = false;
            self.last_from_ext = false;
            Some(LevelOutput {
                level: 0.0,
                dbov: 127,
                is_speaking: false,
                from_extension: false,
            })
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lut_accuracy_and_clamping() {
        assert!((rms_to_dbov(1.0) - 0.0).abs() < 0.01);
        assert!((rms_to_dbov(0.501_187_2) - 6.0).abs() < 0.05);
        assert!((rms_to_dbov(0.1) - 20.0).abs() < 0.05);
        assert!((rms_to_dbov(0.01) - 40.0).abs() < 0.05);
        assert!((rms_to_dbov(0.001) - 60.0).abs() < 0.05);
        assert_eq!(rms_to_dbov(0.0), 127.0);
        assert_eq!(rms_to_dbov(-0.5), 127.0);
        assert_eq!(rms_to_dbov(f32::NAN), 127.0);
        assert_eq!(rms_to_dbov(f32::INFINITY), 127.0);
        assert_eq!(rms_to_dbov(f32::NEG_INFINITY), 127.0);
        assert!((dbov_to_level(0.0) - 1.0).abs() < 1e-6);
        assert!((dbov_to_level(30.0) - 0.5).abs() < 1e-6);
        assert_eq!(dbov_to_level(60.0), 0.0);
        assert_eq!(dbov_to_level(90.0), 0.0);
    }

    #[test]
    fn using_ext_rejects_backward_clock() {
        let mut t = LevelTracker::new();
        t.record_ext(10, true, 500);
        assert!(t.using_ext(500));
        assert!(t.using_ext(1_000));
        assert!(!t.using_ext(1_001));
        assert!(!t.using_ext(499));
    }

    #[test]
    fn attack_is_faster_than_release_and_snaps_to_zero() {
        let mut t = LevelTracker::new();
        t.record_rms(1.0);
        t.record_rms(1.0);
        let rise = t.flush(100).unwrap();
        assert!(rise.level > 0.7);
        assert!(rise.is_speaking);

        let after_attack = rise.level;
        t.record_rms(0.0);
        let decay = t.flush(100).unwrap();
        assert!(decay.level < after_attack);
        assert!(after_attack - decay.level < 0.4);

        let mut emitted_zero = false;
        for _ in 0..40 {
            if let Some(out) = t.flush(100) {
                if out.level == 0.0 && !out.is_speaking {
                    emitted_zero = true;
                    break;
                }
            }
        }
        assert!(emitted_zero, "expected single trailing zero");
        assert_eq!(t.flush(100), None, "expected idle suppression after zero");
    }

    #[test]
    fn speaking_hysteresis_and_voice_bit() {
        let mut t = LevelTracker::new();
        // Moderate speech (-40 dBov) needs >= 40 ms to enter.
        t.record_ext(40, false, 10);
        let first = t.flush(20).unwrap();
        assert!(!first.is_speaking);
        t.record_ext(40, false, 30);
        let second = t.flush(20).unwrap();
        assert!(second.is_speaking);
        assert!(second.from_extension);

        // Hold for 200 ms below -55 dBov stays speaking, exits at >= 300 ms.
        t.record_ext(127, false, 130);
        assert!(t.flush(100).unwrap().is_speaking);
        t.record_ext(127, false, 230);
        assert!(t.flush(100).unwrap().is_speaking);
        t.record_ext(127, false, 330);
        assert!(!t.flush(100).unwrap().is_speaking);

        // RFC 6464 voice bit allows quieter speech (-52 dBov) to trigger speaking.
        let mut v = LevelTracker::new();
        v.record_ext(52, true, 10);
        assert!(!v.flush(20).unwrap().is_speaking);
        v.record_ext(52, true, 30);
        assert!(v.flush(20).unwrap().is_speaking);
    }

    #[test]
    fn force_silence_emits_one_trailing_zero_then_suppresses() {
        let mut t = LevelTracker::new();
        t.record_rms(0.5);
        assert!(t.flush(100).unwrap().level > 0.5);
        t.force_silence();
        let zero = t.flush(100).unwrap();
        assert_eq!(zero.level, 0.0);
        assert_eq!(zero.dbov, 127);
        assert!(!zero.is_speaking);
        assert!(!zero.from_extension);
        assert_eq!(t.flush(100), None);
    }

    #[test]
    fn single_frame_click_ignored_and_noisy_room_releases() {
        // Single loud frame followed by silence in a 100 ms window must not trigger speaking.
        let mut click = LevelTracker::new();
        click.record_ext(10, true, 10);
        for i in 1..5 {
            click.record_ext(127, false, 10 + i * 20);
        }
        assert!(!click.flush(100).unwrap().is_speaking);

        // Steady -50 dBov ambient noise adapts the noise floor and releases is_speaking.
        let mut noisy = LevelTracker::new();
        noisy.record_ext(25, true, 10);
        noisy.record_ext(25, true, 30);
        assert!(noisy.flush(100).unwrap().is_speaking);
        let mut released = false;
        for step in 1..=60u64 {
            for f in 0..5u64 {
                noisy.record_ext(50, false, step * 100 + f * 20);
            }
            if let Some(out) = noisy.flush(100) {
                if !out.is_speaking {
                    released = true;
                    break;
                }
            }
        }
        assert!(
            released,
            "expected adaptive noise floor to release steady -50 dBov noise"
        );

        // Continuous speech well above the -50 dBov room floor stays speaking.
        for f in 0..5u64 {
            noisy.record_ext(32, true, 7_000 + f * 20);
        }
        assert!(noisy.flush(100).unwrap().is_speaking);
    }
}
