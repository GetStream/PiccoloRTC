//! Shared helpers for the integration tests: WAV loading, loss patterns and
//! objective metrics (SNR, correlation, mel-band log-spectral distance).
#![allow(dead_code)]

use media_codec_opus::{Decoder, DredDecoder, Encoder, FRAME_SAMPLES, MAX_PACKET_BYTES};
use std::path::PathBuf;

pub fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/audio")
        .join(name)
}

/// Loads a 48 kHz mono s16 WAV as f32 in ±1.
pub fn load_wav(name: &str) -> Vec<f32> {
    let mut r = hound::WavReader::open(fixture(name)).expect("open wav fixture");
    let spec = r.spec();
    assert_eq!(spec.sample_rate, 48_000, "{name}: expected 48 kHz");
    assert_eq!(spec.channels, 1, "{name}: expected mono");
    assert_eq!(spec.bits_per_sample, 16, "{name}: expected s16");
    r.samples::<i16>()
        .map(|s| s.expect("sample") as f32 / 32768.0)
        .collect()
}

/// Splits into whole 20 ms frames (drops the tail).
pub fn frames(pcm: &[f32]) -> Vec<&[f32]> {
    pcm.chunks_exact(FRAME_SAMPLES).collect()
}

pub fn encode_all(enc: &mut Encoder, pcm: &[f32]) -> Vec<Vec<u8>> {
    let mut out = [0u8; MAX_PACKET_BYTES];
    frames(pcm)
        .into_iter()
        .map(|f| {
            let n = enc.encode(f, &mut out).expect("encode");
            out[..n].to_vec()
        })
        .collect()
}

/// How lost frames are filled in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    /// Decoder PLC (classic or Deep PLC depending on decoder features).
    Plc,
    /// DRED from the next received packet, PLC where DRED does not cover.
    Dred,
}

#[derive(Default, Debug)]
pub struct DecodeStats {
    pub dred_frames: usize,
    pub plc_frames: usize,
}

/// Decodes a packet sequence with `lost[i]` frames missing. Output has one
/// 960-sample frame per packet.
pub fn decode_with_loss(
    dec: &mut Decoder,
    packets: &[Vec<u8>],
    lost: &[bool],
    recovery: Recovery,
) -> (Vec<f32>, DecodeStats) {
    let mut out = vec![0f32; packets.len() * FRAME_SAMPLES];
    let mut stats = DecodeStats::default();
    let mut dred = DredDecoder::new().unwrap();
    let mut gap_start: Option<usize> = None;
    for (i, pkt) in packets.iter().enumerate() {
        if lost[i] {
            gap_start.get_or_insert(i);
            continue;
        }
        if let Some(g) = gap_start.take() {
            let k = i - g;
            let mut info = None;
            if recovery == Recovery::Dred {
                let inf = dred
                    .parse(pkt, (k * FRAME_SAMPLES) as u32)
                    .expect("dred parse");
                if inf.available_samples > 0 {
                    info = Some(inf);
                }
            }
            for j in g..i {
                let off = ((i - j) * FRAME_SAMPLES) as u32;
                let buf = &mut out[j * FRAME_SAMPLES..(j + 1) * FRAME_SAMPLES];
                let n = match info {
                    Some(inf) if inf.covers(off, FRAME_SAMPLES as u32) => {
                        stats.dred_frames += 1;
                        dec.decode_dred(&dred, off, buf).expect("dred decode")
                    }
                    _ => {
                        stats.plc_frames += 1;
                        dec.conceal(buf).expect("conceal")
                    }
                };
                assert_eq!(n, FRAME_SAMPLES);
            }
        }
        let n = dec
            .decode(pkt, &mut out[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES])
            .expect("decode");
        assert_eq!(n, FRAME_SAMPLES);
    }
    (out, stats)
}

/// Deterministic xorshift PRNG.
pub struct Rng(u64);
impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed.max(1))
    }
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Independent random loss of ~`pct`% of frames. The first and last
/// `guard` frames are never lost.
pub fn random_loss(n: usize, pct: f64, seed: u64, guard: usize) -> Vec<bool> {
    let mut r = Rng::new(seed);
    (0..n)
        .map(|i| i >= guard && i + guard < n && r.unit() * 100.0 < pct)
        .collect()
}

/// Bursts of exactly `burst` consecutive frames, placed at random until
/// ~`pct`% are lost; bursts never touch each other.
pub fn burst_loss(n: usize, pct: f64, burst: usize, seed: u64, guard: usize) -> Vec<bool> {
    let mut r = Rng::new(seed);
    let mut lost = vec![false; n];
    let target = (n as f64 * pct / 100.0).round() as usize;
    let mut count = 0;
    let mut tries = 0;
    while count + burst <= target && tries < 100_000 {
        tries += 1;
        let s = guard + (r.next_u64() as usize) % (n - 2 * guard - burst);
        if (s.saturating_sub(1)..(s + burst + 1).min(n)).any(|j| lost[j]) {
            continue;
        }
        for l in lost.iter_mut().skip(s).take(burst) {
            *l = true;
        }
        count += burst;
    }
    lost
}

pub fn energy(x: &[f32]) -> f64 {
    x.iter().map(|&v| (v as f64) * (v as f64)).sum()
}

pub fn rms_db(x: &[f32]) -> f64 {
    10.0 * (energy(x) / x.len().max(1) as f64 + 1e-20).log10()
}

pub fn snr_db(reference: &[f32], test: &[f32]) -> f64 {
    let n: f64 = reference
        .iter()
        .zip(test)
        .map(|(&a, &b)| ((a - b) as f64).powi(2))
        .sum();
    10.0 * ((energy(reference) + 1e-20) / (n + 1e-20)).log10()
}

/// Segmental SNR over 20 ms frames, skipping near-silent reference frames,
/// each frame clamped to [-10, 35] dB.
pub fn seg_snr_db(reference: &[f32], test: &[f32]) -> f64 {
    let mut acc = 0.0;
    let mut cnt = 0;
    for (r, t) in reference
        .chunks_exact(FRAME_SAMPLES)
        .zip(test.chunks_exact(FRAME_SAMPLES))
    {
        if rms_db(r) < -50.0 {
            continue;
        }
        acc += snr_db(r, t).clamp(-10.0, 35.0);
        cnt += 1;
    }
    acc / cnt.max(1) as f64
}

pub fn correlation(a: &[f32], b: &[f32]) -> f64 {
    let n = a.len().min(b.len());
    let (mut ab, mut aa, mut bb) = (0.0f64, 0.0f64, 0.0f64);
    for i in 0..n {
        let (x, y) = (a[i] as f64, b[i] as f64);
        ab += x * y;
        aa += x * x;
        bb += y * y;
    }
    ab / (aa.sqrt() * bb.sqrt() + 1e-20)
}

/// Lag (decoded relative to input) in `0..max_lag` maximising correlation.
pub fn best_lag(input: &[f32], decoded: &[f32], max_lag: usize) -> (usize, f64) {
    let n = input.len().min(decoded.len()) - max_lag;
    (0..max_lag)
        .map(|lag| (lag, correlation(&input[..n], &decoded[lag..lag + n])))
        .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap())
        .unwrap()
}

// --- spectral distance --------------------------------------------------------

const NFFT: usize = 1024;
const NBANDS: usize = 32;

fn fft(re: &mut [f64], im: &mut [f64]) {
    let n = re.len();
    let mut j = 0;
    for i in 1..n {
        let mut bit = n >> 1;
        while j & bit != 0 {
            j ^= bit;
            bit >>= 1;
        }
        j |= bit;
        if i < j {
            re.swap(i, j);
            im.swap(i, j);
        }
    }
    let mut len = 2;
    while len <= n {
        let ang = -2.0 * std::f64::consts::PI / len as f64;
        for start in (0..n).step_by(len) {
            for k in 0..len / 2 {
                let (wr, wi) = ((ang * k as f64).cos(), (ang * k as f64).sin());
                let (a, b) = (start + k, start + k + len / 2);
                let (xr, xi) = (re[b] * wr - im[b] * wi, re[b] * wi + im[b] * wr);
                re[b] = re[a] - xr;
                im[b] = im[a] - xi;
                re[a] += xr;
                im[a] += xi;
            }
        }
        len <<= 1;
    }
}

fn mel(f: f64) -> f64 {
    2595.0 * (1.0 + f / 700.0).log10()
}

/// Mel-band log energies (dB) of one 960-sample frame (Hann window, 1024 FFT,
/// 32 mel bands from 100 Hz to 16 kHz).
pub fn mel_band_db(frame: &[f32]) -> [f64; NBANDS] {
    let mut re = vec![0.0f64; NFFT];
    let mut im = vec![0.0f64; NFFT];
    let n = frame.len();
    for i in 0..n {
        let w = 0.5 - 0.5 * (2.0 * std::f64::consts::PI * i as f64 / (n - 1) as f64).cos();
        re[i] = frame[i] as f64 * w;
    }
    fft(&mut re, &mut im);
    let (lo, hi) = (mel(100.0), mel(16_000.0));
    let mut bands = [0.0f64; NBANDS];
    for k in 1..NFFT / 2 {
        let f = k as f64 * 48_000.0 / NFFT as f64;
        let m = mel(f);
        if m < lo || m >= hi {
            continue;
        }
        let b = (((m - lo) / (hi - lo)) * NBANDS as f64) as usize;
        bands[b.min(NBANDS - 1)] += re[k] * re[k] + im[k] * im[k];
    }
    // Floor at ~-100 dBFS per band so silence/zero frames give a finite value.
    bands.map(|e| 10.0 * (e + 1e-7).log10())
}

/// Mel-band log-spectral distance (dB RMS over bands) between two frames.
pub fn mel_lsd(reference: &[f32], test: &[f32]) -> f64 {
    let a = mel_band_db(reference);
    let b = mel_band_db(test);
    (a.iter().zip(&b).map(|(x, y)| (x - y).powi(2)).sum::<f64>() / NBANDS as f64).sqrt()
}

/// Mean mel-LSD and SNR over the frames where `mask` is true.
pub fn masked_metrics(reference: &[f32], test: &[f32], mask: &[bool]) -> (f64, f64, usize) {
    let mut lsd = 0.0;
    let mut snr = 0.0;
    let mut n = 0;
    for (i, &m) in mask.iter().enumerate() {
        if !m {
            continue;
        }
        let r = &reference[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES];
        let t = &test[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES];
        lsd += mel_lsd(r, t);
        snr += snr_db(r, t).clamp(-30.0, 60.0);
        n += 1;
    }
    (lsd / n.max(1) as f64, snr / n.max(1) as f64, n)
}
