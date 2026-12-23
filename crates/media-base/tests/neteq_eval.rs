use media_base::jitter::{JitterBuffer, JitterConfig, Packet, Playout};
use media_base::FRAME_TS;

/// Simple deterministic PRNG (xorshift64) for reproducible multi-seed impairment tests.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    /// Uniform float in `[0, 1)`.
    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn pkt(seq: u64, ts_idx: u64) -> Packet {
    Packet {
        ext_seq: seq,
        timestamp: 100_000 + ts_idx * FRAME_TS,
        payload: vec![(seq & 0xFF) as u8; 32],
        dtx: false,
    }
}

fn end_dtx(mut p: Packet) -> Packet {
    p.dtx = true;
    p
}

fn run_trace(
    jb: &mut JitterBuffer,
    arrivals: &mut [(Packet, u64)],
    ticks: u64,
) -> (u32, u32, u32, Vec<u64>) {
    arrivals.sort_by_key(|a| (a.1, a.0.ext_seq));
    let mut i = 0usize;
    let mut max_drop = 0u32;
    let mut prev_target = jb.target_ms();
    let mut target_sum = 0u64;
    let mut target_samples = 0u64;
    let mut played_seqs = Vec::new();
    for t in 0..ticks {
        let now = t * 20;
        while i < arrivals.len() && arrivals[i].1 <= now {
            jb.push(arrivals[i].0.clone(), arrivals[i].1);
            i += 1;
        }
        if let Playout::Frame(p) = jb.pop(now) {
            played_seqs.push(p.ext_seq);
        }
        let cur = jb.target_ms();
        max_drop = max_drop.max(prev_target.saturating_sub(cur));
        prev_target = cur;
        if t >= 20 {
            target_sum += cur as u64;
            target_samples += 1;
        }
    }
    let avg_target = (target_sum / target_samples.max(1)) as u32;
    (avg_target, max_drop, jb.level_ms(), played_seqs)
}

#[test]
fn eval_clean_lan() {
    let mut jb = JitterBuffer::new(JitterConfig::default());
    let mut arr: Vec<_> = (0..500u64)
        .map(|i| {
            let p = if i == 499 {
                end_dtx(pkt(i, i))
            } else {
                pkt(i, i)
            };
            (p, i * 20)
        })
        .collect();
    let (avg, _, _, played) = run_trace(&mut jb, &mut arr, 510);
    println!(
        "[clean_lan] target={}ms avg={}ms frames={} lost={} late={} resyncs={}",
        jb.target_ms(),
        avg,
        jb.stats.frames,
        jb.stats.lost,
        jb.stats.late,
        jb.stats.resyncs
    );
    assert_eq!(jb.target_ms(), 20);
    assert_eq!(played.len(), 500);
    assert_eq!((jb.stats.lost, jb.stats.late, jb.stats.resyncs), (0, 0, 0));
}

#[test]
fn eval_cellular_jitter_storm_and_smooth_decay() {
    for seed in [
        0xA1B2_C3D4_E5F6_0718u64,
        0x1234_5678_9ABC_DEF0,
        0xFEED_FACE_CAFE_BABE,
    ] {
        let mut rng = Rng(seed);
        let cfg = JitterConfig {
            max_delay_ms: 160,
            ..JitterConfig::default()
        };
        let mut jb = JitterBuffer::new(cfg);
        let mut arr = Vec::with_capacity(1_000);
        for i in 0..1_000u64 {
            let jitter = if (200..600).contains(&i) {
                // Heavy-tailed exponential-like cellular jitter capped at 110 ms.
                let u = rng.unit().clamp(1e-6, 1.0);
                ((-u.ln()) * 22.0).min(110.0) as u64
            } else {
                0
            };
            arr.push((pkt(i, i), i * 20 + jitter));
        }
        arr.sort_by_key(|a| (a.1, a.0.ext_seq));

        let mut i = 0usize;
        let mut peak_target = 0u32;
        let mut max_drop = 0u32;
        let mut prev_target = jb.target_ms();
        for t in 0..1_020u64 {
            let now = t * 20;
            while i < arr.len() && arr[i].1 <= now {
                jb.push(arr[i].0.clone(), arr[i].1);
                i += 1;
            }
            let _ = jb.pop(now);
            let cur = jb.target_ms();
            if (200..620).contains(&t) {
                peak_target = peak_target.max(cur);
            }
            if t >= 620 {
                max_drop = max_drop.max(prev_target.saturating_sub(cur));
            }
            prev_target = cur;
        }
        let loss_pct = (jb.stats.late + jb.stats.lost) as f64 * 100.0 / 1_000.0;
        println!(
            "[jitter_storm seed={seed:#x}] peak={}ms final={}ms max_drop={}ms late={} lost={} ({loss_pct:.2}%)",
            peak_target,
            jb.target_ms(),
            max_drop,
            jb.stats.late,
            jb.stats.lost
        );
        assert!(peak_target >= 80, "seed {seed:#x}: peak {peak_target}ms");
        assert!(loss_pct < 5.0, "seed {seed:#x}: loss {loss_pct:.2}%");
        assert!(max_drop <= 20, "seed {seed:#x}: cliff drop {max_drop}ms");
        assert!(
            jb.target_ms() <= 40,
            "seed {seed:#x}: did not decay back, final {}ms",
            jb.target_ms()
        );
    }
}

#[test]
fn eval_reordering_vs_rare_outliers() {
    // 8% swapped/delayed by 40 ms: ReorderOptimizer covers it cleanly.
    let mut jb_freq = JitterBuffer::new(JitterConfig {
        max_delay_ms: 140,
        ..JitterConfig::default()
    });
    let mut arr = Vec::new();
    for i in 0..500u64 {
        let delay = if i > 0 && i % 12 == 0 { 40 } else { 0 };
        let p = if i == 499 {
            end_dtx(pkt(i, i))
        } else {
            pkt(i, i)
        };
        arr.push((p, i * 20 + delay));
    }
    let (avg_freq, _, _, played_freq) = run_trace(&mut jb_freq, &mut arr, 520);
    println!(
        "[reorder_freq_8pct] target={}ms avg={}ms frames={} late={} lost={}",
        jb_freq.target_ms(),
        avg_freq,
        played_freq.len(),
        jb_freq.stats.late,
        jb_freq.stats.lost
    );
    assert!(jb_freq.target_ms() >= 60, "target={}", jb_freq.target_ms());
    assert_eq!(jb_freq.stats.late, 0);
    assert_eq!(jb_freq.stats.lost, 0);

    // 0.5% rare 200 ms outliers: ReorderOptimizer refuses to bloat latency.
    let mut jb_rare = JitterBuffer::new(JitterConfig {
        max_delay_ms: 260,
        ..JitterConfig::default()
    });
    let mut arr = Vec::new();
    for i in 0..1_000u64 {
        let delay = if i > 0 && i % 200 == 0 { 200 } else { 0 };
        arr.push((pkt(i, i), i * 20 + delay));
    }
    let (avg_rare, _, _, _) = run_trace(&mut jb_rare, &mut arr, 1_020);
    println!(
        "[reorder_rare_0.5pct] target={}ms avg={}ms late={} lost={}",
        jb_rare.target_ms(),
        avg_rare,
        jb_rare.stats.late,
        jb_rare.stats.lost
    );
    assert!(jb_rare.target_ms() <= 60, "target={}", jb_rare.target_ms());
}

#[test]
fn eval_clock_skew_plus_and_minus_300ppm() {
    for skew_ppm in [-300i64, 300i64] {
        let mut jb = JitterBuffer::new(JitterConfig::default());
        let mut arr = Vec::with_capacity(3_000);
        for i in 0..3_000u64 {
            let media_ms = i as i64 * 20;
            let drift_ms = (media_ms * skew_ppm) / 1_000_000;
            let arrival_ms = (1_000 + media_ms + drift_ms) as u64;
            let p = if i == 2_999 {
                end_dtx(pkt(i, i))
            } else {
                pkt(i, i)
            };
            arr.push((p, arrival_ms));
        }
        let (avg, _, level, _) = run_trace(&mut jb, &mut arr, 3_070);
        println!(
            "[clock_skew {skew_ppm:+}ppm] target={}ms avg={}ms level={}ms trimmed={} late_grows={} lost={}",
            jb.target_ms(),
            avg,
            level,
            jb.stats.trimmed,
            jb.stats.late_grows,
            jb.stats.lost
        );
        assert_eq!(jb.target_ms(), 20, "skew {skew_ppm} inflated target");
        assert!(level <= 100, "skew {skew_ppm} level {level}ms");
        // Over 60 s at ±300 ppm, physical drift is 18 ms (~1 frame), well within [0, 5].
        let drift_events = jb.stats.trimmed + jb.stats.late_grows;
        assert!(
            drift_events <= 5,
            "skew {skew_ppm} drift_events={drift_events}"
        );
    }
}

#[test]
fn eval_gilbert_elliott_burst_loss() {
    let mut rng = Rng(0x2026_1223_0001_0002);
    let mut jb = JitterBuffer::new(JitterConfig::default());
    let mut in_burst = false;
    let mut arr = Vec::new();
    let mut dropped = 0u64;
    let mut saw_single_gap_next = false;

    for i in 0..800u64 {
        // p(good->bad) = 0.03, p(bad->good) = 0.35 -> ~7.9% loss, mean burst ~2.9 frames.
        if in_burst {
            if rng.unit() < 0.35 {
                in_burst = false;
            }
        } else if rng.unit() < 0.03 {
            in_burst = true;
        }
        if in_burst && (10..790).contains(&i) {
            dropped += 1;
            continue;
        }
        arr.push((pkt(i, i), i * 20));
    }
    arr.sort_by_key(|a| (a.1, a.0.ext_seq));
    let mut idx = 0usize;
    for t in 0..820u64 {
        let now = t * 20;
        while idx < arr.len() && arr[idx].1 <= now {
            jb.push(arr[idx].0.clone(), arr[idx].1);
            idx += 1;
        }
        if let Playout::Lost { next: Some(_), .. } = jb.pop(now) {
            saw_single_gap_next = true;
        }
    }
    println!(
        "[gilbert_elliott] dropped={dropped} target={}ms frames={} lost={} silence={}",
        jb.target_ms(),
        jb.stats.frames,
        jb.stats.lost,
        jb.stats.silence
    );
    assert!(
        saw_single_gap_next,
        "expected Lost with next packet for FEC/DRED"
    );
    assert_eq!(
        jb.target_ms(),
        20,
        "packet loss must not inflate jitter target"
    );
    assert!(jb.stats.frames >= 800 - dropped - 2);
}

#[test]
fn eval_hitless_handover_overlap_and_rtt_shift() {
    for rtt_shift in [-50i64, 50i64] {
        let mut jb = JitterBuffer::new(JitterConfig {
            max_delay_ms: 140,
            ..JitterConfig::default()
        });
        let mut arr = Vec::new();
        for i in 0..300u64 {
            let base = 100 + i as i64 * 20;
            if i < 150 {
                // Old path: +100 ms base RTT.
                arr.push((pkt(i, i), base as u64));
            }
            if (140..150).contains(&i) {
                // 200 ms (10-frame) bicast overlap arriving on the new path.
                arr.push((pkt(i, i), (base + rtt_shift) as u64));
            }
            if i >= 150 {
                let p = if i == 299 {
                    end_dtx(pkt(i, i))
                } else {
                    pkt(i, i)
                };
                arr.push((p, (base + rtt_shift) as u64));
            }
        }
        let (_, _, _, played) = run_trace(&mut jb, &mut arr, 330);
        // Verify zero duplicates played.
        let mut deduped = played.clone();
        deduped.sort_unstable();
        deduped.dedup();
        println!(
            "[handover shift={rtt_shift:+}ms] played={} dup_rx={} target={}ms late={} lost={}",
            played.len(),
            jb.stats.duplicate,
            jb.target_ms(),
            jb.stats.late,
            jb.stats.lost
        );
        assert_eq!(played.len(), deduped.len(), "duplicate frame played!");
        assert!(jb.stats.duplicate + jb.stats.late >= 1);
        if rtt_shift < 0 {
            assert_eq!(jb.stats.lost, 0, "step-down shift caused underrun");
        }
        assert!(played.len() >= 295, "played {}", played.len());
    }
}

#[cfg(feature = "tsm")]
#[test]
fn eval_plc_merge_reduces_click_energy() {
    use media_base::tsm::{merge, MERGE_OVERLAP};

    fn sin_approx(x: f32) -> f32 {
        let tau = 2.0 * core::f32::consts::PI;
        let mut r = x - tau * ((x / tau) as i64 as f32);
        if r > core::f32::consts::PI {
            r -= tau;
        } else if r < -core::f32::consts::PI {
            r += tau;
        }
        let h = core::f32::consts::FRAC_PI_2;
        if r > h {
            r = core::f32::consts::PI - r;
        } else if r < -h {
            r = -core::f32::consts::PI - r;
        }
        let r2 = r * r;
        r * (1.0 - r2 / 6.0 * (1.0 - r2 / 20.0 * (1.0 - r2 / 42.0)))
    }

    fn voiced(f0: f32, n: usize, start: usize) -> Vec<f32> {
        (start..start + n)
            .map(|i| {
                let t = i as f32 / 48_000.0;
                (1..=5)
                    .map(|h| {
                        0.25 / h as f32
                            * sin_approx(2.0 * core::f32::consts::PI * f0 * h as f32 * t)
                    })
                    .sum()
            })
            .collect()
    }

    let mut raw_peak_jump = 0.0f32;
    let mut merged_peak_jump = 0.0f32;
    let mut naive_min_rms = f32::MAX;
    let mut merged_min_rms = f32::MAX;

    let mut out = Vec::with_capacity(960);
    for k in 0..100usize {
        let f0 = 120.0 + (k % 20) as f32 * 13.0;
        let p = (48_000.0 / f0) as usize;
        // Exact anti-phase jump (worst case for raw concat and naive cross-fade).
        let prev = voiced(f0, MERGE_OVERLAP, 0);
        let decoded = voiced(f0, 960, p / 2);

        let raw_jump = (decoded[0] - prev[MERGE_OVERLAP - 1]).abs();
        raw_peak_jump = raw_peak_jump.max(raw_jump);

        // Naive d=0 cross-fade RMS in overlap window.
        let mut naive_energy = 0.0f32;
        for i in 0..MERGE_OVERLAP {
            let w = (i as f32 + 0.5) / MERGE_OVERLAP as f32;
            let s = prev[i] * (1.0 - w) + decoded[i] * w;
            naive_energy += s * s;
        }
        let ref_energy: f32 = prev.iter().map(|v| v * v).sum::<f32>() / MERGE_OVERLAP as f32;
        naive_min_rms =
            naive_min_rms.min((naive_energy / MERGE_OVERLAP as f32 / ref_energy).sqrt());

        out.clear();
        let _lag = merge(&prev, &decoded, &mut out);
        // Check peak sample-to-sample jump across the merged output relative to a natural frame.
        let natural = voiced(f0, 960, 0);
        let nat_step = natural
            .windows(2)
            .map(|w| (w[1] - w[0]).abs())
            .fold(0.0f32, f32::max);
        let merged_step = out
            .windows(2)
            .map(|w| (w[1] - w[0]).abs())
            .fold(0.0f32, f32::max);
        merged_peak_jump = merged_peak_jump.max((merged_step - nat_step).max(0.0));

        let merged_energy: f32 = out[..MERGE_OVERLAP].iter().map(|v| v * v).sum::<f32>();
        merged_min_rms =
            merged_min_rms.min((merged_energy / MERGE_OVERLAP as f32 / ref_energy).sqrt());
    }

    println!(
        "[plc_merge] raw_peak_jump={raw_peak_jump:.4} merged_excess_jump={merged_peak_jump:.4} naive_min_rms_ratio={naive_min_rms:.3} merged_min_rms_ratio={merged_min_rms:.3}"
    );
    assert!(
        merged_peak_jump * 4.0 < raw_peak_jump,
        "expected >=4x click reduction: raw={raw_peak_jump:.4}, merged_excess={merged_peak_jump:.4}"
    );
    assert!(
        merged_min_rms > naive_min_rms + 0.15 && merged_min_rms >= 0.85,
        "expected merge to preserve RMS across anti-phase joins: naive={naive_min_rms:.3}, merged={merged_min_rms:.3}"
    );
}
