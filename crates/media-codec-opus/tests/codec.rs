//! Integration tests on real speech (tests/fixtures/audio/*.wav).
//! Run with `--nocapture` to see the measured numbers.

mod common;

use common::*;
use media_codec_opus::*;

fn speech() -> Vec<f32> {
    load_wav("speech_a_48k.wav")
}

#[test]
fn roundtrip_speech_quality_and_rate() {
    for name in ["speech_a_48k.wav", "speech_b_48k.wav"] {
        let pcm = load_wav(name);
        let mut enc = Encoder::new(EncoderConfig {
            bitrate_bps: 24_000,
            dtx: false,
            ..Default::default()
        })
        .unwrap();
        let lookahead = enc.lookahead_samples().unwrap() as usize;
        let packets = encode_all(&mut enc, &pcm);
        let mut dec = Decoder::new(DecoderFeatures::NONE).unwrap();
        let lost = vec![false; packets.len()];
        let (out, _) = decode_with_loss(&mut dec, &packets, &lost, Recovery::Plc);

        let (lag, corr) = best_lag(&pcm, &out, 2000);
        let n = pcm.len().min(out.len()) - lookahead;
        let seg = seg_snr_db(&pcm[..n], &out[lookahead..lookahead + n]);
        let corr_at_la = correlation(&pcm[..n], &out[lookahead..lookahead + n]);
        let bytes: usize = packets.iter().map(Vec::len).sum();
        let kbps = bytes as f64 * 8.0 / (packets.len() as f64 * 0.020) / 1000.0;
        let max = packets.iter().map(Vec::len).max().unwrap();
        println!(
            "{name}: lookahead={lookahead} best_lag={lag} corr@best={corr:.4} corr@lookahead={corr_at_la:.4} \
             segSNR={seg:.2} dB avg={kbps:.2} kbps max_packet={max} B frames={}",
            packets.len()
        );
        assert!(
            lag.abs_diff(lookahead) <= 10,
            "codec delay {lag} != lookahead {lookahead}"
        );
        assert!(corr_at_la > 0.85, "correlation too low: {corr_at_la}");
        assert!(seg > 3.0, "segmental SNR too low: {seg}");
        assert!(
            (18.0..=30.0).contains(&kbps),
            "average rate {kbps} kbps inconsistent with 24 kbps target"
        );
        assert!(max < 400);
    }
}

#[test]
fn dtx_on_silence_produces_tiny_packets() {
    let speech = speech();
    let mut pcm = speech[..48_000].to_vec();
    pcm.extend(std::iter::repeat_n(0.0f32, 48_000 * 4));
    pcm.extend_from_slice(&speech[48_000..96_000]);
    for dred in [0u8, 20] {
        let mut enc = Encoder::new(EncoderConfig {
            dtx: true,
            dred_duration_frames: dred,
            expected_loss_pct: if dred > 0 { 10 } else { 0 },
            ..Default::default()
        })
        .unwrap();
        let packets = encode_all(&mut enc, &pcm);
        let silence = &packets[50..250];
        let tiny = silence.iter().filter(|p| is_dtx_packet(p)).count();
        let sizes: Vec<usize> = silence.iter().take(40).map(Vec::len).collect();
        println!(
            "DTX (dred={dred}): {tiny}/{} silent-period packets ≤2 B; first sizes {sizes:?}",
            silence.len()
        );
        let big: Vec<(usize, usize)> = silence
            .iter()
            .enumerate()
            .filter(|(_, p)| p.len() > 2)
            .map(|(i, p)| (i + 50, p.len()))
            .collect();
        println!("  non-DTX packets during silence (index, bytes): {big:?}");
        assert!(
            tiny * 10 >= silence.len() * 8,
            "expected ≥80% DTX packets during silence"
        );
        // Speech after silence is coded normally again.
        let resumed = packets[260..].iter().filter(|p| p.len() > 2).count();
        assert!(resumed * 10 >= (packets.len() - 260) * 9);
        // Decoder accepts the DTX packets.
        let mut dec = Decoder::new(DecoderFeatures::default()).unwrap();
        let mut out = [0f32; FRAME_SAMPLES];
        for p in &packets {
            assert_eq!(dec.decode(p, &mut out).unwrap(), FRAME_SAMPLES);
            assert!(out.iter().all(|v| v.is_finite()));
        }
    }
}

struct ArmResult {
    lsd: f64,
    snr: f64,
}

#[test]
fn loss_recovery_comparison() {
    let pcm = speech();
    // One DRED-enabled bitstream for every arm (equal conditions).
    // At 24 kbps libopus' DRED budget (not the configured duration) limits
    // coverage; loss_perc 20 gives ~95-135 ms per packet (see report).
    let cfg = EncoderConfig {
        bitrate_bps: 24_000,
        dtx: false,
        dred_duration_frames: 50,
        expected_loss_pct: 20,
        ..Default::default()
    };
    let mut enc = Encoder::new(cfg).unwrap();
    let packets = encode_all(&mut enc, &pcm);
    let mut cov = DredDecoder::new().unwrap();
    let mut avail: Vec<u32> = packets
        .iter()
        .map(|p| cov.parse(p, MAX_DRED_SAMPLES).unwrap().available_samples)
        .collect();
    avail.sort_unstable();
    println!(
        "DRED coverage per packet: min {} / median {} / max {} ms",
        avail[0] / 48,
        avail[avail.len() / 2] / 48,
        avail[avail.len() - 1] / 48
    );
    let bytes: usize = packets.iter().map(Vec::len).sum();
    let kbps = bytes as f64 * 8.0 / (packets.len() as f64 * 0.020) / 1000.0;
    let mut plain = Encoder::new(EncoderConfig {
        bitrate_bps: 24_000,
        dtx: false,
        ..Default::default()
    })
    .unwrap();
    let plain_packets = encode_all(&mut plain, &pcm);
    let plain_bytes: usize = plain_packets.iter().map(Vec::len).sum();
    println!(
        "bitstream: 24 kbps target, DRED 500 ms, loss_perc 20 -> avg {:.1} B/packet ({kbps:.2} kbps); \
         same encoder without DRED: {:.1} B/packet",
        bytes as f64 / packets.len() as f64,
        plain_bytes as f64 / plain_packets.len() as f64
    );

    let n = packets.len();
    let none = vec![false; n];
    let mut refdec = Decoder::new(DecoderFeatures::NONE).unwrap();
    let (reference, _) = decode_with_loss(&mut refdec, &packets, &none, Recovery::Plc);

    let patterns = [
        ("random 10%", random_loss(n, 10.0, 0x5eed, 5)),
        ("bursts 3x20ms 10%", burst_loss(n, 10.0, 3, 0xb0b, 5)),
        ("bursts 5x20ms 10%", burst_loss(n, 10.0, 5, 0xcafe, 5)),
    ];
    for (pname, lost) in &patterns {
        let mask: Vec<bool> = lost
            .iter()
            .enumerate()
            .map(|(i, &l)| {
                l && rms_db(&reference[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES]) > -45.0
            })
            .collect();
        let nlost = lost.iter().filter(|&&l| l).count();

        // Zero fill: lost frames are silent.
        let mut zero = reference.clone();
        for (i, &l) in lost.iter().enumerate() {
            if l {
                zero[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES].fill(0.0);
            }
        }
        let (zl, zs, nm) = masked_metrics(&reference, &zero, &mask);
        let deep = DecoderFeatures {
            deep_plc: true,
            ..DecoderFeatures::NONE
        };
        let arms: [(&str, DecoderFeatures, Recovery); 4] = [
            ("classic PLC", DecoderFeatures::NONE, Recovery::Plc),
            ("Deep PLC", deep, Recovery::Plc),
            (
                "DRED (+classic PLC fallback)",
                DecoderFeatures::NONE,
                Recovery::Dred,
            ),
            ("DRED (+Deep PLC fallback)", deep, Recovery::Dred),
        ];
        println!("\n{pname}: {nlost}/{n} frames lost, {nm} lost speech frames scored (vs lossless decode)");
        println!(
            "  {:<30} mel-LSD {:6.2} dB   SNR {:6.2} dB",
            "zero fill", zl, zs
        );
        let mut results = Vec::new();
        let mut outputs = Vec::new();
        for (aname, feats, rec) in arms {
            let mut dec = Decoder::new(feats).unwrap();
            let (out, stats) = decode_with_loss(&mut dec, &packets, lost, rec);
            assert!(out.iter().all(|v| v.is_finite()));
            let (l, s, _) = masked_metrics(&reference, &out, &mask);
            println!(
                "  {aname:<30} mel-LSD {l:6.2} dB   SNR {s:6.2} dB   (dred frames {}, plc frames {})",
                stats.dred_frames, stats.plc_frames
            );
            if rec == Recovery::Dred {
                assert!(
                    stats.dred_frames * 10 >= nlost * 7,
                    "DRED should recover most lost frames here"
                );
                // DRED-recovered speech frames are non-silent.
                for (i, &m) in mask.iter().enumerate() {
                    if m {
                        let f = &out[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES];
                        assert!(rms_db(f) > -60.0, "DRED frame {i} is silent");
                    }
                }
            }
            results.push(ArmResult { lsd: l, snr: s });
            outputs.push(out);
        }
        let dred = &results[2];
        assert!(
            dred.lsd < zl,
            "DRED must be closer to the lossless decode than zero fill"
        );
        assert!(results[0].lsd < zl && results[1].lsd < zl && results[3].lsd < zl);
        // DRED actually ran: its output differs from the classic PLC arm.
        let diff: f64 = mask
            .iter()
            .enumerate()
            .filter(|(_, &m)| m)
            .map(|(i, _)| {
                snr_db(
                    &outputs[0][i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES],
                    &outputs[2][i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES],
                )
            })
            .sum::<f64>()
            / nm.max(1) as f64;
        assert!(
            diff < 40.0,
            "DRED output identical to plain PLC (mean SNR between arms {diff:.1} dB)"
        );
        let _ = dred.snr;
    }
}

/// E2EE requirement: after `reset()` the next packets' DRED must not describe
/// audio from before the reset.
#[test]
fn dred_reset_bounds_history() {
    let a = load_wav("speech_a_48k.wav");
    let b = load_wav("speech_b_48k.wav");
    // 64 kbps / 40 % so the DRED budget allows ~0.7 s of history: makes the
    // control (no reset) unambiguous.
    let cfg = EncoderConfig {
        bitrate_bps: 64_000,
        dtx: false,
        dred_duration_frames: 100,
        expected_loss_pct: 40,
        ..Default::default()
    };
    let mut parser = DredDecoder::new().unwrap();
    let mut out = [0u8; MAX_PACKET_BYTES];
    let lookahead = Encoder::new(cfg).unwrap().lookahead_samples().unwrap();

    let mut run = |reset: bool, parser: &mut DredDecoder| -> Vec<u32> {
        let mut enc = Encoder::new(cfg).unwrap();
        // 2 s of "pre-join" audio.
        for f in frames(&a[..96_000]) {
            enc.encode(f, &mut out).unwrap();
        }
        if reset {
            enc.reset().unwrap();
        }
        let mut avail = Vec::new();
        for f in frames(&b[..48_000 * 3]) {
            let n = enc.encode(f, &mut out).unwrap();
            let info = parser.parse(&out[..n], MAX_DRED_SAMPLES).unwrap();
            avail.push(info.available_samples);
        }
        avail
    };

    let control = run(false, &mut parser);
    let after = run(true, &mut parser);
    println!(
        "DRED available samples, packet k after switch (no reset): {:?}",
        &control[..8]
    );
    println!(
        "DRED available samples, packet k after reset:            {:?}",
        &after[..8]
    );
    println!(
        "  ... k=50: no-reset {} / reset {}; lookahead {lookahead}",
        control[50], after[50]
    );
    // Control: without reset the first packet already carries ~1 s of history.
    assert!(
        control[0] >= 24_000,
        "control must show pre-switch history ({})",
        control[0]
    );
    for (k, &s) in after.iter().enumerate() {
        // Packet k (0-based) is the (k+1)-th frame after reset; the history it
        // may describe is the k frames before it, plus the encoder lookahead.
        let bound = (k as u32) * FRAME_SAMPLES as u32 + lookahead + 480;
        if k < 40 {
            assert!(
                s <= bound,
                "packet {k} after reset carries {s} samples of DRED history (> {bound})"
            );
        }
    }
    // DRED does come back after reset (so the bound above is not vacuous).
    assert!(
        after[30] >= 20 * FRAME_SAMPLES as u32,
        "DRED not re-enabled after reset: {}",
        after[30]
    );
    assert!(after.iter().skip(60).all(|&s| s >= 24_000));
}

#[test]
fn malformed_packets_never_crash() {
    let pcm = speech();
    let cfg = EncoderConfig {
        dtx: false,
        dred_duration_frames: 20,
        expected_loss_pct: 10,
        ..Default::default()
    };
    let mut enc = Encoder::new(cfg).unwrap();
    let packets = encode_all(&mut enc, &pcm[..48_000 * 2]);
    let mut dec = Decoder::new(DecoderFeatures {
        deep_plc: true,
        osce: OsceMode::NoLace,
        osce_bwe: true,
    })
    .unwrap();
    let mut dred = DredDecoder::new().unwrap();
    let mut out = vec![0f32; 5760];

    // Known-invalid packets must be rejected.
    let invalid: &[&[u8]] = &[
        &[0x03],                   // code 3 without frame count byte
        &[0x03, 0x00],             // code 3 with zero frames
        &[0x03, 0x3f],             // code 3, 63 frames of 20 ms > 120 ms
        &[0x01, 0x05],             // code 1 (two equal frames) with odd payload
        &[0x02, 0xff],             // code 2 with truncated length
        &[0x03, 0xc1, 0xff, 0xff], // code 3 with padding longer than packet
    ];
    for p in invalid {
        let r = dec.decode(p, &mut out[..960]);
        assert!(
            r.is_err(),
            "decoder accepted invalid packet {p:02x?}: {r:?}"
        );
        let r = dred.parse(p, MAX_DRED_SAMPLES);
        assert!(
            r.is_err(),
            "DRED parser accepted invalid packet {p:02x?}: {r:?}"
        );
        assert!(dred.info().is_none());
    }
    assert!(dec.decode(&[], &mut out).is_err());
    assert!(dred.parse(&[], 960).is_err());

    // Random garbage, truncations and bit flips of real DRED packets.
    let mut rng = Rng::new(42);
    let mut errors = 0usize;
    let mut total = 0usize;
    let mut dred_ok = 0usize;
    for iter in 0..20_000 {
        let pkt: Vec<u8> = match iter % 3 {
            0 => {
                let len = 1 + (rng.next_u64() % 400) as usize;
                (0..len).map(|_| rng.next_u64() as u8).collect()
            }
            1 => {
                let p = &packets[(rng.next_u64() as usize) % packets.len()];
                p[..1 + (rng.next_u64() as usize) % p.len()].to_vec()
            }
            _ => {
                let mut p = packets[(rng.next_u64() as usize) % packets.len()].clone();
                for _ in 0..1 + rng.next_u64() % 4 {
                    let i = (rng.next_u64() as usize) % p.len();
                    p[i] ^= 1 << (rng.next_u64() % 8);
                }
                p
            }
        };
        total += 1;
        match dec.decode(&pkt, &mut out) {
            Ok(n) => assert!(out[..n].iter().all(|v| v.is_finite())),
            Err(_) => errors += 1,
        }
        if let Ok(info) = dred.parse(&pkt, MAX_DRED_SAMPLES) {
            if info.covers(960, 960) && iter % 7 == 0 {
                dred_ok += 1;
                let n = dec.decode_dred(&dred, 960, &mut out[..960]).unwrap();
                assert!(out[..n].iter().all(|v| v.is_finite()));
            }
        }
        if iter % 1000 == 0 {
            dec.reset().unwrap();
        }
    }
    println!("fuzz: {total} packets, {errors} rejected by decoder, {dred_ok} garbage DRED reconstructions ran");
    // Decoder still works afterwards.
    dec.reset().unwrap();
    for p in &packets {
        assert_eq!(dec.decode(p, &mut out[..960]).unwrap(), 960);
    }
}

#[test]
fn dred_parse_semantics() {
    let pcm = speech();
    let cfg = EncoderConfig {
        bitrate_bps: 64_000,
        dtx: false,
        dred_duration_frames: 50,
        expected_loss_pct: 20,
        ..Default::default()
    };
    let mut enc = Encoder::new(cfg).unwrap();
    let packets = encode_all(&mut enc, &pcm[..48_000 * 3]);
    let mut dred = DredDecoder::new().unwrap();
    let p = &packets[100];
    let full = dred.parse(p, MAX_DRED_SAMPLES).unwrap();
    let capped = dred.parse(p, 960).unwrap();
    println!(
        "DRED 64 kbps/500 ms config: full parse {full:?}; parse(960): {capped:?}; packet {} B",
        p.len()
    );
    assert!(
        full.available_samples >= 30 * 480,
        "expected ≥300 ms history, got {full:?}"
    );
    assert!(
        full.available_samples <= 50 * 480 + 1920,
        "more history than configured: {full:?}"
    );
    assert!(capped.available_samples >= 960 && capped.available_samples < full.available_samples);
    assert!(capped.covers(960, 960) && !capped.covers(capped.available_samples + 1, 960));
    assert!(
        !capped.covers(480, 960),
        "a frame overlapping the packet itself is not a DRED target"
    );
    // Packets without DRED report zero coverage, not an error.
    let mut plain = Encoder::new(EncoderConfig {
        bitrate_bps: 24_000,
        dtx: false,
        ..Default::default()
    })
    .unwrap();
    let pp = encode_all(&mut plain, &pcm[..48_000]);
    assert_eq!(
        dred.parse(&pp[20], MAX_DRED_SAMPLES)
            .unwrap()
            .available_samples,
        0
    );
    assert!(dred.info().is_none());
    // DRED with loss_perc 0 emits nothing (documented libopus behaviour).
    let mut zero = Encoder::new(EncoderConfig {
        dtx: false,
        dred_duration_frames: 50,
        ..Default::default()
    })
    .unwrap();
    let zp = encode_all(&mut zero, &pcm[..48_000]);
    assert_eq!(
        dred.parse(&zp[30], MAX_DRED_SAMPLES)
            .unwrap()
            .available_samples,
        0
    );
}

/// Deep PLC and OSCE are independent at run time: each flag changes exactly
/// the frames it should.
#[test]
fn feature_flags_are_independent() {
    let pcm = speech();
    let mut enc = Encoder::new(EncoderConfig {
        dtx: false,
        ..Default::default()
    })
    .unwrap();
    let packets = encode_all(&mut enc, &pcm);
    let mut hist = std::collections::BTreeMap::new();
    for p in &packets {
        *hist.entry(p[0] >> 3).or_insert(0usize) += 1;
    }
    println!("TOC config histogram (13 = hybrid SWB 20 ms, 15 = hybrid FB 20 ms): {hist:?}");
    let n = packets.len();
    let lost = random_loss(n, 10.0, 0x1234, 5);
    let first_loss = lost.iter().position(|&l| l).unwrap();
    let decode = |f: DecoderFeatures| {
        let mut d = Decoder::new(f).unwrap();
        decode_with_loss(&mut d, &packets, &lost, Recovery::Plc).0
    };
    let frame = |x: &[f32], i: usize| x[i * FRAME_SAMPLES..(i + 1) * FRAME_SAMPLES].to_vec();
    let plain = decode(DecoderFeatures::NONE);
    let osce = decode(DecoderFeatures {
        osce: OsceMode::NoLace,
        ..DecoderFeatures::NONE
    });
    let deep = decode(DecoderFeatures {
        deep_plc: true,
        ..DecoderFeatures::NONE
    });
    let both = decode(DecoderFeatures {
        deep_plc: true,
        osce: OsceMode::NoLace,
        osce_bwe: false,
    });

    // Before the first loss, Deep PLC must not change anything (bit-exact).
    let pre = first_loss * FRAME_SAMPLES;
    assert_eq!(
        plain[..pre],
        deep[..pre],
        "Deep PLC changed received frames"
    );
    assert_eq!(
        osce[..pre],
        both[..pre],
        "Deep PLC changed OSCE-enhanced received frames"
    );
    // OSCE changes received frames.
    let osce_vs_plain = snr_db(&plain[..pre], &osce[..pre]);
    assert!(
        osce_vs_plain < 40.0,
        "OSCE had no effect on decoded frames ({osce_vs_plain:.1} dB)"
    );
    // Deep PLC changes concealed frames, with OSCE on and off.
    let mean_snr = |a: &[f32], b: &[f32]| {
        let v: Vec<f64> = (0..n)
            .filter(|&i| lost[i])
            .map(|i| snr_db(&frame(a, i), &frame(b, i)))
            .collect();
        v.iter().sum::<f64>() / v.len() as f64
    };
    let d_off = mean_snr(&plain, &deep);
    let d_on = mean_snr(&osce, &both);
    println!(
        "OSCE vs plain on received frames: {osce_vs_plain:.1} dB SNR; Deep PLC vs classic on lost frames: \
         {d_off:.1} dB (OSCE off) / {d_on:.1} dB (OSCE on)"
    );
    assert!(
        d_off < 20.0 && d_on < 20.0,
        "Deep PLC flag had no effect on concealed frames"
    );
}
