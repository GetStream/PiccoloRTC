//! Controlled bad-network audio quality comparison across:
//!   1. Plain Opus (FEC + PLC only, RED off, RTX off)
//!   2. RED-1 only (RFC 2198 PT 63, 1 redundant frame n-1)
//!   3. RED-2 only (RFC 2198 PT 63, 2 redundant frames n-2, n-1 — matching WebRTC)
//!   4. Separate-SSRC RTX only (RFC 4588 PT 112 + NackTracker + RtxHistory)
//!   5. RED-2 + Separate-SSRC RTX (PiccoloRTC default on QUIC)
//!   6. RED-2 + Separate-SSRC RTX + Adaptive RTT-aware JB floor
//!
//! All modes encode the exact same 5.0 s 48 kHz mono voiced signal with real
//! `libopus 1.6.1` at 32 kbps (WebRTC VOIP default), traverse the exact same
//! deterministic per-packet impairment trace, and decode through
//! `media_base::jitter::JitterBuffer` + real `libopus`.

use media_base::jitter::{JitterBuffer, JitterConfig, Packet, Playout};
use media_base::FRAME_TS;
use media_codec_opus::{Decoder, DecoderFeatures, Encoder, EncoderConfig};
use media_protocol::{DEFAULT_PAYLOAD_TYPE, RED_PAYLOAD_TYPE, RTX_PAYLOAD_TYPE};
use media_rtp::rtx::{
    pack_red_multi_into, pack_rtx_into, unpack_red, unwrap_rtx, NackTracker, RtxHistory,
    NACK_MAX_BATCH,
};

const SAMPLE_RATE: f64 = 48_000.0;
const FRAME_SAMPLES: usize = 960; // 20 ms
const TOTAL_FRAMES: usize = 250; // 5.0 s
const OPUS_PT: u8 = DEFAULT_PAYLOAD_TYPE;
const PRIMARY_SSRC: u32 = 0x1122_3344;
const RTX_SSRC: u32 = 0x1122_3345;

#[derive(Clone, Copy)]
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
    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

#[derive(Clone, Copy, Debug)]
struct Mode {
    name: &'static str,
    red_count: usize,
    rtx: bool,
    adaptive_jb: bool,
}

const MODES: [Mode; 6] = [
    Mode {
        name: "plain_opus",
        red_count: 0,
        rtx: false,
        adaptive_jb: false,
    },
    Mode {
        name: "red1_only",
        red_count: 1,
        rtx: false,
        adaptive_jb: false,
    },
    Mode {
        name: "red2_only",
        red_count: 2,
        rtx: false,
        adaptive_jb: false,
    },
    Mode {
        name: "rtx_only",
        red_count: 0,
        rtx: true,
        adaptive_jb: false,
    },
    Mode {
        name: "red2_plus_rtx",
        red_count: 2,
        rtx: true,
        adaptive_jb: false,
    },
    Mode {
        name: "red2_rtx_adapt",
        red_count: 2,
        rtx: true,
        adaptive_jb: true,
    },
];

#[derive(Clone, Copy, Debug)]
struct Profile {
    name: &'static str,
    seed: u64,
    one_way_ms: u64,
    jitter_ms: f64,
    jb_floor_ms: u32,
    loss_good: f64,
    enter_burst: f64,
    exit_burst: f64,
    loss_burst: f64,
}

const PROFILES: [Profile; 4] = [
    Profile {
        name: "wifi_5pct_loss",
        seed: 0x0001_5eed_a11c_e001,
        one_way_ms: 20,
        jitter_ms: 10.0,
        jb_floor_ms: 0,
        loss_good: 0.05,
        enter_burst: 0.0,
        exit_burst: 0.0,
        loss_burst: 0.0,
    },
    Profile {
        name: "cellular_15pct_loss",
        seed: 0x0002_5eed_b22d_f002,
        one_way_ms: 30,
        jitter_ms: 15.0,
        jb_floor_ms: 0,
        loss_good: 0.15,
        enter_burst: 0.0,
        exit_burst: 0.0,
        loss_burst: 0.0,
    },
    Profile {
        name: "burst_loss_low_rtt_jb80",
        seed: 0x0003_5eed_c33e_0003,
        one_way_ms: 15,
        jitter_ms: 10.0,
        jb_floor_ms: 80,
        loss_good: 0.02,
        enter_burst: 0.06,
        exit_burst: 0.35,
        loss_burst: 0.90,
    },
    Profile {
        name: "severe_20pct_loss_jb80",
        seed: 0x0004_5eed_d44f_1004,
        one_way_ms: 20,
        jitter_ms: 15.0,
        jb_floor_ms: 80,
        loss_good: 0.20,
        enter_burst: 0.0,
        exit_burst: 0.0,
        loss_burst: 0.0,
    },
];

/// Generate multi-harmonic voiced speech-like audio (48 kHz mono).
fn synthesize_pcm() -> Vec<f32> {
    let total = TOTAL_FRAMES * FRAME_SAMPLES;
    let mut pcm = Vec::with_capacity(total);
    let mut phase = 0.0f64;
    for i in 0..total {
        let t = i as f64 / SAMPLE_RATE;
        let f0 = 155.0 + 25.0 * (2.0 * std::f64::consts::PI * 0.7 * t).sin();
        phase += 2.0 * std::f64::consts::PI * f0 / SAMPLE_RATE;
        let env = 0.45 * (0.65 + 0.35 * (2.0 * std::f64::consts::PI * 2.1 * t).sin());
        let sample = env
            * (0.55 * phase.sin()
                + 0.25 * (2.0 * phase).sin()
                + 0.14 * (3.0 * phase).sin()
                + 0.06 * (4.0 * phase).sin());
        pcm.push(sample as f32);
    }
    pcm
}

fn encode_opus_stream(pcm: &[f32], loss_pct: u8) -> Vec<Vec<u8>> {
    let mut enc = Encoder::new(EncoderConfig {
        bitrate_bps: 32_000,
        complexity: 9,
        dtx: false,
        dred_duration_frames: 0,
        expected_loss_pct: loss_pct,
    })
    .expect("create opus encoder");
    enc.set_inband_fec(true).expect("enable in-band FEC");
    let mut out = vec![0u8; 1500];
    let mut frames = Vec::with_capacity(TOTAL_FRAMES);
    for i in 0..TOTAL_FRAMES {
        let start = i * FRAME_SAMPLES;
        let n = enc
            .encode(&pcm[start..start + FRAME_SAMPLES], &mut out)
            .expect("encode opus frame");
        frames.push(out[..n].to_vec());
    }
    frames
}

fn decode_clean_reference(frames: &[Vec<u8>]) -> Vec<f32> {
    let mut dec = Decoder::new(DecoderFeatures::NONE).expect("create ref decoder");
    let mut pcm = vec![0.0f32; TOTAL_FRAMES * FRAME_SAMPLES];
    for (i, f) in frames.iter().enumerate() {
        let start = i * FRAME_SAMPLES;
        let n = dec
            .decode(f, &mut pcm[start..start + FRAME_SAMPLES])
            .expect("decode ref frame");
        assert_eq!(n, FRAME_SAMPLES);
    }
    pcm
}

fn snr_db(reference: &[f32], actual: &[f32], stretch_frames: usize) -> f64 {
    let shift = stretch_frames * FRAME_SAMPLES;
    if actual.len() <= shift + 10 * FRAME_SAMPLES {
        return 0.0;
    }
    let aligned = &actual[shift..];
    let n = reference.len().min(aligned.len());
    // Skip first 10 frames (jitter buffer startup).
    let start = 10 * FRAME_SAMPLES;
    let mut sig = 0.0f64;
    let mut err = 0.0f64;
    for i in start..n {
        let r = reference[i] as f64;
        let d = r - aligned[i] as f64;
        sig += r * r;
        err += d * d;
    }
    if err <= 1e-12 {
        return 99.0;
    }
    10.0 * (sig / err).log10()
}

#[derive(Clone)]
struct WireEvent {
    arrival_ms: u64,
    is_rtx: bool,
    bytes: Vec<u8>,
}

struct Metrics {
    mode: &'static str,
    played_real_pct: f64,
    fec_pct: f64,
    concealed_plc_pct: f64,
    max_glitch_ms: u32,
    red_recovered: u32,
    rtx_recovered: u32,
    avg_jb_ms: u32,
    snr_db: f64,
    wire_kbps: f64,
}

fn build_plain_rtp(seq: u16, ts: u32, payload: &[u8]) -> Vec<u8> {
    let mut pkt = vec![0u8; 12 + payload.len()];
    pkt[0] = 0x80;
    pkt[1] = OPUS_PT;
    pkt[2..4].copy_from_slice(&seq.to_be_bytes());
    pkt[4..8].copy_from_slice(&ts.to_be_bytes());
    pkt[8..12].copy_from_slice(&PRIMARY_SSRC.to_be_bytes());
    pkt[12..].copy_from_slice(payload);
    pkt
}

fn sample_channel(rng: &mut Rng, p: &Profile, in_burst: &mut bool) -> (bool, u64) {
    let u = rng.unit();
    let drop = if p.enter_burst > 0.0 {
        if !*in_burst && u < p.enter_burst {
            *in_burst = true;
        } else if *in_burst && u < p.exit_burst {
            *in_burst = false;
        }
        let u2 = rng.unit();
        if *in_burst {
            u2 < p.loss_burst
        } else {
            u2 < p.loss_good
        }
    } else {
        u < p.loss_good
    };
    let delay = p.one_way_ms + (rng.unit() * p.jitter_ms) as u64;
    (drop, delay)
}

fn simulate(profile: &Profile, mode: Mode, opus_frames: &[Vec<u8>], ref_pcm: &[f32]) -> Metrics {
    let mut rng = Rng(profile.seed);
    let mut in_burst = false;
    let mut history = RtxHistory::new();
    let mut nack = NackTracker::new(20, 40, 2);
    let mut rtx_seq: u16 = 0;

    let mut wire_bytes: usize = 0;
    let mut events: Vec<WireEvent> = Vec::with_capacity(TOTAL_FRAMES * 2);

    // Pre-schedule primary TX packets on the exact same channel trace across modes.
    for (i, frame) in opus_frames.iter().enumerate() {
        let seq = (i + 1) as u16;
        let ts = ((i + 1) as u32) * (FRAME_TS as u32);
        let send_ms = (i as u64) * 20;
        history.push(seq, ts, false, frame);

        let pkt = if mode.red_count > 0 && i > 0 {
            let mut buf = vec![0u8; 1400];
            let k = mode.red_count.min(i);
            let mut prev_blocks: [(u32, &[u8]); 2] = [(0, &[]), (0, &[])];
            for (idx, src_i) in (i - k..i).enumerate() {
                prev_blocks[idx] = (
                    ((src_i + 1) as u32) * (FRAME_TS as u32),
                    opus_frames[src_i].as_slice(),
                );
            }
            let n = pack_red_multi_into(
                RED_PAYLOAD_TYPE,
                OPUS_PT,
                false,
                seq,
                ts,
                PRIMARY_SSRC,
                &prev_blocks[..k],
                frame,
                &mut buf,
            )
            .expect("pack RED");
            buf.truncate(n);
            buf
        } else {
            build_plain_rtp(seq, ts, frame)
        };
        wire_bytes += pkt.len();
        let (drop, delay) = sample_channel(&mut rng, profile, &mut in_burst);
        if !drop {
            events.push(WireEvent {
                arrival_ms: send_ms + delay,
                is_rtx: false,
                bytes: pkt,
            });
        }
    }

    let mut jb = JitterBuffer::new(JitterConfig {
        max_delay_ms: 160,
        ..JitterConfig::default()
    });
    if profile.jb_floor_ms > 0 {
        jb.set_floor_ms(profile.jb_floor_ms);
    }
    let mut last_primary_seq: u16 = 0;
    let mut last_primary_ts: u32 = 0;
    let mut active_floor_ms = profile.jb_floor_ms;
    let mut last_nack_ms: u64 = 0;
    let mut last_decay_ms: u64 = 0;
    let mut dec = Decoder::new(DecoderFeatures::NONE).expect("create decoder");

    let mut out_pcm = Vec::with_capacity(TOTAL_FRAMES * FRAME_SAMPLES);
    let mut played_real = 0u32;
    let mut fec_rec = 0u32;
    let mut concealed_plc = 0u32;
    let mut red_rec = 0u32;
    let mut rtx_rec = 0u32;
    let mut stretch_frames = 0usize;
    let mut cur_glitch = 0u32;
    let mut max_glitch = 0u32;
    let mut jb_target_sum = 0u64;
    let mut jb_samples = 0u64;
    let mut rtx_rng = Rng(profile.seed ^ 0x9e37_79b9_7f4a_7c15);
    let mut rtx_burst = false;
    let mut frame_buf = [0.0f32; FRAME_SAMPLES];
    let mut nack_out = [0u16; NACK_MAX_BATCH];

    let total_ticks = TOTAL_FRAMES as u64 + 12;
    let mut started = false;
    for tick in 0..total_ticks {
        let now_ms = tick * 20;
        events.sort_by_key(|e| e.arrival_ms);
        let ready_count = events.iter().take_while(|e| e.arrival_ms <= now_ms).count();
        let ready: Vec<WireEvent> = events.drain(..ready_count).collect();
        for ev in ready {
            if ev.is_rtx {
                if let Some((hdr, osn, payload)) = unwrap_rtx(&ev.bytes) {
                    let ext = osn as u64;
                    let ts = hdr.timestamp as u64;
                    if jb.wants(ts) && !jb.has(ts) {
                        jb.push_retransmit(
                            Packet {
                                ext_seq: ext,
                                timestamp: ts,
                                payload: payload.to_vec(),
                                dtx: false,
                            },
                            now_ms,
                        );
                        rtx_rec += 1;
                    }
                    nack.mark_received(osn);
                }
                continue;
            }
            let pt = ev.bytes[1] & 0x7f;
            if pt == RED_PAYLOAD_TYPE {
                if let Some(blocks) = unpack_red(&ev.bytes) {
                    let primary_seq = u16::from_be_bytes([ev.bytes[2], ev.bytes[3]]);
                    let primary_ts =
                        u32::from_be_bytes([ev.bytes[4], ev.bytes[5], ev.bytes[6], ev.bytes[7]]);
                    last_primary_seq = primary_seq;
                    last_primary_ts = primary_ts;
                    if mode.rtx {
                        nack.record(primary_seq, now_ms);
                    }
                    for (back, red_b) in blocks.redundant_blocks() {
                        let r_seq = primary_seq.wrapping_sub(back);
                        let r_ts = primary_ts.wrapping_sub(red_b.ts_offset as u32) as u64;
                        nack.mark_received(r_seq);
                        if jb.push_redundant(Packet {
                            ext_seq: r_seq as u64,
                            timestamp: r_ts,
                            payload: red_b.payload.to_vec(),
                            dtx: false,
                        }) {
                            red_rec += 1;
                        }
                    }
                    jb.push(
                        Packet {
                            ext_seq: primary_seq as u64,
                            timestamp: primary_ts as u64,
                            payload: blocks.primary.payload.to_vec(),
                            dtx: false,
                        },
                        now_ms,
                    );
                }
            } else {
                let seq = u16::from_be_bytes([ev.bytes[2], ev.bytes[3]]);
                let ts = u32::from_be_bytes([ev.bytes[4], ev.bytes[5], ev.bytes[6], ev.bytes[7]]);
                last_primary_seq = seq;
                last_primary_ts = ts;
                jb.push(
                    Packet {
                        ext_seq: seq as u64,
                        timestamp: ts as u64,
                        payload: ev.bytes[12..].to_vec(),
                        dtx: false,
                    },
                    now_ms,
                );
                if mode.rtx {
                    nack.record(seq, now_ms);
                }
            }
        }

        if mode.rtx {
            let n = nack.collect_nacks(now_ms, &mut nack_out);
            let mut emitted_any = false;
            for &miss_seq in &nack_out[..n] {
                let back = last_primary_seq.wrapping_sub(miss_seq) as i16;
                if back > 0 {
                    let est_ts =
                        last_primary_ts.wrapping_sub((back as u32).wrapping_mul(FRAME_TS as u32));
                    if !jb.wants(est_ts as u64) {
                        nack.mark_received(miss_seq);
                        continue;
                    }
                }
                if let Some(f) = history.get(miss_seq) {
                    let mut rbuf = vec![0u8; 1400];
                    if let Some(len) = pack_rtx_into(
                        RTX_PAYLOAD_TYPE,
                        f.marker,
                        rtx_seq,
                        f.timestamp,
                        RTX_SSRC,
                        miss_seq,
                        f.payload,
                        &mut rbuf,
                    ) {
                        emitted_any = true;
                        rtx_seq = rtx_seq.wrapping_add(1);
                        rbuf.truncate(len);
                        wire_bytes += len;
                        let (drop, delay) = sample_channel(&mut rtx_rng, profile, &mut rtx_burst);
                        if !drop {
                            // Full RTT = profile.one_way_ms (NACK uplink) + delay (RTX downlink).
                            events.push(WireEvent {
                                arrival_ms: now_ms + profile.one_way_ms + delay,
                                is_rtx: true,
                                bytes: rbuf,
                            });
                        }
                    }
                }
            }
            if mode.adaptive_jb && emitted_any {
                last_nack_ms = now_ms;
                let rtt_ms = (profile.one_way_ms * 2) as u32;
                let target = (rtt_ms + 30).clamp(40, 120);
                if target > active_floor_ms {
                    active_floor_ms = target;
                    last_decay_ms = now_ms;
                    jb.set_floor_ms(target);
                }
            }
        }
        if mode.adaptive_jb
            && active_floor_ms > profile.jb_floor_ms
            && now_ms.saturating_sub(last_nack_ms) >= 2_000
            && now_ms.saturating_sub(last_decay_ms) >= 1_000
        {
            active_floor_ms = active_floor_ms.saturating_sub(20).max(profile.jb_floor_ms);
            last_decay_ms = now_ms;
            jb.set_floor_ms(active_floor_ms);
        }

        if out_pcm.len() >= TOTAL_FRAMES * FRAME_SAMPLES {
            break;
        }
        match jb.pop(now_ms) {
            Playout::Frame(p) => {
                started = true;
                dec.decode(&p.payload, &mut frame_buf).expect("decode");
                out_pcm.extend_from_slice(&frame_buf);
                played_real += 1;
                cur_glitch = 0;
            }
            Playout::Lost {
                next: Some((nxt, off)),
                ..
            } if off == FRAME_TS => {
                started = true;
                if dec.decode_fec(&nxt.payload, &mut frame_buf).is_ok() {
                    fec_rec += 1;
                    cur_glitch = 0;
                } else {
                    dec.conceal(&mut frame_buf).expect("plc");
                    concealed_plc += 1;
                    cur_glitch += 1;
                    max_glitch = max_glitch.max(cur_glitch);
                }
                out_pcm.extend_from_slice(&frame_buf);
            }
            Playout::Stretch if started => {
                stretch_frames += 1;
                dec.conceal(&mut frame_buf).expect("plc");
                out_pcm.extend_from_slice(&frame_buf);
            }
            Playout::Lost { .. } | Playout::Hold if started => {
                dec.conceal(&mut frame_buf).expect("plc");
                out_pcm.extend_from_slice(&frame_buf);
                concealed_plc += 1;
                cur_glitch += 1;
                max_glitch = max_glitch.max(cur_glitch);
            }
            _ => {}
        }
        if started {
            jb_target_sum += jb.target_ms() as u64;
            jb_samples += 1;
        }
    }

    let total_played = (played_real + fec_rec + concealed_plc).max(1) as f64;
    Metrics {
        mode: mode.name,
        played_real_pct: played_real as f64 * 100.0 / total_played,
        fec_pct: fec_rec as f64 * 100.0 / total_played,
        concealed_plc_pct: concealed_plc as f64 * 100.0 / total_played,
        max_glitch_ms: max_glitch * 20,
        red_recovered: red_rec,
        rtx_recovered: rtx_rec,
        avg_jb_ms: (jb_target_sum / jb_samples.max(1)) as u32,
        snr_db: snr_db(ref_pcm, &out_pcm, stretch_frames),
        wire_kbps: (wire_bytes as f64 * 8.0) / 5.0 / 1000.0,
    }
}

#[test]
fn bad_network_audio_comparison() {
    let src_pcm = synthesize_pcm();
    let opus_frames = encode_opus_stream(&src_pcm, 15);
    let ref_pcm = decode_clean_reference(&opus_frames);

    println!("\n=== PiccoloRTC Bad-Network Audio Comparison (real libopus 1.6.1 32kbps + JitterBuffer, 250 frames / 5.0s) ===");
    for profile in &PROFILES {
        println!("\n--- Profile: {} (one_way={}ms, jitter=±{:.0}ms, loss_good={:.0}%, burst_enter={:.0}%) ---",
            profile.name, profile.one_way_ms, profile.jitter_ms, profile.loss_good * 100.0, profile.enter_burst * 100.0);
        println!(
            "{:<16} {:>7} {:>6} {:>7} {:>9} {:>7} {:>7} {:>7} {:>7} {:>9}",
            "mode",
            "real%",
            "fec%",
            "plc%",
            "maxGlitch",
            "redRec",
            "rtxRec",
            "avgJB",
            "snrDB",
            "wireKbps"
        );
        let mut results = Vec::new();
        for mode in MODES {
            let m = simulate(profile, mode, &opus_frames, &ref_pcm);
            println!(
                "{:<16} {:>6.1}% {:>5.1}% {:>6.1}% {:>7}ms {:>7} {:>7} {:>5}ms {:>7.1} {:>9.1}",
                m.mode,
                m.played_real_pct,
                m.fec_pct,
                m.concealed_plc_pct,
                m.max_glitch_ms,
                m.red_recovered,
                m.rtx_recovered,
                m.avg_jb_ms,
                m.snr_db,
                m.wire_kbps,
            );
            results.push(m);
        }
        let plain = &results[0];
        let red1 = &results[1];
        let red2 = &results[2];
        let rtx_only = &results[3];
        let red2_rtx = &results[4];
        if profile.name == "wifi_5pct_loss" || profile.name == "cellular_15pct_loss" {
            assert!(
                red2_rtx.concealed_plc_pct <= plain.concealed_plc_pct
                    && red2_rtx.played_real_pct > plain.played_real_pct
                    && red2.played_real_pct >= red1.played_real_pct,
                "{}: expected red2_rtx > plain and red2 >= red1 (plain={:.1}%, red1={:.1}%, red2={:.1}%, red2_rtx={:.1}%)",
                profile.name, plain.played_real_pct, red1.played_real_pct, red2.played_real_pct, red2_rtx.played_real_pct
            );
        }
        if profile.name == "burst_loss_low_rtt_jb80" {
            assert!(
                red2_rtx.played_real_pct >= red2.played_real_pct
                    && red2_rtx.concealed_plc_pct <= red2.concealed_plc_pct
                    && rtx_only.rtx_recovered > 0
                    && rtx_only.played_real_pct > plain.played_real_pct,
                "{}: expected rtx_only > plain and red2_rtx >= red2 (plain={:.1}%, rtx={:.1}% rtxRec={}, red2={:.1}%, both={:.1}% rtxRec={})",
                profile.name, plain.played_real_pct, rtx_only.played_real_pct, rtx_only.rtx_recovered,
                red2.played_real_pct, red2_rtx.played_real_pct, red2_rtx.rtx_recovered
            );
        }
    }
}
