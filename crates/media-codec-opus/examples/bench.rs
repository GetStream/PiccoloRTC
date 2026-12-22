//! CPU benchmark: 8 simultaneous decoders on speech with 10 % packet loss,
//! comparing local neural decoder features, plus encoder cost with/without
//! DRED.
//!
//! `cargo run --release -p media-codec-opus --example bench [seconds]`
//! (default 60 s of audio per stream).

use std::time::Instant;

use media_codec_opus::*;

const STREAMS: usize = 8;

fn load(name: &str) -> Vec<f32> {
    let path = format!(
        "{}/../../tests/fixtures/audio/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    hound::WavReader::open(path)
        .expect("fixture")
        .samples::<i16>()
        .map(|s| s.unwrap() as f32 / 32768.0)
        .collect()
}

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> f64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn main() {
    let seconds: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);
    let frames_per_stream = seconds * 50;
    let mut src = load("speech_a_48k.wav");
    src.extend(load("speech_b_48k.wav"));
    let src_frames = src.len() / FRAME_SAMPLES;

    let cfg = EncoderConfig {
        dtx: false,
        dred_duration_frames: 50,
        expected_loss_pct: 20,
        ..Default::default()
    };
    // Pre-encode one packet stream per decoder (different start offsets).
    let mut buf = [0u8; MAX_PACKET_BYTES];
    let mut streams: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut enc_time = [0f64; 2];
    for s in 0..STREAMS {
        let mut enc = Encoder::new(cfg).unwrap();
        let mut plain = Encoder::new(EncoderConfig {
            dred_duration_frames: 0,
            ..cfg
        })
        .unwrap();
        let mut pk = Vec::with_capacity(frames_per_stream);
        for i in 0..frames_per_stream {
            let f = (i + s * 61) % src_frames;
            let pcm = &src[f * FRAME_SAMPLES..(f + 1) * FRAME_SAMPLES];
            let t = Instant::now();
            let n = enc.encode(pcm, &mut buf).unwrap();
            enc_time[0] += t.elapsed().as_secs_f64();
            pk.push(buf[..n].to_vec());
            let t = Instant::now();
            plain.encode(pcm, &mut buf).unwrap();
            enc_time[1] += t.elapsed().as_secs_f64();
        }
        streams.push(pk);
    }
    let audio = seconds as f64;
    println!(
        "libopus: {} (NEON: {})",
        capabilities().libopus_version,
        capabilities().neon
    );
    println!(
        "encoder (1 stream, complexity 9, 24 kbps): DRED on {:.4} / off {:.4} of one core ({:.0}x / {:.0}x realtime)",
        enc_time[0] / STREAMS as f64 / audio,
        enc_time[1] / STREAMS as f64 / audio,
        audio * STREAMS as f64 / enc_time[0],
        audio * STREAMS as f64 / enc_time[1]
    );

    let mut rng = Lcg(7);
    let lost: Vec<Vec<bool>> = (0..STREAMS)
        .map(|_| {
            (0..frames_per_stream)
                .map(|i| i > 2 && rng.next() < 0.10)
                .collect()
        })
        .collect();

    let configs: [(&str, DecoderFeatures, bool); 6] = [
        ("plain (classic PLC)", DecoderFeatures::NONE, false),
        (
            "Deep PLC",
            DecoderFeatures {
                deep_plc: true,
                ..DecoderFeatures::NONE
            },
            false,
        ),
        (
            "Deep PLC + OSCE LACE",
            DecoderFeatures {
                deep_plc: true,
                osce: OsceMode::Lace,
                osce_bwe: false,
            },
            false,
        ),
        (
            "Deep PLC + OSCE NoLACE",
            DecoderFeatures {
                deep_plc: true,
                osce: OsceMode::NoLace,
                osce_bwe: false,
            },
            false,
        ),
        ("plain + DRED recovery", DecoderFeatures::NONE, true),
        (
            "Deep PLC + NoLACE + DRED",
            DecoderFeatures {
                deep_plc: true,
                osce: OsceMode::NoLace,
                osce_bwe: false,
            },
            true,
        ),
    ];
    println!(
        "\n{STREAMS} streams x {seconds} s, 10 % random loss, 24 kbps speech, DRED 500 ms/loss_perc 20 in bitstream for all rows"
    );
    println!(
        "{:<28} {:>10} {:>14} {:>12}",
        "decoder features", "wall s", "x realtime", "core % (8)"
    );
    for (name, feats, use_dred) in configs {
        let mut decs: Vec<Decoder> = (0..STREAMS).map(|_| Decoder::new(feats).unwrap()).collect();
        let mut dreds: Vec<DredDecoder> =
            (0..STREAMS).map(|_| DredDecoder::new().unwrap()).collect();
        let mut out = [0f32; FRAME_SAMPLES];
        let mut gap = [0usize; STREAMS];
        let t = Instant::now();
        // Interleave streams frame by frame like a real mixer would.
        for i in 0..frames_per_stream {
            for s in 0..STREAMS {
                if lost[s][i] {
                    gap[s] += 1;
                    continue;
                }
                let pkt = &streams[s][i];
                if gap[s] > 0 {
                    let k = gap[s];
                    let info = if use_dred {
                        dreds[s].parse(pkt, (k * FRAME_SAMPLES) as u32).ok()
                    } else {
                        None
                    };
                    for j in (1..=k).rev() {
                        let off = (j * FRAME_SAMPLES) as u32;
                        match info {
                            Some(inf) if inf.covers(off, FRAME_SAMPLES as u32) => {
                                decs[s].decode_dred(&dreds[s], off, &mut out).unwrap();
                            }
                            _ => {
                                decs[s].conceal(&mut out).unwrap();
                            }
                        }
                    }
                    gap[s] = 0;
                }
                decs[s].decode(pkt, &mut out).unwrap();
                std::hint::black_box(&out);
            }
        }
        let wall = t.elapsed().as_secs_f64();
        println!(
            "{name:<28} {wall:>10.3} {:>13.1}x {:>11.1}%",
            audio * STREAMS as f64 / wall,
            100.0 * wall / audio
        );
    }

    // Mostly silent room: 1 s talk / 4 s silence per stream, DTX on, no loss.
    let mut room = Vec::new();
    while room.len() < seconds * 48_000 {
        let o = (room.len() / 5) % (src.len() - 48_000);
        room.extend_from_slice(&src[o..o + 48_000]);
        room.extend(std::iter::repeat_n(0.0f32, 4 * 48_000));
    }
    room.truncate(seconds * 48_000);
    let mut enc = Encoder::new(EncoderConfig::default()).unwrap();
    let dtx_packets: Vec<Vec<u8>> = room
        .chunks_exact(FRAME_SAMPLES)
        .map(|f| {
            let n = enc.encode(f, &mut buf).unwrap();
            buf[..n].to_vec()
        })
        .collect();
    let ndtx = dtx_packets.iter().filter(|p| is_dtx_packet(p)).count();
    println!(
        "\n{STREAMS} streams x {seconds} s, DTX on, 20 % talk / 80 % silence ({ndtx}/{} packets DTX), no loss",
        dtx_packets.len()
    );
    println!(
        "{:<28} {:>10} {:>14} {:>12}",
        "decoder features", "wall s", "x realtime", "core % (8)"
    );
    for (name, feats) in [
        ("plain", DecoderFeatures::NONE),
        (
            "Deep PLC",
            DecoderFeatures {
                deep_plc: true,
                ..DecoderFeatures::NONE
            },
        ),
        (
            "Deep PLC + OSCE NoLACE",
            DecoderFeatures {
                deep_plc: true,
                osce: OsceMode::NoLace,
                osce_bwe: false,
            },
        ),
    ] {
        let mut decs: Vec<Decoder> = (0..STREAMS).map(|_| Decoder::new(feats).unwrap()).collect();
        let mut out = [0f32; FRAME_SAMPLES];
        let t = Instant::now();
        for p in &dtx_packets {
            for d in decs.iter_mut() {
                d.decode(p, &mut out).unwrap();
                std::hint::black_box(&out);
            }
        }
        let wall = t.elapsed().as_secs_f64();
        println!(
            "{name:<28} {wall:>10.3} {:>13.1}x {:>11.1}%",
            audio * STREAMS as f64 / wall,
            100.0 * wall / audio
        );
    }
}
