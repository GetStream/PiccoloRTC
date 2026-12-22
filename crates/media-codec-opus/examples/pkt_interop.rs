//! Bitstream interop helper for the iOS size study (tools/size-lab/os-gates).
//! Packet files are 16-bit big-endian length-prefixed Opus packets (20 ms, 48 kHz mono).
//!
//! `pkt_interop decode <in.pkts> <out.wav>`  – decode with libopus
//! `pkt_interop encode <in.wav> <out.pkts> [bitrate]` – encode with libopus
use media_codec_opus::{Decoder, DecoderFeatures, Encoder, EncoderConfig};

fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "decode" => {
            let d = std::fs::read(&a[2]).unwrap();
            let mut dec = Decoder::new(DecoderFeatures::default()).unwrap();
            let spec = hound::WavSpec {
                channels: 1,
                sample_rate: 48_000,
                bits_per_sample: 32,
                sample_format: hound::SampleFormat::Float,
            };
            let mut w = hound::WavWriter::create(&a[3], spec).unwrap();
            let (mut i, mut n, mut bad) = (0, 0, 0);
            let mut pcm = [0f32; 960];
            while i + 2 <= d.len() {
                let len = u16::from_be_bytes([d[i], d[i + 1]]) as usize;
                i += 2;
                match dec.decode(&d[i..i + len], &mut pcm) {
                    Ok(k) => pcm[..k].iter().for_each(|&x| w.write_sample(x).unwrap()),
                    Err(_) => bad += 1,
                }
                i += len;
                n += 1;
            }
            println!("{{\"decoded_packets\": {n}, \"errors\": {bad}}}");
        }
        "encode" => {
            let r = hound::WavReader::open(&a[2]).unwrap();
            let s: Vec<f32> = match r.spec().sample_format {
                hound::SampleFormat::Float => r.into_samples::<f32>().map(|x| x.unwrap()).collect(),
                hound::SampleFormat::Int => r
                    .into_samples::<i16>()
                    .map(|x| x.unwrap() as f32 / 32768.0)
                    .collect(),
            };
            let bitrate = a.get(4).map(|b| b.parse().unwrap()).unwrap_or(32_000);
            let mut enc = Encoder::new(EncoderConfig {
                bitrate_bps: bitrate,
                dtx: false,
                ..Default::default()
            })
            .unwrap();
            let mut out = Vec::new();
            let mut buf = [0u8; 1500];
            for c in s.chunks_exact(960) {
                let n = enc.encode(c, &mut buf).unwrap();
                out.extend_from_slice(&(n as u16).to_be_bytes());
                out.extend_from_slice(&buf[..n]);
            }
            std::fs::write(&a[3], out).unwrap();
        }
        _ => panic!("usage"),
    }
}
