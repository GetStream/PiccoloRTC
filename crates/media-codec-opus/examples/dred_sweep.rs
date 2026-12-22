//! Prints DRED coverage and packet size vs bitrate / loss% / duration on speech.
use media_codec_opus::*;

fn main() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/audio/speech_a_48k.wav"
    );
    let pcm: Vec<f32> = hound::WavReader::open(path)
        .unwrap()
        .samples::<i16>()
        .map(|s| s.unwrap() as f32 / 32768.0)
        .collect();
    let mut buf = [0u8; MAX_PACKET_BYTES];
    let mut dred = DredDecoder::new().unwrap();
    println!("bitrate loss dur | avg_B  pkts_with_dred  median_avail_ms max_avail_ms");
    for &br in &[16_000, 24_000, 32_000, 48_000, 64_000] {
        for &loss in &[5u8, 10, 20, 40] {
            for &dur in &[10u8, 50, 100] {
                let mut enc = Encoder::new(EncoderConfig {
                    bitrate_bps: br,
                    dtx: false,
                    dred_duration_frames: dur,
                    expected_loss_pct: loss,
                    ..Default::default()
                })
                .unwrap();
                let mut sizes = 0usize;
                let mut with = 0;
                let mut av = Vec::new();
                let mut n = 0;
                for f in pcm.chunks_exact(960) {
                    let len = enc.encode(f, &mut buf).unwrap();
                    sizes += len;
                    n += 1;
                    let i = dred.parse(&buf[..len], MAX_DRED_SAMPLES).unwrap();
                    if i.available_samples > 0 {
                        with += 1;
                    }
                    av.push(i.available_samples);
                }
                av.sort();
                println!(
                    "{br:6} {loss:3} {dur:4} | {:6.1} {with:4}/{n} {:6.1} {:6.1}",
                    sizes as f64 / n as f64,
                    av[n / 2] as f64 / 48.0,
                    av[n - 1] as f64 / 48.0
                );
            }
        }
    }
}
