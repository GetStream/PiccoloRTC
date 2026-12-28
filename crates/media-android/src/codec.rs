//! Minimal codec trait, plain `libopus` adapter (no neural weights), and strict PEM root loader.
use std::collections::HashMap;
use std::sync::Arc;

use media_base::engine::MAX_RX_TRACKS;
use media_codec_opus::{Decoder, DecoderFeatures, Encoder, EncoderConfig, OsceMode};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;

/// Audio codec contract used by [`crate::host::AudioPipeline`].
pub trait Codec {
    /// Encode one 20 ms frame (960 samples at 48 kHz mono); `None` skips the frame.
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize>;
    /// Create or reset the decoder for `track_id`.
    fn open(&mut self, track_id: u32);
    /// Close and drop decoder state for `track_id`.
    fn close(&mut self, track_id: u32);
    /// Decode `packet` into `out`. `None` requests packet-loss concealment (PLC).
    fn decode(&mut self, track_id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool;
    /// Rebuild the lost frame just before `next` using in-band FEC (Opus LBRR).
    fn decode_fec(&mut self, _track_id: u32, _next: &[u8], _out: &mut [f32]) -> bool {
        false
    }
    /// Rebuild a lost frame `dist` samples before `next` (handles 1-frame in-band FEC).
    fn decode_gap(&mut self, track_id: u32, next: &[u8], dist: u32, out: &mut [f32]) -> bool {
        dist == 960 && self.decode_fec(track_id, next, out)
    }
    /// Hint observed packet loss percentage (0..=50) to scale in-band FEC.
    fn set_loss_hint(&mut self, _pct: u8) {}
    /// Update encoder target bitrate in bits/s.
    fn set_bitrate(&mut self, _bps: i32) {}
    /// Enable or disable Opus discontinuous transmission (DTX).
    fn set_dtx(&mut self, _dtx: bool) {}
}

/// Default expected packet loss percentage for libopus in-band FEC (LBRR).
/// Starts at 0% on clean links so full bitrate goes to primary SILK/CELT coding,
/// and scales dynamically from receiver feedback when RED is inactive.
const DEFAULT_EXPECTED_LOSS_PCT: u8 = 0;

/// Plain `libopus` encoder/decoder pool (in-band FEC + DTX, zero neural extensions).
pub struct OpusCodec {
    enc: Encoder,
    decs: HashMap<u32, Decoder>,
}

impl OpusCodec {
    pub fn new(bitrate: i32) -> anyhow::Result<Self> {
        let mut enc = Encoder::new(EncoderConfig {
            bitrate_bps: bitrate,
            dtx: true,
            expected_loss_pct: DEFAULT_EXPECTED_LOSS_PCT,
            ..Default::default()
        })?;
        enc.set_inband_fec(true)?;
        Ok(Self {
            enc,
            decs: HashMap::with_capacity(MAX_RX_TRACKS),
        })
    }

    #[cfg(test)]
    pub(crate) fn dtx_enabled(&self) -> bool {
        self.enc.dtx().unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) fn expected_loss_pct(&self) -> u8 {
        self.enc.packet_loss_perc().unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn bitrate_bps(&self) -> i32 {
        self.enc.bitrate().unwrap_or(0)
    }
}

impl Codec for OpusCodec {
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize> {
        self.enc.encode(pcm, out).ok()
    }

    fn open(&mut self, track_id: u32) {
        if self.decs.len() >= MAX_RX_TRACKS && !self.decs.contains_key(&track_id) {
            return;
        }
        let f = DecoderFeatures {
            deep_plc: false,
            osce: OsceMode::Off,
            osce_bwe: false,
        };
        if let Ok(d) = Decoder::new(f) {
            self.decs.insert(track_id, d);
        }
    }

    fn close(&mut self, track_id: u32) {
        self.decs.remove(&track_id);
    }

    fn decode(&mut self, track_id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool {
        let Some(d) = self.decs.get_mut(&track_id) else {
            return false;
        };
        match packet {
            Some(p) => d.decode(p, out).is_ok(),
            None => d.conceal(out).is_ok(),
        }
    }

    fn decode_fec(&mut self, track_id: u32, next: &[u8], out: &mut [f32]) -> bool {
        self.decs
            .get_mut(&track_id)
            .is_some_and(|d| d.decode_fec(next, out).is_ok())
    }

    fn set_loss_hint(&mut self, pct: u8) {
        let _ = self.enc.set_packet_loss_perc(pct.min(50));
    }

    fn set_bitrate(&mut self, bps: i32) {
        let _ = self.enc.set_bitrate(bps.clamp(6_000, 510_000));
    }

    fn set_dtx(&mut self, dtx: bool) {
        let _ = self.enc.set_dtx(dtx);
    }
}

impl media_base::engine::AudioCodec for OpusCodec {
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize> {
        Codec::encode(self, pcm, out)
    }

    fn open_decoder(&mut self, id: u32) {
        Codec::open(self, id);
    }

    fn close_decoder(&mut self, id: u32) {
        Codec::close(self, id);
    }

    fn reset_decoder(&mut self, id: u32) {
        if let Some(d) = self.decs.get_mut(&id) {
            let _ = d.reset();
        }
    }

    fn decode(&mut self, id: u32, packet: Option<&[u8]>, out: &mut [f32]) -> bool {
        Codec::decode(self, id, packet, out)
    }

    fn decode_fec(&mut self, id: u32, next: &[u8], out: &mut [f32]) -> bool {
        Codec::decode_fec(self, id, next, out)
    }

    fn set_bitrate(&mut self, bps: i32) {
        Codec::set_bitrate(self, bps);
    }

    fn set_loss_hint(&mut self, pct: u8) {
        Codec::set_loss_hint(self, pct);
    }

    fn set_dtx(&mut self, dtx: bool) {
        Codec::set_dtx(self, dtx);
    }
}

/// Parse PEM-encoded CA certificates into a `rustls::RootCertStore`.
/// Fails closed if the PEM contains no valid certificates.
pub fn roots_from_pem(pem: &[u8]) -> anyhow::Result<Arc<rustls::RootCertStore>> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(pem) {
        roots.add(cert?)?;
    }
    anyhow::ensure!(!roots.is_empty(), "no CA certificate in PEM");
    Ok(Arc::new(roots))
}

/// A freshly made CA certificate, so TLS tests need nothing on disk.
#[cfg(test)]
pub(crate) fn test_ca_pem() -> Vec<u8> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    cert.cert.pem().into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_frame(frame_idx: usize) -> Vec<f32> {
        let base = frame_idx * 960;
        (0..960)
            .map(|i| {
                let t = (base + i) as f32 / 48_000.0;
                // Voiced-like multi-harmonic signal so libopus selects SILK/hybrid with LBRR.
                0.28 * (2.0 * std::f32::consts::PI * 180.0 * t).sin()
                    + 0.14 * (2.0 * std::f32::consts::PI * 360.0 * t).sin()
                    + 0.07 * (2.0 * std::f32::consts::PI * 540.0 * t).sin()
            })
            .collect()
    }

    fn rms(samples: &[f32]) -> f32 {
        let sum_sq: f32 = samples.iter().map(|s| s * s).sum();
        (sum_sq / samples.len().max(1) as f32).sqrt()
    }

    #[test]
    fn opus_codec_encode_decode_roundtrip_and_close() {
        let mut c = OpusCodec::new(24_000).unwrap();
        let mut pkt = vec![0u8; 1276];
        let mut out = vec![0f32; 960];

        // Track not yet opened: decode/conceal/fec must return false.
        assert!(!c.decode(7, None, &mut out));
        let pcm = test_frame(0);
        let n = c.encode(&pcm, &mut pkt).unwrap();
        assert!(n > 2);
        assert!(!c.decode(7, Some(&pkt[..n]), &mut out));

        // Open, decode, verify non-zero finite audio.
        c.open(7);
        assert!(c.decode(7, Some(&pkt[..n]), &mut out));
        assert!(out.iter().all(|s| s.is_finite()));

        // Warm up decoder across a few frames so energy is present.
        let mut max_rms = rms(&out);
        for idx in 1..6 {
            let n = c.encode(&test_frame(idx), &mut pkt).unwrap();
            assert!(c.decode(7, Some(&pkt[..n]), &mut out));
            max_rms = max_rms.max(rms(&out));
        }
        assert!(
            max_rms > 0.05,
            "expected audible decoded signal, got rms={max_rms}"
        );

        // Invalid output buffer length rejected gracefully.
        assert!(!c.decode(7, Some(&pkt[..n]), &mut []));

        // Close removes decoder state.
        c.close(7);
        assert!(!c.decode(7, Some(&pkt[..n]), &mut out));
        assert!(!c.decode(7, None, &mut out));
        assert!(!c.decode_fec(7, &pkt[..n], &mut out));
    }

    #[test]
    fn opus_codec_plc_concealment() {
        let mut c = OpusCodec::new(24_000).unwrap();
        c.open(1);
        let mut pkt = vec![0u8; 1276];
        let mut out = vec![0f32; 960];

        for idx in 0..5 {
            let n = c.encode(&test_frame(idx), &mut pkt).unwrap();
            assert!(c.decode(1, Some(&pkt[..n]), &mut out));
        }
        out.fill(0.0);
        assert!(c.decode(1, None, &mut out));
        assert!(out.iter().all(|s| s.is_finite()));
        assert!(rms(&out) > 0.001, "expected non-silent PLC output");
    }

    #[test]
    fn opus_codec_inband_fec_and_decode_gap() {
        let mut c = OpusCodec::new(24_000).unwrap();
        c.set_loss_hint(25);
        // Values above 50 clamp safely without error.
        c.set_loss_hint(100);
        c.open(42);

        let mut packets = Vec::new();
        for idx in 0..24 {
            let mut pkt = vec![0u8; 1276];
            let n = c.encode(&test_frame(idx), &mut pkt).unwrap();
            pkt.truncate(n);
            packets.push(pkt);
        }

        // Prime decoder on the first packet, then probe decode_gap on subsequent packets.
        let mut out = vec![0f32; 960];
        assert!(c.decode(42, Some(&packets[0]), &mut out));
        let mut recovered_fec = false;
        for pkt in &packets[1..] {
            // Non-960 distances never trigger 1-frame in-band FEC.
            assert!(!c.decode_gap(42, pkt, 480, &mut out));
            assert!(!c.decode_gap(42, pkt, 1920, &mut out));
            if c.decode_gap(42, pkt, 960, &mut out) {
                assert!(out.iter().all(|s| s.is_finite()));
                recovered_fec = true;
                break;
            }
            assert!(c.decode(42, Some(pkt), &mut out));
        }
        assert!(
            recovered_fec,
            "expected at least one packet with in-band FEC (LBRR)"
        );
    }

    #[test]
    fn opus_codec_starts_at_zero_loss_hint_and_enables_lbrr_on_loss_hint() {
        let mut c = OpusCodec::new(24_000).unwrap();
        assert_eq!(c.expected_loss_pct(), 0);
        c.set_loss_hint(10);
        assert_eq!(c.expected_loss_pct(), 10);
        c.open(77);

        let mut packets = Vec::new();
        for idx in 0..24 {
            let mut pkt = vec![0u8; 1276];
            let n = c.encode(&test_frame(idx), &mut pkt).unwrap();
            pkt.truncate(n);
            packets.push(pkt);
        }

        let mut out = vec![0f32; 960];
        assert!(c.decode(77, Some(&packets[0]), &mut out));
        let mut saw_lbrr = false;
        let mut recovered = false;
        for pkt in &packets[1..] {
            if media_codec_opus::packet_has_lbrr(pkt) {
                saw_lbrr = true;
                if c.decode_gap(77, pkt, 960, &mut out) {
                    assert!(out.iter().all(|s| s.is_finite()));
                    recovered = true;
                    break;
                }
            }
            assert!(c.decode(77, Some(pkt), &mut out));
        }
        assert!(
            saw_lbrr && recovered,
            "expected LBRR in-band FEC after set_loss_hint(10) (saw_lbrr={saw_lbrr}, recovered={recovered})"
        );
    }

    #[test]
    fn opus_codec_set_dtx_controls_silence_suppression() {
        let mut c = OpusCodec::new(24_000).unwrap();
        assert!(c.dtx_enabled());
        c.set_dtx(false);
        assert!(!c.dtx_enabled());

        let silence = vec![0f32; 960];
        let mut pkt = vec![0u8; 1276];
        let mut min_len_no_dtx = usize::MAX;
        for _ in 0..30 {
            let n = c.encode(&silence, &mut pkt).unwrap();
            min_len_no_dtx = min_len_no_dtx.min(n);
        }
        assert!(
            min_len_no_dtx > 2,
            "expected non-DTX packets (>2 bytes) when dtx=false, got min_len={min_len_no_dtx}"
        );

        c.set_dtx(true);
        assert!(c.dtx_enabled());
        let mut saw_dtx = false;
        for _ in 0..30 {
            let n = c.encode(&silence, &mut pkt).unwrap();
            if n <= 2 {
                saw_dtx = true;
                break;
            }
        }
        assert!(saw_dtx, "expected DTX packet (<=2 bytes) when dtx=true");
    }

    #[test]
    fn roots_from_pem_valid_empty_and_invalid() {
        assert!(roots_from_pem(b"").is_err());
        assert!(roots_from_pem(b"   \n\t  ").is_err());
        assert!(roots_from_pem(b"not a pem certificate").is_err());
        assert!(roots_from_pem(
            b"-----BEGIN CERTIFICATE-----\n!!!corrupt!!!\n-----END CERTIFICATE-----\n"
        )
        .is_err());

        let ca = test_ca_pem();
        let store = roots_from_pem(&ca).unwrap();
        assert!(!store.is_empty());

        // Valid cert followed by corrupt PEM block must fail closed.
        let mut mixed = ca;
        mixed.extend_from_slice(
            b"\n-----BEGIN CERTIFICATE-----\n!!!bad!!!\n-----END CERTIFICATE-----\n",
        );
        assert!(roots_from_pem(&mixed).is_err());
    }
}
