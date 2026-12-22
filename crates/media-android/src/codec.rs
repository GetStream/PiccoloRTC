//! Minimal codec trait, plain `libopus` adapter (no neural weights), and strict PEM root loader.
use std::collections::HashMap;
use std::sync::Arc;

use media_codec_opus::{Decoder, DecoderFeatures, Encoder, EncoderConfig, OsceMode};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;

/// Audio codec contract used by [`crate::signal_v2::AudioPipeline`].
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
}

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
            ..Default::default()
        })?;
        enc.set_inband_fec(true)?;
        Ok(Self {
            enc,
            decs: HashMap::new(),
        })
    }
}

impl Codec for OpusCodec {
    fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Option<usize> {
        self.enc.encode(pcm, out).ok()
    }

    fn open(&mut self, track_id: u32) {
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
