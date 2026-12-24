//! media-codec-opus: safe binding to the pinned libopus 1.6.1 with the neural
//! features (DRED, Deep PLC, OSCE) compiled in.
//!
//! Format contract (ARCHITECTURE.md §4): 48 kHz, mono, float32 PCM, 20 ms
//! frames ([`FRAME_SAMPLES`] = 960 samples), `OPUS_APPLICATION_VOIP`.
//!
//! * [`Encoder`] — fixed-bitrate VOIP encoder with DTX and DRED controls.
//! * [`Decoder`] — decode, packet-loss concealment, independent runtime flags
//!   for Deep PLC and OSCE (see [`DecoderFeatures`]).
//! * [`DredDecoder`] — parses the DRED extension of a later packet and lets a
//!   [`Decoder`] reconstruct lost frames from it (jitter-buffer gap filling).
//! * [`capabilities`] — what is compiled in and the exact DRED model identity.
//!
//! All types are `Send` but not `Sync`. Nothing allocates on the per-frame
//! path: callers provide the PCM and packet buffers.

mod ffi;

use std::ffi::{c_int, CStr};
use std::ptr::NonNull;
use std::sync::OnceLock;

include!(concat!(env!("OUT_DIR"), "/build_info.rs"));

/// Sample rate of all PCM crossing this API.
pub const SAMPLE_RATE_HZ: u32 = 48_000;
/// Samples per 20 ms frame at 48 kHz mono.
pub const FRAME_SAMPLES: usize = 960;
/// Frame duration.
pub const FRAME_DURATION_MS: u32 = 20;
/// A packet buffer of this size is always large enough for one 20 ms frame
/// including the DRED extension (DRED payload is capped at 1000 bytes
/// upstream and the encoder never exceeds the buffer it is given).
pub const MAX_PACKET_BYTES: usize = 1500;
/// Upper bound of [`EncoderConfig::dred_duration_frames`] (`DRED_MAX_FRAMES`
/// in `dnn/dred_config.h`: 104 × 10 ms = 1.04 s).
pub const MAX_DRED_DURATION_FRAMES: u8 = 104;
/// Maximum DRED history (in samples at 48 kHz) any packet can carry.
pub const MAX_DRED_SAMPLES: u32 = MAX_DRED_DURATION_FRAMES as u32 * 480;
/// Extra history [`DredDecoder::parse`] requests from libopus beyond the
/// caller's lookback: one 40 ms DRED latent, which absorbs the latent's
/// `dred_offset` overlap with the packet's own audio.
pub const DRED_PARSE_SLACK_SAMPLES: u32 = 1920;
/// DRED bitstream/model profile identifier advertised in capabilities. Sender
/// and receiver must match exactly (see also [`Capabilities::dred_model_sha256`]).
pub const DRED_PROFILE: &str = "opus-1.6.1-dred";

/// Errors returned by this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// libopus returned a negative error code.
    #[error("libopus error {code} ({})", opus_error_name(*.code))]
    Opus {
        /// Raw libopus error code (`OPUS_BAD_ARG`, `OPUS_INVALID_PACKET`, ...).
        code: i32,
    },
    /// An argument was rejected before reaching libopus.
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    /// No usable DRED data for the requested reconstruction.
    #[error("DRED data not available for the requested offset")]
    DredUnavailable,
}

impl Error {
    /// True if libopus rejected the packet as malformed.
    pub fn is_invalid_packet(&self) -> bool {
        matches!(self, Error::Opus { code } if *code == ffi::OPUS_INVALID_PACKET)
    }
}

/// Result alias.
pub type Result<T> = std::result::Result<T, Error>;

fn opus_error_name(code: i32) -> &'static str {
    match code {
        ffi::OPUS_OK => "OPUS_OK",
        ffi::OPUS_BAD_ARG => "OPUS_BAD_ARG",
        ffi::OPUS_BUFFER_TOO_SMALL => "OPUS_BUFFER_TOO_SMALL",
        ffi::OPUS_INTERNAL_ERROR => "OPUS_INTERNAL_ERROR",
        ffi::OPUS_INVALID_PACKET => "OPUS_INVALID_PACKET",
        ffi::OPUS_UNIMPLEMENTED => "OPUS_UNIMPLEMENTED",
        ffi::OPUS_INVALID_STATE => "OPUS_INVALID_STATE",
        ffi::OPUS_ALLOC_FAIL => "OPUS_ALLOC_FAIL",
        _ => "unknown",
    }
}

/// libopus' own message for an error code (`opus_strerror`).
pub fn opus_strerror(code: i32) -> &'static str {
    // SAFETY: opus_strerror returns a pointer to a static NUL-terminated string
    // for every input value.
    unsafe { CStr::from_ptr(ffi::opus_strerror(code)) }
        .to_str()
        .unwrap_or("unknown")
}

fn check(ret: c_int) -> Result<c_int> {
    if ret < 0 {
        Err(Error::Opus { code: ret })
    } else {
        Ok(ret)
    }
}

/// Whether an Opus packet carries in-band FEC (LBRR) for the frame before it
/// (`opus_packet_has_lbrr`, libopus 1.5+). False for malformed packets.
pub fn packet_has_lbrr(packet: &[u8]) -> bool {
    // SAFETY: packet holds packet.len() bytes.
    !packet.is_empty()
        && unsafe {
            ffi::opus_packet_has_lbrr(packet.as_ptr(), packet.len().min(i32::MAX as usize) as i32)
        } > 0
}

/// True if `packet` is an Opus DTX / silence packet (at most 2 bytes: TOC and
/// no or trivial payload). The encoder emits these during DTX instead of real
/// frames; the receiver should treat the interval as silence (comfort noise),
/// not as loss, and must not equate DTX with privacy mute.
pub fn is_dtx_packet(packet: &[u8]) -> bool {
    packet.len() <= 2
}

// ---------------------------------------------------------------------------
// Encoder
// ---------------------------------------------------------------------------

/// Encoder settings. All values are fixed per call profile; nothing adapts to
/// network conditions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncoderConfig {
    /// Target bitrate in bits/s (VBR, constrained). Valid 6000..=510000.
    pub bitrate_bps: i32,
    /// Encoder complexity 0..=10.
    pub complexity: u8,
    /// Enable DTX (silence frames become ≤2-byte packets).
    pub dtx: bool,
    /// DRED history to embed in every packet, in **10 ms units**
    /// (`OPUS_SET_DRED_DURATION`; upstream `opus_demo -dred <frames>` uses the
    /// same unit). 0 disables DRED. Max [`MAX_DRED_DURATION_FRAMES`].
    ///
    /// libopus 1.6.1 sizes DRED from the bitrate and
    /// [`expected_loss_pct`](Self::expected_loss_pct), not only from this
    /// duration (measured on speech, `examples/dred_sweep.rs`):
    /// * 0 % expected loss: no DRED is emitted at all.
    /// * ≤16 kbps: no DRED at any loss percentage.
    /// * 24 kbps: coverage is budget-limited to ~55 ms (10 % loss) /
    ///   ~135 ms (20 %) median per packet whatever the duration (≥50).
    ///   The packet grows by ~3–5 B (61 → 64–66 B/packet, i.e. DRED is
    ///   partly additive to the configured bitrate); at exactly 5 % loss the
    ///   stream jumps to ~84 B/packet (~34 kbps) for only ~15 ms of DRED.
    /// * Longer coverage needs more bitrate (48 kbps/20 %: ~455 ms;
    ///   64 kbps/40 %/100: ~700 ms).
    ///
    /// Measure the on-wire rate of every DRED profile; do not assume the
    /// configured bitrate.
    pub dred_duration_frames: u8,
    /// Expected packet loss in percent (`OPUS_SET_PACKET_LOSS_PERC`), 0..=100.
    pub expected_loss_pct: u8,
}

impl Default for EncoderConfig {
    fn default() -> Self {
        Self {
            bitrate_bps: 32_000,
            complexity: 9,
            dtx: true,
            dred_duration_frames: 0,
            expected_loss_pct: 0,
        }
    }
}

/// Mono 48 kHz `OPUS_APPLICATION_VOIP` encoder producing 20 ms packets.
///
/// Created with `OPUS_SET_SIGNAL(OPUS_SIGNAL_VOICE)` and VBR (upstream
/// default); in-band LBRR FEC is off unless [`Encoder::set_inband_fec`] turns it on
/// (the full engine uses DRED; the lite host uses LBRR, which every decoder reads).
pub struct Encoder {
    st: NonNull<ffi::OpusEncoder>,
    cfg: EncoderConfig,
    inband_fec: bool,
}

// SAFETY: OpusEncoder is a self-contained heap object with no thread affinity
// and no shared global mutable state; it is only accessed through &mut self
// (or read-only CTLs through &self, which never run concurrently because the
// type is !Sync).
unsafe impl Send for Encoder {}

impl Encoder {
    /// Creates an encoder. Allocates; do this off the real-time path.
    pub fn new(cfg: EncoderConfig) -> Result<Self> {
        validate_encoder_config(&cfg)?;
        let mut err: c_int = 0;
        // SAFETY: valid Fs/channels/application; err is a valid out pointer.
        let ptr = unsafe {
            ffi::opus_encoder_create(
                SAMPLE_RATE_HZ as i32,
                1,
                ffi::OPUS_APPLICATION_VOIP,
                &mut err,
            )
        };
        check(err)?;
        let st = NonNull::new(ptr).ok_or(Error::Opus {
            code: ffi::OPUS_ALLOC_FAIL,
        })?;
        let mut enc = Encoder {
            st,
            cfg,
            inband_fec: false,
        };
        enc.apply_config()?;
        Ok(enc)
    }

    fn apply_config(&mut self) -> Result<()> {
        let c = self.cfg;
        self.ctl_set(ffi::OPUS_SET_SIGNAL_REQUEST, ffi::OPUS_SIGNAL_VOICE)?;
        self.ctl_set(
            ffi::OPUS_SET_EXPERT_FRAME_DURATION_REQUEST,
            ffi::OPUS_FRAMESIZE_20_MS,
        )?;
        self.ctl_set(ffi::OPUS_SET_VBR_REQUEST, 1)?;
        self.ctl_set(ffi::OPUS_SET_INBAND_FEC_REQUEST, self.inband_fec as i32)?;
        self.ctl_set(ffi::OPUS_SET_BITRATE_REQUEST, c.bitrate_bps)?;
        self.ctl_set(ffi::OPUS_SET_COMPLEXITY_REQUEST, c.complexity as i32)?;
        self.ctl_set(ffi::OPUS_SET_DTX_REQUEST, c.dtx as i32)?;
        self.ctl_set(
            ffi::OPUS_SET_PACKET_LOSS_PERC_REQUEST,
            c.expected_loss_pct as i32,
        )?;
        // Without `neural` libopus has no DRED ctl; 0 (off) is then a no-op.
        if BUILD_NEURAL || c.dred_duration_frames != 0 {
            self.ctl_set(
                ffi::OPUS_SET_DRED_DURATION_REQUEST,
                c.dred_duration_frames as i32,
            )?;
        }
        Ok(())
    }

    fn ctl_set(&mut self, request: c_int, value: i32) -> Result<()> {
        // SAFETY: every SET request used here takes exactly one opus_int32.
        check(unsafe { ffi::opus_encoder_ctl(self.st.as_ptr(), request, value as c_int) })
            .map(|_| ())
    }

    fn ctl_get(&self, request: c_int) -> Result<i32> {
        let mut v: c_int = 0;
        // SAFETY: every GET request used here takes exactly one opus_int32*;
        // GET requests only read encoder state.
        check(unsafe { ffi::opus_encoder_ctl(self.st.as_ptr(), request, &mut v as *mut c_int) })?;
        Ok(v)
    }

    /// Encodes one 20 ms frame (`pcm.len() == 960`, nominal range ±1.0) into
    /// `out`, returning the packet length. A length ≤ 2 is a DTX packet
    /// ([`is_dtx_packet`]). `out` should be at least [`MAX_PACKET_BYTES`] or
    /// the transport's payload limit; the encoder never writes more than
    /// `out.len()` bytes and shrinks DRED to fit.
    pub fn encode(&mut self, pcm: &[f32], out: &mut [u8]) -> Result<usize> {
        if pcm.len() != FRAME_SAMPLES {
            return Err(Error::InvalidArgument(
                "pcm must contain exactly 960 samples (20 ms)",
            ));
        }
        if out.len() < 2 {
            return Err(Error::InvalidArgument("output buffer too small"));
        }
        let max = out.len().min(i32::MAX as usize) as i32;
        // SAFETY: pcm holds frame_size*channels floats, out holds max bytes.
        let n = unsafe {
            ffi::opus_encode_float(
                self.st.as_ptr(),
                pcm.as_ptr(),
                FRAME_SAMPLES as c_int,
                out.as_mut_ptr(),
                max,
            )
        };
        Ok(check(n)? as usize)
    }

    /// Sets the target bitrate (6000..=510000 bit/s).
    pub fn set_bitrate(&mut self, bitrate_bps: i32) -> Result<()> {
        if !(6_000..=510_000).contains(&bitrate_bps) {
            return Err(Error::InvalidArgument("bitrate out of range"));
        }
        self.ctl_set(ffi::OPUS_SET_BITRATE_REQUEST, bitrate_bps)?;
        self.cfg.bitrate_bps = bitrate_bps;
        Ok(())
    }

    /// Sets encoder complexity (0..=10).
    pub fn set_complexity(&mut self, complexity: u8) -> Result<()> {
        if complexity > 10 {
            return Err(Error::InvalidArgument("complexity must be 0..=10"));
        }
        self.ctl_set(ffi::OPUS_SET_COMPLEXITY_REQUEST, complexity as i32)?;
        self.cfg.complexity = complexity;
        Ok(())
    }

    /// Enables or disables DTX.
    pub fn set_dtx(&mut self, dtx: bool) -> Result<()> {
        self.ctl_set(ffi::OPUS_SET_DTX_REQUEST, dtx as i32)?;
        self.cfg.dtx = dtx;
        Ok(())
    }

    /// Sets the DRED duration in 10 ms units (0 disables, max 104).
    pub fn set_dred_duration(&mut self, frames_10ms: u8) -> Result<()> {
        if frames_10ms > MAX_DRED_DURATION_FRAMES {
            return Err(Error::InvalidArgument(
                "DRED duration must be 0..=104 (10 ms units)",
            ));
        }
        self.ctl_set(ffi::OPUS_SET_DRED_DURATION_REQUEST, frames_10ms as i32)?;
        self.cfg.dred_duration_frames = frames_10ms;
        Ok(())
    }

    /// In-band FEC (LBRR, `OPUS_SET_INBAND_FEC` 1): each packet also carries the previous
    /// frame at a lower bitrate, sized by the expected loss
    /// ([`set_packet_loss_perc`](Self::set_packet_loss_perc); none at 0 %). Only SILK
    /// and hybrid packets carry it, so at low bitrates libopus may switch to SILK.
    pub fn set_inband_fec(&mut self, on: bool) -> Result<()> {
        self.ctl_set(ffi::OPUS_SET_INBAND_FEC_REQUEST, on as i32)?;
        self.inband_fec = on;
        Ok(())
    }

    /// Sets the expected packet-loss percentage (0..=100).
    pub fn set_packet_loss_perc(&mut self, pct: u8) -> Result<()> {
        if pct > 100 {
            return Err(Error::InvalidArgument("packet loss must be 0..=100"));
        }
        self.ctl_set(ffi::OPUS_SET_PACKET_LOSS_PERC_REQUEST, pct as i32)?;
        self.cfg.expected_loss_pct = pct;
        Ok(())
    }

    /// Resets the encoder (`OPUS_RESET_STATE`) and re-applies the current
    /// configuration.
    ///
    /// **E2EE requirement:** call this at every membership/key change before
    /// encoding the first frame under the new key. It clears the DRED encoder
    /// history (`dred_encoder_reset`), so packets encrypted under the new key
    /// never carry redundancy describing audio captured before the change
    /// ("no pre-join DRED leakage"). It also clears SILK/CELT prediction
    /// state, so the next packet is coded without reference to earlier audio.
    ///
    /// libopus 1.6.1 detail: `OPUS_RESET_STATE` also zeroes the encoder's
    /// `dred_duration` field (it lies inside the reset region of
    /// `OpusEncoder`), which would silently disable DRED; this method
    /// therefore re-applies every setting after the reset.
    pub fn reset(&mut self) -> Result<()> {
        // SAFETY: OPUS_RESET_STATE takes no argument.
        check(unsafe { ffi::opus_encoder_ctl(self.st.as_ptr(), ffi::OPUS_RESET_STATE) })?;
        self.apply_config()
    }

    /// Encoder lookahead (algorithmic delay) in samples at 48 kHz
    /// (`OPUS_GET_LOOKAHEAD`). Decoded audio lags input by this amount.
    pub fn lookahead_samples(&self) -> Result<u32> {
        Ok(self.ctl_get(ffi::OPUS_GET_LOOKAHEAD_REQUEST)? as u32)
    }

    /// True if the encoder is currently in DTX (`OPUS_GET_IN_DTX`).
    pub fn in_dtx(&self) -> Result<bool> {
        Ok(self.ctl_get(ffi::OPUS_GET_IN_DTX_REQUEST)? != 0)
    }

    /// DRED duration as libopus currently has it (10 ms units).
    pub fn dred_duration(&self) -> Result<u8> {
        Ok(self.ctl_get(ffi::OPUS_GET_DRED_DURATION_REQUEST)? as u8)
    }

    /// Bitrate as libopus currently has it.
    pub fn bitrate(&self) -> Result<i32> {
        self.ctl_get(ffi::OPUS_GET_BITRATE_REQUEST)
    }

    /// DTX flag as libopus currently has it.
    pub fn dtx(&self) -> Result<bool> {
        Ok(self.ctl_get(ffi::OPUS_GET_DTX_REQUEST)? != 0)
    }

    /// Packet-loss percentage as libopus currently has it.
    pub fn packet_loss_perc(&self) -> Result<u8> {
        Ok(self.ctl_get(ffi::OPUS_GET_PACKET_LOSS_PERC_REQUEST)? as u8)
    }

    /// Current configuration (as last applied through this wrapper).
    pub fn config(&self) -> &EncoderConfig {
        &self.cfg
    }
}

impl Drop for Encoder {
    fn drop(&mut self) {
        // SAFETY: created by opus_encoder_create, destroyed exactly once.
        unsafe { ffi::opus_encoder_destroy(self.st.as_ptr()) }
    }
}

fn validate_encoder_config(c: &EncoderConfig) -> Result<()> {
    if !(6_000..=510_000).contains(&c.bitrate_bps) {
        return Err(Error::InvalidArgument("bitrate out of range"));
    }
    if c.complexity > 10 {
        return Err(Error::InvalidArgument("complexity must be 0..=10"));
    }
    if c.dred_duration_frames > MAX_DRED_DURATION_FRAMES {
        return Err(Error::InvalidArgument(
            "DRED duration must be 0..=104 (10 ms units)",
        ));
    }
    if c.expected_loss_pct > 100 {
        return Err(Error::InvalidArgument("packet loss must be 0..=100"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Decoder
// ---------------------------------------------------------------------------

/// OSCE (Opus Speech Coding Enhancement) model selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsceMode {
    /// No enhancement (plain SILK output).
    Off,
    /// LACE (lighter model; decoder complexity 6).
    Lace,
    /// NoLACE (heavier model; decoder complexity ≥ 7).
    NoLace,
}

/// Local decoder-side neural features. These are receiver choices only; they
/// never change the bitstream and degrade to ordinary Opus decoding when off.
///
/// How libopus 1.6.1 gates them (verified in `src/opus_decoder.c`,
/// `silk/dec_API.c`, `silk/PLC.c`, `celt/celt_decoder.c`): there is a single
/// knob, decoder `OPUS_SET_COMPLEXITY`, read on every decode call:
/// ≥5 enables Deep PLC for concealment, ≥6 LACE, ≥7 NoLACE. To make Deep PLC
/// and OSCE independent this wrapper sets the complexity per call: decode
/// calls use the OSCE level (or 5/0), conceal calls use ≥5 only when Deep PLC
/// is on and 4 otherwise. This is exact because OSCE only runs on decoded
/// (not concealed) SILK frames and libopus resets OSCE state on every lost
/// frame anyway (`silk/decode_frame.c`), and Deep PLC's history update
/// (`lpcnet_plc_update`) runs on every good frame regardless of complexity.
///
/// All three features only act on SILK content at a 16 kHz internal rate
/// (SILK wideband or hybrid). On the speech fixtures at 24 kbps VOIP mono
/// libopus emitted only hybrid SWB/FB 20 ms packets (TOC configs 13 and 15),
/// so they apply; at very low bitrates (NB/MB) or in
/// CELT-only mode they do nothing. DRED reconstruction works at any
/// decoder complexity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecoderFeatures {
    /// Neural packet-loss concealment (FARGAN-based Deep PLC).
    pub deep_plc: bool,
    /// Speech enhancement of decoded SILK frames.
    pub osce: OsceMode,
    /// OSCE blind bandwidth extension of SILK-only wideband to fullband
    /// (`OPUS_SET_OSCE_BWE`, compiled via `ENABLE_OSCE_BWE`). Only active for
    /// SILK-only WB packets (not hybrid), at decoder complexity ≥ 4.
    pub osce_bwe: bool,
}

impl Default for DecoderFeatures {
    fn default() -> Self {
        Self {
            deep_plc: true,
            osce: OsceMode::Lace,
            osce_bwe: false,
        }
    }
}

impl DecoderFeatures {
    /// Everything off: plain libopus decoding and classic PLC.
    pub const NONE: DecoderFeatures = DecoderFeatures {
        deep_plc: false,
        osce: OsceMode::Off,
        osce_bwe: false,
    };

    fn decode_complexity(&self) -> i32 {
        match self.osce {
            OsceMode::NoLace => 7,
            OsceMode::Lace => 6,
            OsceMode::Off => {
                if self.deep_plc {
                    5
                } else if self.osce_bwe {
                    4
                } else {
                    0
                }
            }
        }
    }

    fn conceal_complexity(&self) -> i32 {
        if self.deep_plc {
            self.decode_complexity().max(5)
        } else {
            Decoder::CLASSIC_PLC_COMPLEXITY
        }
    }
}

/// Mono 48 kHz Opus decoder.
pub struct Decoder {
    st: NonNull<ffi::OpusDecoder>,
    features: DecoderFeatures,
    complexity: i32,
}

// SAFETY: see `Encoder`.
unsafe impl Send for Decoder {}

impl Decoder {
    /// Highest decoder complexity without Deep PLC (4 keeps OSCE BWE legal).
    const CLASSIC_PLC_COMPLEXITY: i32 = 4;

    /// Creates a decoder. Allocates; do this off the real-time path.
    pub fn new(features: DecoderFeatures) -> Result<Self> {
        let mut err: c_int = 0;
        // SAFETY: valid Fs/channels; err is a valid out pointer.
        let ptr = unsafe { ffi::opus_decoder_create(SAMPLE_RATE_HZ as i32, 1, &mut err) };
        check(err)?;
        let st = NonNull::new(ptr).ok_or(Error::Opus {
            code: ffi::OPUS_ALLOC_FAIL,
        })?;
        let mut dec = Decoder {
            st,
            features,
            complexity: -1,
        };
        dec.apply_features()?;
        Ok(dec)
    }

    fn apply_features(&mut self) -> Result<()> {
        // Without `neural` libopus has no OSCE BWE ctl; off is then a no-op.
        if BUILD_NEURAL || self.features.osce_bwe {
            self.ctl_set(
                ffi::OPUS_SET_OSCE_BWE_REQUEST,
                self.features.osce_bwe as i32,
            )?;
        }
        self.complexity = -1;
        self.set_complexity(self.features.decode_complexity())
    }

    fn ctl_set(&mut self, request: c_int, value: i32) -> Result<()> {
        // SAFETY: every SET request used here takes exactly one opus_int32.
        check(unsafe { ffi::opus_decoder_ctl(self.st.as_ptr(), request, value as c_int) })
            .map(|_| ())
    }

    fn ctl_get(&self, request: c_int) -> Result<i32> {
        let mut v: c_int = 0;
        // SAFETY: every GET request used here takes exactly one opus_int32*.
        check(unsafe { ffi::opus_decoder_ctl(self.st.as_ptr(), request, &mut v as *mut c_int) })?;
        Ok(v)
    }

    #[inline]
    fn set_complexity(&mut self, c: i32) -> Result<()> {
        if self.complexity != c {
            self.ctl_set(ffi::OPUS_SET_COMPLEXITY_REQUEST, c)?;
            self.complexity = c;
        }
        Ok(())
    }

    /// Changes the local neural features at run time (e.g. CPU policy).
    pub fn set_features(&mut self, features: DecoderFeatures) -> Result<()> {
        self.features = features;
        self.apply_features()
    }

    /// Current local features.
    pub fn features(&self) -> DecoderFeatures {
        self.features
    }

    /// Decodes one packet into `out` (capacity in samples; 960 for a 20 ms
    /// packet, up to 5760 for 120 ms). Returns samples written. A 1-byte DTX
    /// packet yields libopus' classic concealment/comfort-noise output; Deep
    /// PLC is deliberately not used for DTX frames (CPU). An empty packet is
    /// rejected; use [`conceal`](Self::conceal).
    pub fn decode(&mut self, packet: &[u8], out: &mut [f32]) -> Result<usize> {
        if packet.is_empty() {
            return Err(Error::InvalidArgument(
                "empty packet; use conceal() for a missing frame",
            ));
        }
        if out.is_empty() {
            return Err(Error::InvalidArgument("output buffer empty"));
        }
        // libopus treats len <= 1 (DTX) internally as a lost frame. Decode
        // DTX with classic concealment/CNG: otherwise Deep PLC would run the
        // neural concealer on every DTX frame (measured 6.5x decoder CPU on a
        // mostly silent stream) for background noise the encoder already
        // judged inactive.
        let c = if packet.len() <= 1 {
            Self::CLASSIC_PLC_COMPLEXITY
        } else {
            self.features.decode_complexity()
        };
        self.set_complexity(c)?;
        let len = packet.len().min(i32::MAX as usize) as i32;
        let cap = out.len().min(i32::MAX as usize) as c_int;
        // SAFETY: packet holds len bytes; out holds cap floats (mono).
        let n = unsafe {
            ffi::opus_decode_float(
                self.st.as_ptr(),
                packet.as_ptr(),
                len,
                out.as_mut_ptr(),
                cap,
                0,
            )
        };
        Ok(check(n)? as usize)
    }

    /// Conceals one missing frame of `out.len()` samples (must be a multiple
    /// of 2.5 ms = 120 samples; normally 960). Uses Deep PLC when enabled in
    /// [`DecoderFeatures`], classic PLC otherwise.
    pub fn conceal(&mut self, out: &mut [f32]) -> Result<usize> {
        if out.is_empty() || out.len() % 120 != 0 || out.len() > 5760 {
            return Err(Error::InvalidArgument(
                "conceal length must be a non-zero multiple of 120 samples, ≤ 5760",
            ));
        }
        self.set_complexity(self.features.conceal_complexity())?;
        // SAFETY: NULL data requests PLC; out holds out.len() floats.
        let n = unsafe {
            ffi::opus_decode_float(
                self.st.as_ptr(),
                std::ptr::null(),
                0,
                out.as_mut_ptr(),
                out.len() as c_int,
                0,
            )
        };
        Ok(check(n)? as usize)
    }

    /// Rebuilds the frame lost just before `next` from the in-band FEC (LBRR) that
    /// `next` carries (`opus_decode_float` with `decode_fec` = 1). Returns
    /// [`Error::InvalidArgument`] if `next` carries none ([`packet_has_lbrr`]): libopus
    /// would silently conceal instead. Decode `next` itself normally afterwards.
    pub fn decode_fec(&mut self, next: &[u8], out: &mut [f32]) -> Result<usize> {
        if !packet_has_lbrr(next) {
            return Err(Error::InvalidArgument("packet carries no in-band FEC"));
        }
        if out.is_empty() || out.len() % 120 != 0 || out.len() > 5760 {
            return Err(Error::InvalidArgument(
                "frame length must be a non-zero multiple of 120 samples, ≤ 5760",
            ));
        }
        self.set_complexity(self.features.decode_complexity())?;
        // SAFETY: next holds next.len() bytes; out holds out.len() floats (mono).
        let n = unsafe {
            ffi::opus_decode_float(
                self.st.as_ptr(),
                next.as_ptr(),
                next.len().min(i32::MAX as usize) as i32,
                out.as_mut_ptr(),
                out.len() as c_int,
                1,
            )
        };
        Ok(check(n)? as usize)
    }

    /// Reconstructs a lost frame from DRED data previously parsed by `dred`
    /// from a packet that arrived *after* the gap.
    ///
    /// `offset_samples` is the distance (48 kHz samples) from the start of the
    /// lost frame back from the start of the packet the DRED came from: for
    /// the frame immediately preceding that packet use 960, for two frames
    /// before 1920, etc. Gap frames must be reconstructed oldest first
    /// (largest offset first), then the received packet decoded normally;
    /// this mirrors `opus_demo`. `out.len()` is the frame length (960).
    ///
    /// Returns [`Error::DredUnavailable`] if `dred` holds no parsed DRED or
    /// the offset lies outside [`DredInfo`]'s coverage.
    pub fn decode_dred(
        &mut self,
        dred: &DredDecoder,
        offset_samples: u32,
        out: &mut [f32],
    ) -> Result<usize> {
        if out.is_empty() || out.len() % 120 != 0 || out.len() > 5760 {
            return Err(Error::InvalidArgument(
                "frame length must be a non-zero multiple of 120 samples, ≤ 5760",
            ));
        }
        let info = dred.info.ok_or(Error::DredUnavailable)?;
        if !info.covers(offset_samples, out.len() as u32) {
            return Err(Error::DredUnavailable);
        }
        // The concealment path runs; keep the user's Deep PLC choice for any
        // part of the frame DRED does not cover.
        self.set_complexity(self.features.conceal_complexity())?;
        // SAFETY: dred.dred was fully parsed+processed (info is Some only
        // after a successful opus_dred_parse with defer_processing=0 that
        // returned > 0); out holds out.len() floats.
        let n = unsafe {
            ffi::opus_decoder_dred_decode_float(
                self.st.as_ptr(),
                dred.dred.as_ptr(),
                offset_samples as i32,
                out.as_mut_ptr(),
                out.len() as i32,
            )
        };
        Ok(check(n)? as usize)
    }

    /// Resets decoder state (`OPUS_RESET_STATE`), e.g. on stream/SSRC change.
    /// Feature settings are kept (re-applied).
    pub fn reset(&mut self) -> Result<()> {
        // SAFETY: OPUS_RESET_STATE takes no argument.
        check(unsafe { ffi::opus_decoder_ctl(self.st.as_ptr(), ffi::OPUS_RESET_STATE) })?;
        self.apply_features()
    }

    /// Duration in samples of the last decoded/concealed packet.
    pub fn last_packet_duration(&self) -> Result<u32> {
        Ok(self.ctl_get(ffi::OPUS_GET_LAST_PACKET_DURATION_REQUEST)? as u32)
    }

    /// Decoder complexity currently set in libopus (diagnostics).
    pub fn current_complexity(&self) -> Result<i32> {
        self.ctl_get(ffi::OPUS_GET_COMPLEXITY_REQUEST)
    }

    /// OSCE BWE flag currently set in libopus (diagnostics).
    pub fn osce_bwe_enabled(&self) -> Result<bool> {
        Ok(self.ctl_get(ffi::OPUS_GET_OSCE_BWE_REQUEST)? != 0)
    }
}

impl Drop for Decoder {
    fn drop(&mut self) {
        // SAFETY: created by opus_decoder_create, destroyed exactly once.
        unsafe { ffi::opus_decoder_destroy(self.st.as_ptr()) }
    }
}

// ---------------------------------------------------------------------------
// DRED
// ---------------------------------------------------------------------------

/// DRED coverage of the last parsed packet, in 48 kHz samples measured
/// backwards from the start of that packet's audio.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DredInfo {
    /// How far back DRED reaches (`opus_dred_parse` return value), capped by
    /// the `max_lookback_samples` passed to [`DredDecoder::parse`]. 0 = none.
    pub available_samples: u32,
    /// Most recent span without encoded DRED (silence/not yet encoded),
    /// `dred_end` from `opus_dred_parse`. Audio in `[end, available)`
    /// before the packet is covered.
    pub end_samples: u32,
}

impl DredInfo {
    /// True if a frame of `frame_samples` starting `offset_samples` before
    /// the packet can be reconstructed from this DRED: it must start within
    /// the covered history and end no later than the packet start (a tail
    /// inside the uncovered `end_samples` span is silence by definition).
    pub fn covers(&self, offset_samples: u32, frame_samples: u32) -> bool {
        self.available_samples > 0
            && offset_samples <= self.available_samples
            && offset_samples >= frame_samples
            && offset_samples > self.end_samples
    }

    /// Number of whole frames of `frame_samples` immediately before the packet
    /// that are covered.
    pub fn covered_frames(&self, frame_samples: u32) -> u32 {
        if frame_samples == 0 {
            return 0;
        }
        self.available_samples / frame_samples
    }
}

/// DRED parser: owns the DRED RDOVAE decoder model state and one parsed DRED
/// buffer. Typical jitter-buffer use: on a gap of `k` frames, when the next
/// packet `p` arrives, `parse(p, k*960)`, then for i in (1..=k).rev() call
/// [`Decoder::decode_dred`] with offset `i*960`, then decode `p` normally.
pub struct DredDecoder {
    dec: NonNull<ffi::OpusDREDDecoder>,
    dred: NonNull<ffi::OpusDRED>,
    info: Option<DredInfo>,
}

// SAFETY: see `Encoder`; both objects are plain heap state.
unsafe impl Send for DredDecoder {}

impl DredDecoder {
    /// Allocates the DRED decoder and state. Allocates; do this off the
    /// real-time path.
    pub fn new() -> Result<Self> {
        let mut err: c_int = 0;
        // SAFETY: err is a valid out pointer.
        let dec = unsafe { ffi::opus_dred_decoder_create(&mut err) };
        check(err)?;
        let dec = NonNull::new(dec).ok_or(Error::Opus {
            code: ffi::OPUS_ALLOC_FAIL,
        })?;
        let mut err: c_int = 0;
        // SAFETY: err is a valid out pointer.
        let dred = unsafe { ffi::opus_dred_alloc(&mut err) };
        let dred = match NonNull::new(dred) {
            Some(d) if err >= 0 => d,
            _ => {
                // SAFETY: dec was created above and is destroyed once.
                unsafe { ffi::opus_dred_decoder_destroy(dec.as_ptr()) };
                return Err(Error::Opus {
                    code: if err < 0 { err } else { ffi::OPUS_ALLOC_FAIL },
                });
            }
        };
        // opus_dred_alloc does not initialise the state; zero it so a stray
        // use can never see process_stage == 2 with garbage features.
        // SAFETY: the allocation is opus_dred_get_size() bytes.
        unsafe {
            let size = ffi::opus_dred_get_size().max(0) as usize;
            std::ptr::write_bytes(dred.as_ptr() as *mut u8, 0, size);
        }
        Ok(DredDecoder {
            dec,
            dred,
            info: None,
        })
    }

    /// Parses (and fully decodes) the DRED extension of `packet`, decoding
    /// enough history to cover `max_lookback_samples` (48 kHz) before the
    /// packet if the packet carries that much. Returns the coverage;
    /// `available_samples == 0` means the packet has no DRED. Malformed
    /// packets return an error and clear the state.
    ///
    /// libopus semantics (verified in `src/opus_decoder.c`): the newest DRED
    /// latent overlaps the packet's own audio by `dred_offset` (typically
    /// 25 ms) and latents cover 40 ms each, so asking libopus for exactly the
    /// gap (as `opus_demo` does) leaves the oldest lost frame partly
    /// uncovered (e.g. 960 requested → 720 covered). This method therefore
    /// asks libopus for [`DRED_PARSE_SLACK_SAMPLES`] more than requested;
    /// `available_samples` can thus exceed `max_lookback_samples`.
    ///
    /// CPU: runs the RDOVAE decoder for the requested history; request only
    /// what the gap needs (`gap_frames * 960`).
    pub fn parse(&mut self, packet: &[u8], max_lookback_samples: u32) -> Result<DredInfo> {
        self.info = None;
        if packet.is_empty() {
            return Err(Error::InvalidArgument("empty packet"));
        }
        let max = max_lookback_samples
            .saturating_add(DRED_PARSE_SLACK_SAMPLES)
            .min(MAX_DRED_SAMPLES) as i32;
        let mut end: c_int = 0;
        // SAFETY: dec/dred are valid; packet holds len bytes; end is a valid
        // out pointer; defer_processing = 0 (fully processed on return).
        let ret = unsafe {
            ffi::opus_dred_parse(
                self.dec.as_ptr(),
                self.dred.as_ptr(),
                packet.as_ptr(),
                packet.len().min(i32::MAX as usize) as i32,
                max,
                SAMPLE_RATE_HZ as i32,
                &mut end,
                0,
            )
        };
        let available = check(ret)? as u32;
        let info = DredInfo {
            available_samples: available,
            end_samples: end.max(0) as u32,
        };
        if available > 0 {
            self.info = Some(info);
        }
        Ok(info)
    }

    /// Coverage of the last successful parse, if it contained DRED.
    pub fn info(&self) -> Option<DredInfo> {
        self.info
    }

    /// Forgets the parsed DRED (e.g. after the gap has been filled).
    pub fn clear(&mut self) {
        self.info = None;
    }
}

impl Drop for DredDecoder {
    fn drop(&mut self) {
        // SAFETY: both created in new(), freed exactly once.
        unsafe {
            ffi::opus_dred_free(self.dred.as_ptr());
            ffi::opus_dred_decoder_destroy(self.dec.as_ptr());
        }
    }
}

// ---------------------------------------------------------------------------
// Capabilities
// ---------------------------------------------------------------------------

/// What this build supports. Feed into the capability response
/// (ARCHITECTURE.md §5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities {
    /// `opus_get_version_string()`, e.g. `"libopus 1.6.1"`.
    pub libopus_version: &'static str,
    /// [`DRED_PROFILE`].
    pub dred_profile: &'static str,
    /// SHA-256 (hex) over the DRED model data and bitstream constants
    /// (`dnn/dred_rdovae_{enc,dec,stats}_data.{c,h}`,
    /// `dnn/dred_rdovae_constants.h`, `dnn/dred_config.h`), computed at
    /// build time. Two builds interoperate for DRED iff profile and hash match.
    pub dred_model_sha256: &'static str,
    /// SHA-256 (hex) over all compiled neural model data (DRED, PLC, FARGAN,
    /// PitchDNN, LACE, NoLACE, BBWENet). Informational.
    pub all_models_sha256: &'static str,
    /// `DRED_EXPERIMENTAL_VERSION` carried in the DRED extension header.
    pub dred_experimental_version: u32,
    /// DRED encoder/decoder compiled in (verified at run time).
    pub dred: bool,
    /// Deep PLC compiled in.
    pub deep_plc: bool,
    /// OSCE (LACE/NoLACE) compiled in.
    pub osce: bool,
    /// OSCE blind bandwidth extension compiled in (verified at run time).
    pub osce_bwe: bool,
    /// NEON intrinsics compiled in.
    pub neon: bool,
    /// Max DRED duration in 10 ms units.
    pub max_dred_duration_frames: u8,
}

/// Returns the build's capabilities (computed once; the first call allocates
/// a probe decoder).
pub fn capabilities() -> &'static Capabilities {
    static CAPS: OnceLock<Capabilities> = OnceLock::new();
    CAPS.get_or_init(|| {
        // SAFETY: returns a static NUL-terminated string.
        let version = unsafe { CStr::from_ptr(ffi::opus_get_version_string()) }
            .to_str()
            .unwrap_or("libopus ?");
        // SAFETY: plain query.
        let dred = unsafe { ffi::opus_dred_get_size() } > 0;
        let osce_bwe = Decoder::new(DecoderFeatures::NONE)
            .map(|d| d.osce_bwe_enabled().is_ok())
            .unwrap_or(false);
        Capabilities {
            libopus_version: version,
            dred_profile: DRED_PROFILE,
            dred_model_sha256: BUILD_DRED_MODEL_SHA256,
            all_models_sha256: BUILD_ALL_MODELS_SHA256,
            dred_experimental_version: BUILD_DRED_EXPERIMENTAL_VERSION,
            dred,
            deep_plc: BUILD_NEURAL,
            osce: BUILD_NEURAL,
            osce_bwe,
            neon: BUILD_NEON,
            max_dred_duration_frames: MAX_DRED_DURATION_FRAMES,
        }
    })
}

/// Without `neural`: plain libopus encodes, decodes and conceals; the neural ctls are
/// refused only when asked to turn something on.
#[cfg(all(test, not(feature = "neural")))]
mod plain_tests {
    use super::*;

    #[test]
    fn plain_round_trip() {
        let c = capabilities();
        assert!(!c.dred && !c.deep_plc && !c.osce && !c.osce_bwe);
        let mut e = Encoder::new(EncoderConfig {
            dtx: true,
            ..Default::default()
        })
        .unwrap();
        let mut d = Decoder::new(DecoderFeatures::NONE).unwrap();
        let pcm: Vec<f32> = (0..960)
            .map(|i| 0.3 * (i as f32 * 2.0 * core::f32::consts::PI * 440.0 / 48_000.0).sin())
            .collect();
        let mut pkt = [0u8; MAX_PACKET_BYTES];
        let mut out = [0f32; 960];
        for _ in 0..10 {
            let n = e.encode(&pcm, &mut pkt).unwrap();
            assert!(n > 2);
            d.decode(&pkt[..n], &mut out).unwrap();
        }
        assert!(out.iter().map(|x| x * x).sum::<f32>() > 1.0);
        d.conceal(&mut out).unwrap();
        assert!(e.set_dred_duration(10).is_err());
        assert!(Encoder::new(EncoderConfig {
            dred_duration_frames: 10,
            ..Default::default()
        })
        .is_err());
    }
}

#[cfg(all(test, feature = "neural"))]
mod tests {
    use super::*;

    #[test]
    fn caps() {
        let c = capabilities();
        assert_eq!(c.libopus_version, "libopus 1.6.1");
        assert!(c.dred && c.deep_plc && c.osce && c.osce_bwe);
        assert_eq!(c.dred_model_sha256.len(), 64);
        assert_eq!(BUILD_OPUS_VERSION, "1.6.1");
    }

    #[test]
    fn encoder_reset_reapplies_dred() {
        let mut e = Encoder::new(EncoderConfig {
            dred_duration_frames: 50,
            expected_loss_pct: 10,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(e.dred_duration().unwrap(), 50);
        e.reset().unwrap();
        assert_eq!(e.dred_duration().unwrap(), 50);
        assert_eq!(e.bitrate().unwrap(), 24_000);
        assert!(e.dtx().unwrap());
        assert_eq!(e.packet_loss_perc().unwrap(), 10);
    }

    #[test]
    fn raw_reset_clears_dred_duration_upstream() {
        // Documents the libopus behaviour Encoder::reset works around.
        let e = Encoder::new(EncoderConfig {
            dred_duration_frames: 50,
            expected_loss_pct: 10,
            ..Default::default()
        })
        .unwrap();
        // SAFETY: test-only direct CTL.
        unsafe { ffi::opus_encoder_ctl(e.st.as_ptr(), ffi::OPUS_RESET_STATE) };
        assert_eq!(e.dred_duration().unwrap(), 0);
    }

    #[test]
    fn decoder_complexity_mapping() {
        let mut d = Decoder::new(DecoderFeatures {
            deep_plc: false,
            osce: OsceMode::NoLace,
            osce_bwe: true,
        })
        .unwrap();
        assert_eq!(d.current_complexity().unwrap(), 7);
        assert!(d.osce_bwe_enabled().unwrap());
        let mut out = [0f32; 960];
        d.conceal(&mut out).unwrap();
        assert_eq!(d.current_complexity().unwrap(), 4);
        d.reset().unwrap();
        assert_eq!(d.current_complexity().unwrap(), 7);
        assert!(d.osce_bwe_enabled().unwrap());
        d.set_features(DecoderFeatures {
            deep_plc: true,
            osce: OsceMode::Off,
            osce_bwe: false,
        })
        .unwrap();
        assert_eq!(d.current_complexity().unwrap(), 5);
        d.conceal(&mut out).unwrap();
        assert_eq!(d.current_complexity().unwrap(), 5);
    }

    #[test]
    fn bad_args() {
        let mut e = Encoder::new(EncoderConfig::default()).unwrap();
        let mut out = [0u8; MAX_PACKET_BYTES];
        assert!(matches!(
            e.encode(&[0.0; 480], &mut out),
            Err(Error::InvalidArgument(_))
        ));
        assert!(e.set_dred_duration(105).is_err());
        let mut d = Decoder::new(DecoderFeatures::default()).unwrap();
        let mut pcm = [0f32; 960];
        assert!(d.conceal(&mut pcm[..100]).is_err());
        let dd = DredDecoder::new().unwrap();
        assert_eq!(
            d.decode_dred(&dd, 960, &mut pcm),
            Err(Error::DredUnavailable)
        );
    }
}
