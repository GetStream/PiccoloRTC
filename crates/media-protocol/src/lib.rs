//! quic-audio application control, transport framing, and SFrame metadata binding
//! (docs/PROTOCOL.md §5–7, docs/WIRE.md). Media packets themselves are standard
//! RTP/RTCP (see the `media-rtp` crate).

#![no_std]
extern crate alloc;
#[cfg(any(test, feature = "json"))]
extern crate std;

#[cfg(feature = "binding")]
pub mod binding;
#[cfg(feature = "json")]
pub mod control;
pub mod framing;

pub const ALPN: &[u8] = b"quic-audio/1";
pub const MEDIA_PROFILE: &str = "qa-rtp-sframe-opus/1";
pub const QUIC_MAPPING: &str = "qa-rtp-datagram/1";
pub const TCP_MAPPING: &str = "rfc4571";
pub const E2EE_PROFILE: &str = "qa-sframe-mls/1";
/// DEV ONLY plaintext profile (no E2EE): server `-dev-plain-rooms`, rooms named
/// `plain-*` (WIRE.md §7). Never accepted by an engine with E2EE enabled.
pub const PLAIN_DEV_PROFILE: &str = "qa-plain-dev/0";
/// Maximum RTP audio packet (incl. extensions and SFrame) before transport overhead.
pub const MAX_AUDIO_RTP: usize = 1100;
/// Default negotiated dynamic payload type for the encrypted Opus profile.
pub const DEFAULT_PAYLOAD_TYPE: u8 = 96;
/// RFC 2198 redundancy of a track's Opus (WIRE.md §8.4): from a publisher told
/// `red_uplink`, and to receivers that offered codec `red`.
pub const RED_PAYLOAD_TYPE: u8 = 63;
pub const OPUS_CLOCK_HZ: u32 = 48_000;
pub const SAMPLES_PER_20MS: u32 = 960;

/// Negotiable QUIC RTP transport modes (`docs/design/voice-agent-transport.md`).
pub const RTP_MODE_DATAGRAM: &str = "datagram-v1";
pub const RTP_MODE_STREAM: &str = "stream-v1";
/// Unidirectional QUIC media stream 16-byte preface magic (`QAS1`).
pub const STREAM_MAGIC: [u8; 4] = *b"QAS1";
pub const STREAM_PREFACE_LEN: usize = 16;
/// Control message type for explicit downlink speech invalidation.
pub const MEDIA_CANCEL: &str = "MEDIA_CANCEL";
/// QUIC datagram flow ID and frame constants for QST1 audio-only stats.
pub const FLOW_STATS: u64 = 2;
pub const STATS_VERSION: u8 = 1;
pub const STATS_FLAG_FINAL: u8 = 1 << 0;
pub const STATS_FLAG_HAS_EXT: u8 = 1 << 1;
pub const STATS_EXT_AUDIO_HEALTH: u64 = 1;
pub const MAX_STATS_TRACKS: usize = 16;
pub const MAX_STATS_FRAME: usize = 600;
/// Application error codes for QUIC RESET_STREAM / STOP_SENDING.
pub const STREAM_OBSOLETE: u32 = 0x5101;
pub const STREAM_RETIRED: u32 = 0x5102;
pub const STREAM_INVALID: u32 = 0x5103;
pub const STREAM_OVERLOAD: u32 = 0x5104;
/// Private WebRTC RTCP APP bridge signal for agent barge-in cancellation.
pub const AGENT_CANCEL_NAME: &str = "QAC1";
pub const AGENT_CANCEL_SUBTYPE: u8 = 0;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WireError {
    #[error("truncated input")]
    Truncated,
    #[error("frame length {0} exceeds limit")]
    TooLong(usize),
    #[error("invalid varint")]
    Varint,
    #[error("invalid stream preface")]
    InvalidPreface,
    #[error("invalid stats frame")]
    InvalidStats,
}
