//! PiccoloRTC wire constants, QUIC varints, and QST1 stats.
//! Media packets themselves are standard RTP/RTCP (see the `media-rtp` crate).

#![no_std]
extern crate alloc;

pub mod framing;

/// Default dynamic payload type for Opus (RFC 7587, matching WebRTC).
pub const DEFAULT_PAYLOAD_TYPE: u8 = 111;
/// RFC 2198 redundancy of a track's Opus.
pub const RED_PAYLOAD_TYPE: u8 = 63;
/// RFC 4588 retransmission payload type for Opus (`111 + 1`, matching WebRTC).
pub const RTX_PAYLOAD_TYPE: u8 = 112;
/// Default Opus SDP fmtp parameters matching WebRTC.
pub const OPUS_FMTP: &str = "minptime=10;useinbandfec=1";

/// QUIC datagram flow ID and frame constants for QST1 audio-only stats.
pub const FLOW_STATS: u64 = 2;
pub const STATS_VERSION: u8 = 1;
pub const STATS_FLAG_FINAL: u8 = 1 << 0;
pub const STATS_FLAG_HAS_EXT: u8 = 1 << 1;
pub const STATS_EXT_AUDIO_HEALTH: u64 = 1;
pub const MAX_STATS_TRACKS: usize = 16;
pub const MAX_STATS_FRAME: usize = 600;

#[derive(Debug, PartialEq, Eq)]
pub enum WireError {
    Truncated,
    TooLong(usize),
    Varint,
    InvalidStats,
}

impl core::fmt::Display for WireError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Truncated => f.write_str("truncated input"),
            Self::TooLong(n) => write!(f, "frame length {n} exceeds limit"),
            Self::Varint => f.write_str("invalid varint"),
            Self::InvalidStats => f.write_str("invalid stats frame"),
        }
    }
}

impl core::error::Error for WireError {}
