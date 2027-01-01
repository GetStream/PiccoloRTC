//! RTP/RTCP packets (RFC 3550, RFC 8285), NACK, RED and RTX.
//!
//! Hand-written, allocation-bounded, no I/O. `no_std` + `alloc`.
#![no_std]
extern crate alloc;
#[cfg(test)]
extern crate std;

pub mod bwe;
pub mod rtcp;
pub mod rtp;
pub mod rtx;
pub mod source;

pub use rtp::{parse_audio_level_ext, AudioLevelExt, RawRtp, RtpHeader, RtpPacket};
pub use rtx::RtpFixedHeader;

#[derive(Debug, PartialEq, Eq)]
pub enum RtpError {
    Truncated,
    Version,
    Padding,
    Extension,
    Rtcp(&'static str),
}

impl core::fmt::Display for RtpError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Truncated => f.write_str("truncated packet"),
            Self::Version => f.write_str("unsupported RTP/RTCP version"),
            Self::Padding => f.write_str("invalid padding"),
            Self::Extension => f.write_str("invalid header extension"),
            Self::Rtcp(msg) => write!(f, "invalid RTCP packet: {msg}"),
        }
    }
}

impl core::error::Error for RtpError {}
