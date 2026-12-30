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

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RtpError {
    #[error("truncated packet")]
    Truncated,
    #[error("unsupported RTP/RTCP version")]
    Version,
    #[error("invalid padding")]
    Padding,
    #[error("invalid header extension")]
    Extension,
    #[error("invalid RTCP packet: {0}")]
    Rtcp(&'static str),
}
