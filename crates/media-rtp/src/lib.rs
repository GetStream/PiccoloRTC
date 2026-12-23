//! RTP/RTCP packets (RFC 3550, RFC 8285, RFC 5761) and per-source receive state.
//!
//! Hand-written, allocation-bounded, no I/O. See docs/PROTOCOL.md §7–8.
//!
//! `no_std` + `alloc`: also used by the size-constrained iOS core (tools/size-lab).
#![no_std]
extern crate alloc;
#[cfg(test)]
extern crate std;

pub mod rtcp;
pub mod rtp;
pub mod rtx;
pub mod source;

pub use rtp::{RtpHeader, RtpPacket};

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
    #[error("payload type {0} conflicts with RTCP under RFC 5761")]
    PayloadTypeConflict(u8),
    #[error("packet too large")]
    TooLarge,
}

/// RFC 5761 demultiplexing: true if the packet is RTCP (second byte in 192..=223).
pub fn is_rtcp(packet: &[u8]) -> bool {
    packet.len() >= 2 && (192..=223).contains(&packet[1])
}

/// RTP payload types 64..=95 are forbidden when RTP and RTCP are multiplexed.
pub fn payload_type_mux_safe(pt: u8) -> bool {
    pt < 128 && !(64..=95).contains(&pt)
}
