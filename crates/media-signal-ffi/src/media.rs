//! QUIC media datagram framing helpers:
//! - Flow 0: RTP pack/parse
//! - Flow 1: Compound / reduced-size RTCP v2 header + PT + padding validation

/// Parsed RTP header metadata (RFC 3550).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtpHeader {
    pub pt: u8,
    pub marker: bool,
    pub seq: u16,
    pub ts: u32,
    pub ssrc: u32,
    pub payload_offset: usize,
    pub payload_len: usize,
}

/// Parse an RTP v2 packet header including optional CSRCs, extension header, and padding.
pub fn parse_rtp(pkt: &[u8]) -> Option<RtpHeader> {
    let raw = media_rtp::RtpPacket::parse_raw(pkt).ok()?;
    Some(RtpHeader {
        pt: raw.payload_type,
        marker: raw.marker,
        seq: raw.sequence,
        ts: raw.timestamp,
        ssrc: raw.ssrc,
        payload_offset: raw.payload_offset,
        payload_len: raw.payload.len(),
    })
}

/// Validate framing, version, RTCP packet type range (192..=223), and padding of a
/// compound or reduced-size RTCP v2 packet (RFC 3550 / RFC 5506).
pub fn validate_rtcp(pkt: &[u8]) -> bool {
    media_rtp::rtcp::validate_feedback(pkt).is_ok()
}
