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
    if pkt.len() < 12 || (pkt[0] >> 6) != 2 {
        return None;
    }
    let padding = (pkt[0] & 0x20) != 0;
    let ext = (pkt[0] & 0x10) != 0;
    let cc = (pkt[0] & 0x0f) as usize;
    let marker = (pkt[1] & 0x80) != 0;
    let pt = pkt[1] & 0x7f;
    let seq = u16::from_be_bytes([pkt[2], pkt[3]]);
    let ts = u32::from_be_bytes([pkt[4], pkt[5], pkt[6], pkt[7]]);
    let ssrc = u32::from_be_bytes([pkt[8], pkt[9], pkt[10], pkt[11]]);

    let mut off = 12usize.checked_add(cc.checked_mul(4)?)?;
    if off > pkt.len() {
        return None;
    }
    if ext {
        if off + 4 > pkt.len() {
            return None;
        }
        let words = u16::from_be_bytes([pkt[off + 2], pkt[off + 3]]) as usize;
        off = off.checked_add(4)?.checked_add(words.checked_mul(4)?)?;
        if off > pkt.len() {
            return None;
        }
    }
    let mut end = pkt.len();
    if padding {
        if end == off {
            return None;
        }
        let pad_len = pkt[end - 1] as usize;
        if pad_len == 0 || pad_len > end - off {
            return None;
        }
        end -= pad_len;
    }
    Some(RtpHeader {
        pt,
        marker,
        seq,
        ts,
        ssrc,
        payload_offset: off,
        payload_len: end - off,
    })
}

/// Validate framing, version, RTCP packet type range (192..=223), and padding of a
/// compound or reduced-size RTCP v2 packet (RFC 3550 / RFC 5506).
pub fn validate_rtcp(pkt: &[u8]) -> bool {
    media_rtp::rtcp::validate_feedback(pkt).is_ok()
}
