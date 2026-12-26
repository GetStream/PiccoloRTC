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

/// Write a standard 12-byte RTP v2 header followed by `payload`.
/// Rejects `pt > 127`.
pub fn pack_rtp(
    pt: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
    payload: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    if pt > 127 {
        return None;
    }
    let total = 12usize.checked_add(payload.len())?;
    if total > out.len() {
        return None;
    }
    out[0] = 0x80; // V=2, P=0, X=0, CC=0
    out[1] = (if marker { 0x80 } else { 0 }) | pt;
    out[2..4].copy_from_slice(&seq.to_be_bytes());
    out[4..8].copy_from_slice(&ts.to_be_bytes());
    out[8..12].copy_from_slice(&ssrc.to_be_bytes());
    out[12..total].copy_from_slice(payload);
    Some(total)
}

/// Validate framing, version, RTCP packet type range (192..=223), and padding of a
/// compound or reduced-size RTCP v2 packet (RFC 3550 / RFC 5506).
pub fn validate_rtcp(pkt: &[u8]) -> bool {
    if pkt.len() < 8 || (pkt.len() & 3) != 0 {
        return false;
    }
    let mut off = 0usize;
    while off < pkt.len() {
        if off + 4 > pkt.len() {
            return false;
        }
        let first = pkt[off];
        if (first >> 6) != 2 {
            return false;
        }
        let padding = (first & 0x20) != 0;
        let pt = pkt[off + 1];
        if !(192..=223).contains(&pt) {
            return false;
        }
        let words = u16::from_be_bytes([pkt[off + 2], pkt[off + 3]]) as usize;
        let Some(sub_len) = words.checked_add(1).and_then(|w| w.checked_mul(4)) else {
            return false;
        };
        let Some(next) = off.checked_add(sub_len) else {
            return false;
        };
        if next > pkt.len() {
            return false;
        }
        if padding {
            if sub_len < 8 {
                return false;
            }
            let pad_len = pkt[next - 1] as usize;
            if pad_len == 0 || pad_len > sub_len - 4 || (pad_len & 3) != 0 {
                return false;
            }
        }
        off = next;
    }
    off == pkt.len()
}
