//! QUIC media datagram framing helpers (Flows 0/1/2):
//! - Flow 0: RTP / RFC 2198 RED pack/unpack (rejects PT > 127 and empty primary)
//! - Flow 1: Compound / reduced-size RTCP v2 header + PT + padding validation
//! - Flow 2: `QST1` binary audio stats (`media-protocol::framing`)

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

/// Pack an RFC 2198 RED RTP packet carrying a primary block and optional previous redundant block.
/// Rejects payload types > 127 and empty primary payloads.
#[allow(clippy::too_many_arguments)]
pub fn pack_red(
    red_pt: u8,
    seq: u16,
    ts: u32,
    ssrc: u32,
    primary_pt: u8,
    marker: bool,
    primary: &[u8],
    prev_pt: u8,
    prev_ts_offset: u16,
    prev: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    if red_pt > 127 || primary_pt > 127 || primary.is_empty() {
        return None;
    }
    let has_prev = !prev.is_empty();
    if has_prev && (prev_pt > 127 || prev_ts_offset > 0x3fff || prev.len() > 0x3ff) {
        return None;
    }
    let red_hdr_len = if has_prev { 5 } else { 1 };
    let total = 12usize
        .checked_add(red_hdr_len)?
        .checked_add(prev.len())?
        .checked_add(primary.len())?;
    if total > out.len() {
        return None;
    }
    out[0] = 0x80;
    out[1] = (if marker { 0x80 } else { 0 }) | red_pt;
    out[2..4].copy_from_slice(&seq.to_be_bytes());
    out[4..8].copy_from_slice(&ts.to_be_bytes());
    out[8..12].copy_from_slice(&ssrc.to_be_bytes());
    let mut off = 12;
    if has_prev {
        let blen = prev.len() as u16;
        out[off] = 0x80 | prev_pt;
        out[off + 1] = (prev_ts_offset >> 6) as u8;
        out[off + 2] = (((prev_ts_offset & 0x3f) << 2) | ((blen >> 8) & 0x03)) as u8;
        out[off + 3] = (blen & 0xff) as u8;
        off += 4;
    }
    out[off] = primary_pt; // F=0
    off += 1;
    if has_prev {
        out[off..off + prev.len()].copy_from_slice(prev);
        off += prev.len();
    }
    out[off..off + primary.len()].copy_from_slice(primary);
    Some(total)
}

/// Unpacked RFC 2198 RED block offsets within the original RTP packet slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnpackedRed {
    /// 1 = primary only, 2 = redundant (most recent) + primary.
    pub count: usize,
    pub primary_pt: u8,
    pub primary_off: usize,
    pub primary_len: usize,
    pub prev_pt: u8,
    pub prev_ts_offset: u16,
    pub prev_off: usize,
    pub prev_len: usize,
}

/// Unpack an RFC 2198 RED RTP packet. Rejects empty primary payloads symmetrically with `pack_red`.
pub fn unpack_red(pkt: &[u8]) -> Option<UnpackedRed> {
    let hdr = parse_rtp(pkt)?;
    let body = &pkt[hdr.payload_offset..hdr.payload_offset + hdr.payload_len];
    if body.is_empty() {
        return None;
    }
    let mut pos = 0usize;
    const MAX_RED_BLOCKS: usize = 16;
    let mut red_pt = [0u8; MAX_RED_BLOCKS];
    let mut red_tsoff = [0u16; MAX_RED_BLOCKS];
    let mut red_len = [0usize; MAX_RED_BLOCKS];
    let mut n_red = 0usize;
    let mut total_red_data = 0usize;

    let primary_pt = loop {
        if pos >= body.len() {
            return None;
        }
        let first = body[pos];
        if (first & 0x80) == 0 {
            pos += 1;
            break first & 0x7f;
        }
        if pos + 4 > body.len() || n_red >= MAX_RED_BLOCKS {
            return None;
        }
        let pt = first & 0x7f;
        let tsoff = ((body[pos + 1] as u16) << 6) | ((body[pos + 2] as u16) >> 2);
        let blen = (((body[pos + 2] as usize) & 0x03) << 8) | (body[pos + 3] as usize);
        red_pt[n_red] = pt;
        red_tsoff[n_red] = tsoff;
        red_len[n_red] = blen;
        total_red_data = total_red_data.checked_add(blen)?;
        n_red += 1;
        pos += 4;
    };

    let data_start = hdr.payload_offset + pos;
    if pos.checked_add(total_red_data)? > body.len() {
        return None;
    }
    let primary_off = data_start + total_red_data;
    let primary_len = body.len() - pos - total_red_data;
    if primary_len == 0 {
        return None;
    }

    if n_red == 0 {
        return Some(UnpackedRed {
            count: 1,
            primary_pt,
            primary_off,
            primary_len,
            prev_pt: 0,
            prev_ts_offset: 0,
            prev_off: 0,
            prev_len: 0,
        });
    }

    let last_idx = n_red - 1;
    let mut prev_off = data_start;
    for &blen in &red_len[..last_idx] {
        prev_off += blen;
    }
    Some(UnpackedRed {
        count: 2,
        primary_pt,
        primary_off,
        primary_len,
        prev_pt: red_pt[last_idx],
        prev_ts_offset: red_tsoff[last_idx],
        prev_off,
        prev_len: red_len[last_idx],
    })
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
