//! RTCP packets (RFC 3550 §6) and compound packets.

use crate::RtpError;
use alloc::vec::Vec;

pub const PT_SR: u8 = 200;
pub const PT_RR: u8 = 201;
pub const PT_SDES: u8 = 202;
pub const PT_BYE: u8 = 203;
pub const PT_APP: u8 = 204;
pub const PT_RTPFB: u8 = 205;
pub const PT_PSFB: u8 = 206;
pub const SDES_CNAME: u8 = 1;
pub const QA_APP_NAME: [u8; 4] = *b"QAUD";
/// Maximum JSON carried in one QA APP packet (PROTOCOL.md §6).
pub const MAX_APP_JSON: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReportBlock {
    pub ssrc: u32,
    pub fraction_lost: u8,
    /// 24-bit signed cumulative loss.
    pub cumulative_lost: i32,
    pub extended_highest_seq: u32,
    pub jitter: u32,
    pub last_sr: u32,
    pub delay_since_last_sr: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RtcpPacket {
    SenderReport {
        ssrc: u32,
        ntp: u64,
        rtp_timestamp: u32,
        packet_count: u32,
        octet_count: u32,
        reports: Vec<ReportBlock>,
    },
    ReceiverReport {
        ssrc: u32,
        reports: Vec<ReportBlock>,
    },
    /// One chunk per source; only CNAME is interpreted.
    Sdes {
        chunks: Vec<(u32, Vec<(u8, Vec<u8>)>)>,
    },
    Bye {
        sources: Vec<u32>,
        reason: Option<Vec<u8>>,
    },
    App {
        subtype: u8,
        ssrc: u32,
        name: [u8; 4],
        data: Vec<u8>,
    },
    /// Feedback and unknown types: header fields plus raw body after the common header.
    Other {
        packet_type: u8,
        count: u8,
        body: Vec<u8>,
    },
}

fn header(out: &mut Vec<u8>, count: u8, pt: u8) -> usize {
    let start = out.len();
    out.push(0x80 | (count & 0x1f));
    out.push(pt);
    out.extend_from_slice(&[0, 0]);
    start
}

fn finish(out: &mut [u8], start: usize) {
    let words = ((out.len() - start) / 4 - 1) as u16;
    out[start + 2..start + 4].copy_from_slice(&words.to_be_bytes());
}

fn write_block(out: &mut Vec<u8>, b: &ReportBlock) {
    out.extend_from_slice(&b.ssrc.to_be_bytes());
    let lost = (b.cumulative_lost.clamp(-0x80_0000, 0x7f_ffff) as u32) & 0x00ff_ffff;
    out.extend_from_slice(&(((b.fraction_lost as u32) << 24) | lost).to_be_bytes());
    out.extend_from_slice(&b.extended_highest_seq.to_be_bytes());
    out.extend_from_slice(&b.jitter.to_be_bytes());
    out.extend_from_slice(&b.last_sr.to_be_bytes());
    out.extend_from_slice(&b.delay_since_last_sr.to_be_bytes());
}

fn read_block(b: &[u8]) -> ReportBlock {
    let w = |i: usize| u32::from_be_bytes(b[i..i + 4].try_into().unwrap());
    let lost = w(4) & 0x00ff_ffff;
    let cumulative_lost = if lost & 0x80_0000 != 0 {
        (lost | 0xff00_0000) as i32
    } else {
        lost as i32
    };
    ReportBlock {
        ssrc: w(0),
        fraction_lost: b[4],
        cumulative_lost,
        extended_highest_seq: w(8),
        jitter: w(12),
        last_sr: w(16),
        delay_since_last_sr: w(20),
    }
}

impl RtcpPacket {
    /// Generic NACK (RFC 4585 §6.2.1, RTPFB FMT 1) from `sender` for `media`. `seqs` are
    /// lost sequence numbers in any order; consecutive ones within 16 share one PID+BLP.
    pub fn generic_nack(sender: u32, media: u32, seqs: &[u16]) -> Self {
        let mut body = Vec::with_capacity(8 + 4 * seqs.len());
        body.extend_from_slice(&sender.to_be_bytes());
        body.extend_from_slice(&media.to_be_bytes());
        let mut rest: Vec<u16> = seqs.to_vec();
        while let Some(&pid) = rest.iter().min_by_key(|&&s| s.wrapping_sub(rest[0]) as i16) {
            let mut blp = 0u16;
            rest.retain(|&s| {
                let d = s.wrapping_sub(pid);
                if d == 0 {
                    false
                } else if (1..=16).contains(&d) {
                    blp |= 1 << (d - 1);
                    false
                } else {
                    true
                }
            });
            body.extend_from_slice(&pid.to_be_bytes());
            body.extend_from_slice(&blp.to_be_bytes());
        }
        RtcpPacket::Other {
            packet_type: PT_RTPFB,
            count: 1,
            body,
        }
    }

    /// Sequence numbers of a Generic NACK, with its media SSRC.
    pub fn nack_list(&self) -> Option<(u32, Vec<u16>)> {
        let RtcpPacket::Other {
            packet_type: PT_RTPFB,
            count: 1,
            body,
        } = self
        else {
            return None;
        };
        if body.len() < 8 {
            return None;
        }
        let media = u32::from_be_bytes([body[4], body[5], body[6], body[7]]);
        let mut out = Vec::new();
        for f in body[8..].chunks_exact(4) {
            let pid = u16::from_be_bytes([f[0], f[1]]);
            let blp = u16::from_be_bytes([f[2], f[3]]);
            out.push(pid);
            out.extend(
                (0..16)
                    .filter(|i| blp & (1 << i) != 0)
                    .map(|i| pid.wrapping_add(i + 1)),
            );
        }
        Some((media, out))
    }

    /// Build an APP `QAUD` subtype 0 packet carrying JSON padded with spaces to 32 bits.
    pub fn qa_app(ssrc: u32, json: &[u8]) -> Result<Self, RtpError> {
        if json.len() > MAX_APP_JSON {
            return Err(RtpError::TooLarge);
        }
        let mut data = json.to_vec();
        while data.len() % 4 != 0 {
            data.push(b' ');
        }
        Ok(RtcpPacket::App {
            subtype: 0,
            ssrc,
            name: QA_APP_NAME,
            data,
        })
    }

    pub fn write(&self, out: &mut Vec<u8>) -> Result<(), RtpError> {
        match self {
            RtcpPacket::SenderReport {
                ssrc,
                ntp,
                rtp_timestamp,
                packet_count,
                octet_count,
                reports,
            } => {
                if reports.len() > 31 {
                    return Err(RtpError::Rtcp("too many report blocks"));
                }
                let s = header(out, reports.len() as u8, PT_SR);
                out.extend_from_slice(&ssrc.to_be_bytes());
                out.extend_from_slice(&ntp.to_be_bytes());
                out.extend_from_slice(&rtp_timestamp.to_be_bytes());
                out.extend_from_slice(&packet_count.to_be_bytes());
                out.extend_from_slice(&octet_count.to_be_bytes());
                reports.iter().for_each(|b| write_block(out, b));
                finish(out, s);
            }
            RtcpPacket::ReceiverReport { ssrc, reports } => {
                if reports.len() > 31 {
                    return Err(RtpError::Rtcp("too many report blocks"));
                }
                let s = header(out, reports.len() as u8, PT_RR);
                out.extend_from_slice(&ssrc.to_be_bytes());
                reports.iter().for_each(|b| write_block(out, b));
                finish(out, s);
            }
            RtcpPacket::Sdes { chunks } => {
                if chunks.len() > 31 {
                    return Err(RtpError::Rtcp("too many sdes chunks"));
                }
                let s = header(out, chunks.len() as u8, PT_SDES);
                for (ssrc, items) in chunks {
                    let cs = out.len();
                    out.extend_from_slice(&ssrc.to_be_bytes());
                    for (t, v) in items {
                        if *t == 0 || v.len() > 255 {
                            return Err(RtpError::Rtcp("sdes item"));
                        }
                        out.push(*t);
                        out.push(v.len() as u8);
                        out.extend_from_slice(v);
                    }
                    // Terminating null item(s), pad chunk to 32 bits.
                    out.push(0);
                    while (out.len() - cs) % 4 != 0 {
                        out.push(0);
                    }
                }
                finish(out, s);
            }
            RtcpPacket::Bye { sources, reason } => {
                if sources.len() > 31 {
                    return Err(RtpError::Rtcp("too many bye sources"));
                }
                let s = header(out, sources.len() as u8, PT_BYE);
                sources
                    .iter()
                    .for_each(|x| out.extend_from_slice(&x.to_be_bytes()));
                if let Some(r) = reason {
                    if r.len() > 255 {
                        return Err(RtpError::Rtcp("bye reason"));
                    }
                    out.push(r.len() as u8);
                    out.extend_from_slice(r);
                    while (out.len() - s) % 4 != 0 {
                        out.push(0);
                    }
                }
                finish(out, s);
            }
            RtcpPacket::App {
                subtype,
                ssrc,
                name,
                data,
            } => {
                if data.len() % 4 != 0 {
                    return Err(RtpError::Rtcp("app data not 32-bit aligned"));
                }
                let s = header(out, *subtype, PT_APP);
                out.extend_from_slice(&ssrc.to_be_bytes());
                out.extend_from_slice(name);
                out.extend_from_slice(data);
                finish(out, s);
            }
            RtcpPacket::Other {
                packet_type,
                count,
                body,
            } => {
                if body.len() % 4 != 0 {
                    return Err(RtpError::Rtcp("body not 32-bit aligned"));
                }
                let s = header(out, *count, *packet_type);
                out.extend_from_slice(body);
                finish(out, s);
            }
        }
        Ok(())
    }

    /// If this is a `QA` APP subtype 0 packet, return its JSON with trailing pad spaces trimmed.
    pub fn qa_json(&self) -> Option<&[u8]> {
        match self {
            RtcpPacket::App {
                subtype: 0,
                name,
                data,
                ..
            } if *name == QA_APP_NAME => {
                let end = data.iter().rposition(|&c| c != b' ').map_or(0, |i| i + 1);
                Some(&data[..end])
            }
            _ => None,
        }
    }
}

/// Serialize a compound packet.
pub fn write_compound(pkts: &[RtcpPacket], out: &mut Vec<u8>) -> Result<(), RtpError> {
    pkts.iter().try_for_each(|p| p.write(out))
}

/// Parse a compound RTCP packet with RFC 3550 A.2 validity checks:
/// version 2 everywhere, first packet SR or RR, padding only on the last packet,
/// lengths sum exactly to the buffer.
pub fn parse_compound(buf: &[u8]) -> Result<Vec<RtcpPacket>, RtpError> {
    parse_inner(buf, true)
}

/// Parse without requiring SR/RR first (reduced-size RTCP, only if negotiated).
pub fn parse_reduced(buf: &[u8]) -> Result<Vec<RtcpPacket>, RtpError> {
    parse_inner(buf, false)
}

fn parse_inner(buf: &[u8], require_report_first: bool) -> Result<Vec<RtcpPacket>, RtpError> {
    let mut out = Vec::new();
    let mut off = 0;
    while off < buf.len() {
        if buf.len() - off < 4 {
            return Err(RtpError::Truncated);
        }
        let b0 = buf[off];
        if b0 >> 6 != 2 {
            return Err(RtpError::Version);
        }
        let pt = buf[off + 1];
        let count = b0 & 0x1f;
        let len = 4 * (u16::from_be_bytes([buf[off + 2], buf[off + 3]]) as usize + 1);
        if off + len > buf.len() {
            return Err(RtpError::Truncated);
        }
        let mut body = &buf[off + 4..off + len];
        if b0 & 0x20 != 0 {
            if off + len != buf.len() {
                return Err(RtpError::Padding);
            }
            let p = *body.last().ok_or(RtpError::Padding)? as usize;
            if p == 0 || p > body.len() {
                return Err(RtpError::Padding);
            }
            body = &body[..body.len() - p];
        }
        if out.is_empty() && require_report_first && pt != PT_SR && pt != PT_RR {
            return Err(RtpError::Rtcp("compound must start with SR or RR"));
        }
        out.push(parse_one(pt, count, body)?);
        off += len;
    }
    if out.is_empty() {
        return Err(RtpError::Truncated);
    }
    Ok(out)
}

fn parse_one(pt: u8, count: u8, body: &[u8]) -> Result<RtcpPacket, RtpError> {
    let w = |i: usize| u32::from_be_bytes(body[i..i + 4].try_into().unwrap());
    let n = count as usize;
    Ok(match pt {
        PT_SR => {
            if body.len() < 24 + 24 * n {
                return Err(RtpError::Rtcp("sr length"));
            }
            RtcpPacket::SenderReport {
                ssrc: w(0),
                ntp: ((w(4) as u64) << 32) | w(8) as u64,
                rtp_timestamp: w(12),
                packet_count: w(16),
                octet_count: w(20),
                reports: (0..n).map(|i| read_block(&body[24 + 24 * i..])).collect(),
            }
        }
        PT_RR => {
            if body.len() < 4 + 24 * n {
                return Err(RtpError::Rtcp("rr length"));
            }
            RtcpPacket::ReceiverReport {
                ssrc: w(0),
                reports: (0..n).map(|i| read_block(&body[4 + 24 * i..])).collect(),
            }
        }
        PT_SDES => {
            let mut chunks = Vec::with_capacity(n);
            let mut i = 0;
            for _ in 0..n {
                if i + 4 > body.len() {
                    return Err(RtpError::Rtcp("sdes chunk"));
                }
                let ssrc = w(i);
                let cs = i;
                i += 4;
                let mut items = Vec::new();
                loop {
                    let t = *body.get(i).ok_or(RtpError::Rtcp("sdes item"))?;
                    if t == 0 {
                        i += 1;
                        while (i - cs) % 4 != 0 {
                            i += 1;
                        }
                        break;
                    }
                    let l = *body.get(i + 1).ok_or(RtpError::Rtcp("sdes item"))? as usize;
                    let v = body
                        .get(i + 2..i + 2 + l)
                        .ok_or(RtpError::Rtcp("sdes item"))?;
                    items.push((t, v.to_vec()));
                    i += 2 + l;
                }
                if i > body.len() {
                    return Err(RtpError::Rtcp("sdes padding"));
                }
                chunks.push((ssrc, items));
            }
            RtcpPacket::Sdes { chunks }
        }
        PT_BYE => {
            if body.len() < 4 * n {
                return Err(RtpError::Rtcp("bye length"));
            }
            let sources = (0..n).map(|i| w(4 * i)).collect();
            let reason = match body.get(4 * n) {
                Some(&l) => Some(
                    body.get(4 * n + 1..4 * n + 1 + l as usize)
                        .ok_or(RtpError::Rtcp("bye reason"))?
                        .to_vec(),
                ),
                None => None,
            };
            RtcpPacket::Bye { sources, reason }
        }
        PT_APP => {
            if body.len() < 8 {
                return Err(RtpError::Rtcp("app length"));
            }
            RtcpPacket::App {
                subtype: count,
                ssrc: w(0),
                name: body[4..8].try_into().unwrap(),
                data: body[8..].to_vec(),
            }
        }
        192..=223 => RtcpPacket::Other {
            packet_type: pt,
            count,
            body: body.to_vec(),
        },
        _ => return Err(RtpError::Rtcp("not an RTCP packet type")),
    })
}

/// Convert a wall-clock duration since the UNIX epoch to a 64-bit NTP timestamp.
pub fn ntp_from_unix(d: core::time::Duration) -> u64 {
    const NTP_UNIX_OFFSET: u64 = 2_208_988_800;
    let secs = d.as_secs() + NTP_UNIX_OFFSET;
    let frac = ((d.subsec_nanos() as u64) << 32) / 1_000_000_000;
    (secs << 32) | frac
}

/// Middle 32 bits of an NTP timestamp (LSR / DLSR units).
pub fn ntp_middle(ntp: u64) -> u32 {
    (ntp >> 16) as u32
}

/// Compact Generic NACK (RFC 4585 §6.2.1) for size-constrained builds, without the
/// general packet model: append a compound of an empty RR and one Generic NACK for `seqs`
/// (packed greedily into PID+BLP pairs; ascending input packs tightest).
pub fn write_nack_compound(sender: u32, media: u32, seqs: &[u16], out: &mut Vec<u8>) {
    out.extend_from_slice(&[0x80, PT_RR, 0, 1]);
    out.extend_from_slice(&sender.to_be_bytes());
    let start = out.len();
    out.extend_from_slice(&[0x81, PT_RTPFB, 0, 0]);
    out.extend_from_slice(&sender.to_be_bytes());
    out.extend_from_slice(&media.to_be_bytes());
    let mut pair: Option<(u16, u16)> = None;
    for &s in seqs {
        match pair {
            Some((pid, ref mut blp)) if (1..=16).contains(&s.wrapping_sub(pid)) => {
                *blp |= 1 << (s.wrapping_sub(pid) - 1)
            }
            Some((pid, _)) if s == pid => {}
            _ => {
                if let Some((pid, blp)) = pair {
                    out.extend_from_slice(&pid.to_be_bytes());
                    out.extend_from_slice(&blp.to_be_bytes());
                }
                pair = Some((s, 0));
            }
        }
    }
    if let Some((pid, blp)) = pair {
        out.extend_from_slice(&pid.to_be_bytes());
        out.extend_from_slice(&blp.to_be_bytes());
    }
    let words = ((out.len() - start) / 4 - 1) as u16;
    out[start + 2..start + 4].copy_from_slice(&words.to_be_bytes());
}

/// Call `f(media_ssrc, seq)` for every sequence number in the Generic NACKs of an RTCP
/// compound. Stops at the first malformed packet. Compact counterpart of
/// [`parse_compound`] + [`RtcpPacket::nack_list`].
pub fn for_each_nack(compound: &[u8], mut f: impl FnMut(u32, u16)) {
    let mut p = compound;
    while p.len() >= 4 {
        let len = (u16::from_be_bytes([p[2], p[3]]) as usize + 1) * 4;
        if p[0] >> 6 != 2 || len > p.len() {
            return;
        }
        let mut payload_end = len;
        if p[0] & 0x20 != 0 {
            if len != p.len() {
                return;
            }
            let pad = p[len - 1] as usize;
            if pad == 0 || pad > len - 4 {
                return;
            }
            payload_end -= pad;
        }
        if p[1] == PT_RTPFB && p[0] & 0x1f == 1 && payload_end >= 12 {
            let media = u32::from_be_bytes([p[8], p[9], p[10], p[11]]);
            for fci in p[12..payload_end].chunks_exact(4) {
                let pid = u16::from_be_bytes([fci[0], fci[1]]);
                let blp = u16::from_be_bytes([fci[2], fci[3]]);
                f(media, pid);
                for i in 0..16 {
                    if blp & (1 << i) != 0 {
                        f(media, pid.wrapping_add(i + 1));
                    }
                }
            }
        }
        p = &p[len..];
    }
}

/// Extract the estimated maximum bitrate (bps) from a standard RTCP REMB packet
/// (PSFB FMT 15, unique ID "REMB") targeting `media_ssrc` (or empty SSRC list).
pub fn remb_bitrate(compound: &[u8], media_ssrc: u32) -> Option<u32> {
    let mut p = compound;
    while p.len() >= 4 {
        let len = (u16::from_be_bytes([p[2], p[3]]) as usize + 1) * 4;
        if p[0] >> 6 != 2 || len > p.len() {
            return None;
        }
        if p[1] == PT_PSFB && (p[0] & 0x1f) == 15 && len >= 20 && &p[12..16] == b"REMB" {
            let n_ssrc = p[16] as usize;
            if 20 + 4 * n_ssrc <= len {
                let ssrcs = &p[20..20 + 4 * n_ssrc];
                let targeted = n_ssrc == 0
                    || ssrcs
                        .chunks_exact(4)
                        .any(|s| u32::from_be_bytes([s[0], s[1], s[2], s[3]]) == media_ssrc);
                if targeted {
                    let exp = (p[17] >> 2) as u32;
                    let mant =
                        (((p[17] & 0x03) as u64) << 16) | ((p[18] as u64) << 8) | (p[19] as u64);
                    if let Some(bps) = mant.checked_shl(exp) {
                        return Some(bps.min(u32::MAX as u64) as u32);
                    }
                    return Some(u32::MAX);
                }
            }
        }
        p = &p[len..];
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;

    #[test]
    fn generic_nack_roundtrip() {
        let seqs = [65534u16, 65535, 0, 3, 14, 40];
        let p = RtcpPacket::generic_nack(1, 2, &seqs);
        let mut out = Vec::new();
        write_compound(
            &[
                RtcpPacket::ReceiverReport {
                    ssrc: 1,
                    reports: vec![],
                },
                p,
            ],
            &mut out,
        )
        .unwrap();
        let parsed = parse_compound(&out).unwrap();
        let (media, mut got) = parsed[1].nack_list().unwrap();
        got.sort_unstable();
        let mut want = seqs.to_vec();
        want.sort_unstable();
        assert_eq!((media, got), (2, want));
        // Wrap-around neighbours share one PID+BLP: 65534 covers 65535, 0, 3, 14 (d <= 16).
        let RtcpPacket::Other { body, .. } = &parsed[1] else {
            panic!()
        };
        assert_eq!(body.len(), 8 + 2 * 4, "two FCI entries (65534+..., 40)");
    }

    #[test]
    fn compound_roundtrip() {
        let rb = ReportBlock {
            ssrc: 9,
            fraction_lost: 12,
            cumulative_lost: -3,
            extended_highest_seq: 70000,
            jitter: 44,
            last_sr: 5,
            delay_since_last_sr: 6,
        };
        let pkts = vec![
            RtcpPacket::SenderReport {
                ssrc: 1,
                ntp: 0x0102030405060708,
                rtp_timestamp: 960,
                packet_count: 2,
                octet_count: 100,
                reports: vec![rb],
            },
            RtcpPacket::Sdes {
                chunks: vec![(1, vec![(SDES_CNAME, b"c_abc".to_vec())])],
            },
            RtcpPacket::qa_app(1, br#"{"v":1}"#).unwrap(),
            RtcpPacket::Bye {
                sources: vec![1],
                reason: Some(b"leave".to_vec()),
            },
        ];
        let mut b = Vec::new();
        write_compound(&pkts, &mut b).unwrap();
        assert_eq!(b.len() % 4, 0);
        let parsed = parse_compound(&b).unwrap();
        assert_eq!(parsed, pkts);
        assert_eq!(parsed[2].qa_json().unwrap(), br#"{"v":1}"#);
        assert!(crate::is_rtcp(&b));
    }

    #[test]
    fn rejects_invalid_compound() {
        let mut b = Vec::new();
        RtcpPacket::qa_app(1, b"{}").unwrap().write(&mut b).unwrap();
        assert!(parse_compound(&b).is_err(), "APP first must be rejected");
        assert!(parse_reduced(&b).is_ok());
        let mut rr = Vec::new();
        RtcpPacket::ReceiverReport {
            ssrc: 1,
            reports: vec![],
        }
        .write(&mut rr)
        .unwrap();
        let mut bad = rr.clone();
        bad[3] = 9; // length beyond buffer
        assert_eq!(parse_compound(&bad), Err(RtpError::Truncated));
        let mut bad = rr.clone();
        bad[0] |= 1; // claims one report block
        assert!(parse_compound(&bad).is_err());
        assert!(parse_compound(&[]).is_err());
    }

    #[test]
    fn compact_nack_matches_the_packet_model() {
        for seqs in [
            vec![5u16],
            vec![65534, 65535, 0, 1, 20, 21, 40],
            (100..140).collect::<Vec<_>>(),
            vec![9, 3, 3, 7],
        ] {
            let mut c = Vec::new();
            write_nack_compound(7, 77, &seqs, &mut c);
            let pkts = parse_compound(&c).unwrap();
            assert!(matches!(
                pkts[0],
                RtcpPacket::ReceiverReport { ssrc: 7, .. }
            ));
            let (media, mut got) = pkts[1].nack_list().unwrap();
            assert_eq!(media, 77);
            let mut want = seqs.clone();
            want.sort_unstable();
            want.dedup();
            got.sort_unstable();
            assert_eq!(got, want, "{seqs:?}");
            let mut scanned = Vec::new();
            for_each_nack(&c, |m, s| scanned.push((m, s)));
            scanned.sort_unstable();
            assert_eq!(scanned, want.iter().map(|&s| (77, s)).collect::<Vec<_>>());
            // And the generic writer's output scans the same.
            let mut g = Vec::new();
            write_compound(&[RtcpPacket::generic_nack(7, 77, &seqs)], &mut g).unwrap();
            let mut scanned2 = Vec::new();
            for_each_nack(&g, |_, s| scanned2.push(s));
            scanned2.sort_unstable();
            assert_eq!(scanned2, want);
        }
        for_each_nack(&[0x81, PT_RTPFB, 0, 9], |_, _| panic!("truncated packet"));
    }

    #[test]
    fn for_each_nack_strips_validated_padding_and_advances_compound() {
        let mut pkt = Vec::new();
        // Leading RR so the compound is valid per RFC 3550 A.2.
        write_compound(
            &[RtcpPacket::ReceiverReport {
                ssrc: 1,
                reports: vec![],
            }],
            &mut pkt,
        )
        .unwrap();
        // Generic NACK (FMT=1, PT=205) with P=1, 1 real FCI entry (pid=100, blp=0),
        // followed by 4 bytes of padding [0x00, 0x00, 0x00, 0x04].
        // Length = (16 / 4) - 1 = 3 words.
        let nack_start = pkt.len();
        pkt.extend_from_slice(&[0xa1, PT_RTPFB, 0, 4]);
        pkt.extend_from_slice(&7u32.to_be_bytes()); // sender SSRC
        pkt.extend_from_slice(&77u32.to_be_bytes()); // media SSRC
        pkt.extend_from_slice(&100u16.to_be_bytes()); // pid
        pkt.extend_from_slice(&0x0001u16.to_be_bytes()); // blp -> 101
        pkt.extend_from_slice(&[0x00, 0x00, 0x00, 0x04]); // 4-byte padding
        assert_eq!(pkt.len() - nack_start, 20);
        let mut got = Vec::new();
        for_each_nack(&pkt, |m, s| got.push((m, s)));
        assert_eq!(got, vec![(77, 100), (77, 101)]);

        // Invalid padding (pad=0 or pad > body) must not emit trailing garbage.
        let mut bad = pkt.clone();
        *bad.last_mut().unwrap() = 0;
        let mut bad_got = Vec::new();
        for_each_nack(&bad, |m, s| bad_got.push((m, s)));
        assert!(bad_got.is_empty());

        // Padding on non-last packet stops before emitting.
        let mut non_last = pkt.clone();
        write_compound(
            &[RtcpPacket::ReceiverReport {
                ssrc: 2,
                reports: vec![],
            }],
            &mut non_last,
        )
        .unwrap();
        let mut non_last_got = Vec::new();
        for_each_nack(&non_last, |m, s| non_last_got.push((m, s)));
        assert!(non_last_got.is_empty());
    }

    fn make_remb(exp: u8, mant: u32, ssrcs: &[u32]) -> Vec<u8> {
        let words = 4 + ssrcs.len() as u16;
        let mut out = vec![(2 << 6) | 15, PT_PSFB];
        out.extend_from_slice(&words.to_be_bytes());
        out.extend_from_slice(&0x5f5f_5f01u32.to_be_bytes()); // sender SSRC
        out.extend_from_slice(&0u32.to_be_bytes()); // media SSRC (always 0 in REMB)
        out.extend_from_slice(b"REMB");
        out.push(ssrcs.len() as u8);
        out.push(((exp & 0x3f) << 2) | ((mant >> 16) as u8 & 0x03));
        out.push((mant >> 8) as u8);
        out.push(mant as u8);
        for &s in ssrcs {
            out.extend_from_slice(&s.to_be_bytes());
        }
        out
    }

    #[test]
    fn remb_bitrate_parses_matching_ssrc_and_rejects_bad_packets() {
        let mut c = Vec::new();
        write_compound(
            &[RtcpPacket::ReceiverReport {
                ssrc: 1,
                reports: vec![],
            }],
            &mut c,
        )
        .unwrap();
        // 8000 = 8000 << 0, 10000 = 10000 << 0, 24000 = 24000 << 0
        c.extend_from_slice(&make_remb(0, 10_000, &[42]));
        assert_eq!(remb_bitrate(&c, 42), Some(10_000));
        assert_eq!(remb_bitrate(&c, 99), None);

        let all = make_remb(1, 4_000, &[]);
        assert_eq!(remb_bitrate(&all, 77), Some(8_000));
        assert_eq!(
            remb_bitrate(&make_remb(0, 24_000, &[1, 77]), 77),
            Some(24_000)
        );
        assert_eq!(remb_bitrate(&[0x8f, PT_PSFB, 0, 4], 1), None);
    }
}
