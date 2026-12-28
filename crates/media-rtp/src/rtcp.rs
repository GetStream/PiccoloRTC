//! RTCP packets (RFC 3550 §6) and compound packets.

use crate::RtpError;
use alloc::vec::Vec;

pub const PT_SR: u8 = 200;
pub const PT_RR: u8 = 201;
pub const PT_SDES: u8 = 202;
pub const PT_BYE: u8 = 203;
pub const PT_APP: u8 = 204;
pub const PT_RTPFB: u8 = 205;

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

/// Parse a compound RTCP packet with RFC 3550 A.2 validity checks:
/// version 2 everywhere, first packet SR or RR, padding only on the last packet,
/// lengths sum exactly to the buffer.
pub fn parse_compound(buf: &[u8]) -> Result<Vec<RtcpPacket>, RtpError> {
    parse_packets(buf, false)
}

/// Accept reduced-size RTP feedback as well as regular compound reports.
pub fn parse_feedback(buf: &[u8]) -> Result<Vec<RtcpPacket>, RtpError> {
    parse_packets(buf, true)
}

fn parse_packets(buf: &[u8], feedback: bool) -> Result<Vec<RtcpPacket>, RtpError> {
    let mut out = Vec::new();
    walk_packets(buf, feedback, |pt, count, body| {
        parse_one(pt, count, body, Some(&mut out))
    })?;
    Ok(out)
}

/// A validated SR or RR with borrowed report blocks.
pub struct Report<'a> {
    pub ssrc: u32,
    pub last_sr: Option<u32>,
    blocks: &'a [u8],
}

impl Report<'_> {
    pub fn blocks(&self) -> impl Iterator<Item = ReportBlock> + '_ {
        self.blocks.chunks_exact(24).map(read_block)
    }
}

/// Validate the entire compound before delivering feedback, without copying payloads.
pub fn for_each_report(buf: &[u8], mut visit: impl FnMut(Report<'_>)) -> Result<(), RtpError> {
    walk_packets(buf, true, |pt, count, body| {
        parse_one(pt, count, body, None)
    })?;
    walk_packets(buf, true, |pt, count, body| {
        let start = match pt {
            PT_SR => 24,
            PT_RR => 4,
            _ => return Ok(()),
        };
        visit(Report {
            ssrc: u32::from_be_bytes([body[0], body[1], body[2], body[3]]),
            last_sr: (pt == PT_SR)
                .then(|| u32::from_be_bytes([body[6], body[7], body[8], body[9]])),
            blocks: &body[start..start + 24 * count as usize],
        });
        Ok(())
    })
}

fn walk_packets(
    buf: &[u8],
    feedback: bool,
    mut visit: impl FnMut(u8, u8, &[u8]) -> Result<(), RtpError>,
) -> Result<(), RtpError> {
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
        if off == 0 && pt != PT_SR && pt != PT_RR && !(feedback && pt == PT_RTPFB) {
            return Err(RtpError::Rtcp("compound must start with SR or RR"));
        }
        if pt == PT_RTPFB && count == 1 && (body.len() < 12 || body.len() % 4 != 0) {
            return Err(RtpError::Rtcp("nack length"));
        }
        visit(pt, count, body)?;
        off += len;
    }
    if off == 0 {
        return Err(RtpError::Truncated);
    }
    Ok(())
}

// Pass no destination to validate the payload without materializing it.
fn parse_one(
    pt: u8,
    count: u8,
    body: &[u8],
    out: Option<&mut Vec<RtcpPacket>>,
) -> Result<(), RtpError> {
    let w = |i: usize| u32::from_be_bytes(body[i..i + 4].try_into().unwrap());
    let n = count as usize;
    let packet = match pt {
        PT_SR => {
            if body.len() < 24 + 24 * n {
                return Err(RtpError::Rtcp("sr length"));
            }
            if out.is_none() {
                return Ok(());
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
            if out.is_none() {
                return Ok(());
            }
            RtcpPacket::ReceiverReport {
                ssrc: w(0),
                reports: (0..n).map(|i| read_block(&body[4 + 24 * i..])).collect(),
            }
        }
        PT_SDES => {
            let mut chunks = Vec::new();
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
                    if out.is_some() {
                        items.push((t, v.to_vec()));
                    }
                    i += 2 + l;
                }
                if i > body.len() {
                    return Err(RtpError::Rtcp("sdes padding"));
                }
                if out.is_some() {
                    chunks.push((ssrc, items));
                }
            }
            RtcpPacket::Sdes { chunks }
        }
        PT_BYE => {
            if body.len() < 4 * n {
                return Err(RtpError::Rtcp("bye length"));
            }
            let reason = match body.get(4 * n) {
                Some(&l) => Some(
                    body.get(4 * n + 1..4 * n + 1 + l as usize)
                        .ok_or(RtpError::Rtcp("bye reason"))?,
                ),
                None => None,
            };
            if out.is_none() {
                return Ok(());
            }
            let sources = (0..n).map(|i| w(4 * i)).collect();
            let reason = reason.map(<[u8]>::to_vec);
            RtcpPacket::Bye { sources, reason }
        }
        PT_APP => {
            if body.len() < 8 {
                return Err(RtpError::Rtcp("app length"));
            }
            if out.is_none() {
                return Ok(());
            }
            RtcpPacket::App {
                subtype: count,
                ssrc: w(0),
                name: body[4..8].try_into().unwrap(),
                data: body[8..].to_vec(),
            }
        }
        192..=223 if out.is_none() => return Ok(()),
        192..=223 => RtcpPacket::Other {
            packet_type: pt,
            count,
            body: body.to_vec(),
        },
        _ => return Err(RtpError::Rtcp("not an RTCP packet type")),
    };
    if let Some(out) = out {
        out.push(packet);
    }
    Ok(())
}

/// Convert a monotonic millisecond timestamp into an RFC 3550 64-bit NTP timestamp
/// whose middle 32 bits advance in exact 1/65536 s units.
pub fn ntp_from_monotonic_ms(now_ms: u64) -> u64 {
    let secs = (now_ms / 1_000) as u32;
    let frac_ms = now_ms % 1_000;
    let frac = ((frac_ms << 32) / 1_000) as u32;
    ((secs as u64) << 32) | (frac as u64)
}

/// Compute end-to-end RTT in ms from an RTCP Report Block's `last_sr` and
/// `delay_since_last_sr` fields using the same monotonic origin as [`ntp_from_monotonic_ms`].
/// Returns `None` when `last_sr == 0`, the sample wraps negative, or RTT exceeds 10 s.
pub fn rtt_ms_from_rr(now_ms: u64, last_sr: u32, dlsr: u32) -> Option<u32> {
    if last_sr == 0 {
        return None;
    }
    let now_compact = ((ntp_from_monotonic_ms(now_ms) >> 16) & 0xffff_ffff) as u32;
    let rtt_q16 = now_compact.wrapping_sub(last_sr).wrapping_sub(dlsr);
    if rtt_q16 >= 0x8000_0000 {
        return None;
    }
    let rtt_ms = ((rtt_q16 as u64 * 1_000) >> 16) as u32;
    (rtt_ms <= 10_000).then_some(rtt_ms)
}

/// Append an RFC 3550 Sender Report (`PT_SR`, 28 bytes with zero report blocks).
pub fn write_sender_report(
    ssrc: u32,
    ntp: u64,
    rtp_timestamp: u32,
    packet_count: u32,
    octet_count: u32,
    out: &mut Vec<u8>,
) {
    out.push(0x80);
    out.push(PT_SR);
    out.extend_from_slice(&6u16.to_be_bytes());
    out.extend_from_slice(&ssrc.to_be_bytes());
    out.extend_from_slice(&ntp.to_be_bytes());
    out.extend_from_slice(&rtp_timestamp.to_be_bytes());
    out.extend_from_slice(&packet_count.to_be_bytes());
    out.extend_from_slice(&octet_count.to_be_bytes());
}

/// Append an RFC 3550 Receiver Report (`PT_RR`) with up to 31 report blocks.
pub fn write_receiver_report(ssrc: u32, reports: &[ReportBlock], out: &mut Vec<u8>) {
    let blocks = &reports[..reports.len().min(31)];
    let words = (1 + blocks.len() * 6) as u16;
    out.push(0x80 | blocks.len() as u8);
    out.push(PT_RR);
    out.extend_from_slice(&words.to_be_bytes());
    out.extend_from_slice(&ssrc.to_be_bytes());
    for b in blocks {
        out.extend_from_slice(&b.ssrc.to_be_bytes());
        let lost = (b.cumulative_lost.clamp(-0x80_0000, 0x7f_ffff) as u32) & 0x00ff_ffff;
        out.extend_from_slice(&(((b.fraction_lost as u32) << 24) | lost).to_be_bytes());
        out.extend_from_slice(&b.extended_highest_seq.to_be_bytes());
        out.extend_from_slice(&b.jitter.to_be_bytes());
        out.extend_from_slice(&b.last_sr.to_be_bytes());
        out.extend_from_slice(&b.delay_since_last_sr.to_be_bytes());
    }
}

/// Generic NACK (RFC 4585 §6.2.1): append a compound of an empty RR and one Generic NACK for `seqs`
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
/// compound. Stops at the first malformed packet.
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

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;

    /// An empty RR from `ssrc`.
    fn rr(ssrc: u32) -> Vec<u8> {
        let mut out = vec![0x80, PT_RR, 0, 1];
        out.extend_from_slice(&ssrc.to_be_bytes());
        out
    }

    #[test]
    fn write_sender_report_and_rtt_roundtrip() {
        let send_ms = 12_345u64;
        let ntp = ntp_from_monotonic_ms(send_ms);
        let mut wire = Vec::new();
        write_sender_report(0x1122_3344, ntp, 48_000, 100, 6_400, &mut wire);
        assert_eq!(wire.len(), 28);
        assert_eq!(
            parse_compound(&wire).unwrap(),
            [RtcpPacket::SenderReport {
                ssrc: 0x1122_3344,
                ntp,
                rtp_timestamp: 48_000,
                packet_count: 100,
                octet_count: 6_400,
                reports: vec![],
            }]
        );

        let last_sr = ((ntp >> 16) & 0xffff_ffff) as u32;
        let dlsr = ((25u64 << 16) / 1_000) as u32; // 25 ms at receiver
        let rtt = rtt_ms_from_rr(send_ms + 85, last_sr, dlsr).unwrap();
        assert!((58..=62).contains(&rtt), "expected ~60 ms RTT, got {rtt}");
        assert_eq!(rtt_ms_from_rr(send_ms + 85, 0, dlsr), None);
        // Wrapped negative / stale future timestamp rejected.
        assert_eq!(rtt_ms_from_rr(send_ms + 10, last_sr, dlsr), None);
        // Unreasonably huge RTT (>10 s) rejected.
        assert_eq!(rtt_ms_from_rr(send_ms + 12_000, last_sr, 0), None);
    }

    #[test]
    fn write_receiver_report_roundtrips_with_parse_compound() {
        let blocks = [ReportBlock {
            ssrc: 0x1122_3344,
            fraction_lost: 17,
            cumulative_lost: -2,
            extended_highest_seq: 70_001,
            jitter: 120,
            last_sr: 0x0102_0304,
            delay_since_last_sr: 55,
        }];
        let mut wire = Vec::new();
        write_receiver_report(0x9988_7766, &blocks, &mut wire);
        assert_eq!(
            parse_compound(&wire).unwrap(),
            [RtcpPacket::ReceiverReport {
                ssrc: 0x9988_7766,
                reports: blocks.to_vec(),
            }]
        );
    }

    #[test]
    fn parses_every_packet_type() {
        #[rustfmt::skip]
        let wire = [
            // SR with one report block.
            0x81, PT_SR, 0, 12,  0, 0, 0, 1,  1, 2, 3, 4,  5, 6, 7, 8,
            0, 0, 3, 0xc0,  0, 0, 0, 2,  0, 0, 0, 100,
            0, 0, 0, 9,  12, 0xff, 0xff, 0xfd,  0, 1, 0x11, 0x70,
            0, 0, 0, 44,  0, 0, 0, 5,  0, 0, 0, 6,
            // SDES with a CNAME and padding.
            0x81, PT_SDES, 0, 3,  0, 0, 0, 1,  1, 5, b'c', b'_',  b'a', b'b', b'c', 0,
            // APP.
            0x80, PT_APP, 0, 3,  0, 0, 0, 1,  b'N', b'A', b'M', b'E',  1, 2, 3, 4,
            // BYE with a reason.
            0x81, PT_BYE, 0, 3,  0, 0, 0, 1,  5, b'l', b'e', b'a',  b'v', b'e', 0, 0,
        ];
        assert_eq!(
            parse_compound(&wire).unwrap(),
            [
                RtcpPacket::SenderReport {
                    ssrc: 1,
                    ntp: 0x0102_0304_0506_0708,
                    rtp_timestamp: 960,
                    packet_count: 2,
                    octet_count: 100,
                    reports: vec![ReportBlock {
                        ssrc: 9,
                        fraction_lost: 12,
                        cumulative_lost: -3,
                        extended_highest_seq: 70_000,
                        jitter: 44,
                        last_sr: 5,
                        delay_since_last_sr: 6,
                    }],
                },
                RtcpPacket::Sdes {
                    chunks: vec![(1, vec![(1, b"c_abc".to_vec())])],
                },
                RtcpPacket::App {
                    subtype: 0,
                    ssrc: 1,
                    name: *b"NAME",
                    data: vec![1, 2, 3, 4],
                },
                RtcpPacket::Bye {
                    sources: vec![1],
                    reason: Some(b"leave".to_vec()),
                },
            ]
        );
        assert!(
            parse_compound(&wire[68..]).is_err(),
            "a compound starts with SR or RR"
        );
    }

    #[test]
    fn rejects_invalid_compound() {
        assert!(parse_compound(&rr(1)).is_ok());
        let mut bad = rr(1);
        bad[3] = 9; // length beyond buffer
        assert_eq!(parse_compound(&bad), Err(RtpError::Truncated));
        let mut bad = rr(1);
        bad[0] |= 1; // claims one report block
        assert!(parse_compound(&bad).is_err());
        assert!(parse_compound(&[]).is_err());
    }

    #[test]
    fn nack_roundtrip() {
        for (seqs, pairs) in [
            (vec![5u16], 1),
            // 65534 covers its wrapped neighbours up to 14, 16 away.
            (vec![65534, 65535, 0, 3, 14, 40], 2),
            ((100..140).collect(), 3),
            (vec![9, 3, 3, 7], 2),
        ] {
            let mut wire = Vec::new();
            write_nack_compound(7, 77, &seqs, &mut wire);
            assert_eq!(wire.len(), 8 + 12 + 4 * pairs, "{seqs:?}");
            assert!(matches!(
                parse_compound(&wire).unwrap()[..],
                [
                    RtcpPacket::ReceiverReport { ssrc: 7, .. },
                    RtcpPacket::Other {
                        packet_type: PT_RTPFB,
                        count: 1,
                        ..
                    }
                ]
            ));
            let mut want: Vec<_> = seqs.iter().map(|&s| (77, s)).collect();
            want.sort_unstable();
            want.dedup();
            let mut got = Vec::new();
            for_each_nack(&wire, |m, s| got.push((m, s)));
            got.sort_unstable();
            assert_eq!(got, want);
        }
        for_each_nack(&[0x81, PT_RTPFB, 0, 9], |_, _| panic!("truncated packet"));
    }

    #[test]
    fn for_each_nack_strips_validated_padding_and_advances_compound() {
        // Leading RR so the compound is valid per RFC 3550 A.2.
        let mut pkt = rr(1);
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
        non_last.extend_from_slice(&rr(2));
        let mut non_last_got = Vec::new();
        for_each_nack(&non_last, |m, s| non_last_got.push((m, s)));
        assert!(non_last_got.is_empty());
    }
}
