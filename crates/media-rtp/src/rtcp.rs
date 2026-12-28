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

fn read_block(b: &[u8; 24]) -> ReportBlock {
    let words = b.as_chunks::<4>().0;
    ReportBlock {
        ssrc: u32::from_be_bytes(words[0]),
        fraction_lost: b[4],
        cumulative_lost: (i32::from_be_bytes(words[1]) << 8) >> 8,
        extended_highest_seq: u32::from_be_bytes(words[2]),
        jitter: u32::from_be_bytes(words[3]),
        last_sr: u32::from_be_bytes(words[4]),
        delay_since_last_sr: u32::from_be_bytes(words[5]),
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
        self.blocks.as_chunks::<24>().0.iter().map(read_block)
    }
}

/// Validate the entire compound once before delivering SR/RR reports and Generic NACKs
/// in a single dispatch pass.
pub fn for_each_feedback(
    buf: &[u8],
    mut on_report: impl FnMut(Report<'_>),
    mut on_nack: impl FnMut(u32, u16),
) -> Result<(), RtpError> {
    validate_feedback(buf)?;
    walk_packets(buf, true, |pt, count, body| {
        match pt {
            PT_SR | PT_RR => {
                let start = if pt == PT_SR { 24 } else { 4 };
                on_report(Report {
                    ssrc: u32::from_be_bytes([body[0], body[1], body[2], body[3]]),
                    last_sr: (pt == PT_SR)
                        .then(|| u32::from_be_bytes([body[6], body[7], body[8], body[9]])),
                    blocks: &body[start..start + 24 * count as usize],
                });
            }
            PT_RTPFB if count == 1 => {
                let words = body.as_chunks::<4>().0;
                let media = u32::from_be_bytes(words[1]);
                for &[a, b, c, d] in &words[2..] {
                    let pid = u16::from_be_bytes([a, b]);
                    let mut blp = u16::from_be_bytes([c, d]);
                    on_nack(media, pid);
                    while blp != 0 {
                        on_nack(media, pid.wrapping_add(blp.trailing_zeros() as u16 + 1));
                        blp &= blp - 1;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    })
}

/// Validate a compound or reduced-size RTCP feedback packet without allocating.
pub fn validate_feedback(buf: &[u8]) -> Result<(), RtpError> {
    walk_packets(buf, true, |pt, count, body| {
        parse_one(pt, count, body, None)
    })
}

fn walk_packets(
    buf: &[u8],
    feedback: bool,
    mut visit: impl FnMut(u8, u8, &[u8]) -> Result<(), RtpError>,
) -> Result<(), RtpError> {
    let mut remaining = buf;
    while !remaining.is_empty() {
        let (&[b0, pt, hi, lo], tail) = remaining.split_first_chunk().ok_or(RtpError::Truncated)?;
        if b0 >> 6 != 2 {
            return Err(RtpError::Version);
        }
        let count = b0 & 0x1f;
        let bytes = 4 * u16::from_be_bytes([hi, lo]) as usize;
        let (mut body, next) = tail.split_at_checked(bytes).ok_or(RtpError::Truncated)?;
        if b0 & 0x20 != 0 {
            if !next.is_empty() {
                return Err(RtpError::Padding);
            }
            let p = *body.last().ok_or(RtpError::Padding)? as usize;
            if p == 0 || p % 4 != 0 || p > body.len() {
                return Err(RtpError::Padding);
            }
            body = &body[..body.len() - p];
        }
        if remaining.len() == buf.len()
            && pt != PT_SR
            && pt != PT_RR
            && !(feedback && matches!(pt, PT_RTPFB | PT_PSFB))
        {
            return Err(RtpError::Rtcp("compound must start with SR or RR"));
        }
        if matches!(pt, PT_RTPFB | PT_PSFB) && body.len() < 8 {
            return Err(RtpError::Rtcp("feedback length"));
        }
        if pt == PT_PSFB && count == 1 && body.len() != 8 {
            return Err(RtpError::Rtcp("pli length"));
        }
        if pt == PT_RTPFB && count == 1 && body.len() < 12 {
            return Err(RtpError::Rtcp("nack length"));
        }
        visit(pt, count, body)?;
        remaining = next;
    }
    if buf.is_empty() {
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
    let words = body.as_chunks::<4>().0;
    let w = |i: usize| u32::from_be_bytes(words[i]);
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
                ntp: ((w(1) as u64) << 32) | w(2) as u64,
                rtp_timestamp: w(3),
                packet_count: w(4),
                octet_count: w(5),
                reports: body[24..24 + 24 * n]
                    .as_chunks::<24>()
                    .0
                    .iter()
                    .map(read_block)
                    .collect(),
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
                reports: body[4..4 + 24 * n]
                    .as_chunks::<24>()
                    .0
                    .iter()
                    .map(read_block)
                    .collect(),
            }
        }
        PT_SDES => {
            let mut chunks = Vec::new();
            let mut i = 0;
            for _ in 0..n {
                if i + 4 > body.len() {
                    return Err(RtpError::Rtcp("sdes chunk"));
                }
                let ssrc = w(i / 4);
                i += 4;
                let mut items = Vec::new();
                loop {
                    let t = *body.get(i).ok_or(RtpError::Rtcp("sdes item"))?;
                    if t == 0 {
                        i += 1;
                        let end = i.next_multiple_of(4);
                        if body[i..end].iter().any(|&v| v != 0) {
                            return Err(RtpError::Rtcp("sdes padding"));
                        }
                        i = end;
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
                if out.is_some() {
                    chunks.push((ssrc, items));
                }
            }
            if i != body.len() {
                return Err(RtpError::Rtcp("sdes length"));
            }
            RtcpPacket::Sdes { chunks }
        }
        PT_BYE => {
            if body.len() < 4 * n {
                return Err(RtpError::Rtcp("bye length"));
            }
            let reason = match body.get(4 * n) {
                Some(&l) => {
                    let start = 4 * n + 1;
                    let end = start + l as usize;
                    if end.next_multiple_of(4) != body.len() || body[end..].iter().any(|&v| v != 0)
                    {
                        return Err(RtpError::Rtcp("bye reason"));
                    }
                    Some(&body[start..end])
                }
                None => None,
            };
            if out.is_none() {
                return Ok(());
            }
            let sources = (0..n).map(w).collect();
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
                name: words[1],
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

/// Append an empty RR followed by Generic NACKs for `seqs` (RFC 4585).
/// Ascending input packs into the fewest PID and BLP pairs.
pub fn write_nack_compound(sender: u32, media: u32, seqs: &[u16], out: &mut Vec<u8>) {
    out.extend_from_slice(&[0x80, PT_RR, 0, 1]);
    out.extend_from_slice(&sender.to_be_bytes());
    // Two SSRC words precede the PID/BLP pairs in each feedback packet.
    for batch in seqs.chunks(u16::MAX as usize - 2) {
        let start = out.len();
        out.extend_from_slice(&[0x81, PT_RTPFB, 0, 0]);
        out.extend_from_slice(&sender.to_be_bytes());
        out.extend_from_slice(&media.to_be_bytes());
        let mut remaining = batch;
        while let Some((&pid, rest)) = remaining.split_first() {
            remaining = rest;
            let mut blp = 0u16;
            while let Some((&seq, rest)) = remaining.split_first() {
                match seq.wrapping_sub(pid) {
                    0 => {}
                    d @ 1..=16 => blp |= 1 << (d - 1),
                    _ => break,
                }
                remaining = rest;
            }
            out.extend_from_slice(&pid.to_be_bytes());
            out.extend_from_slice(&blp.to_be_bytes());
        }
        let words = ((out.len() - start) / 4 - 1) as u16;
        out[start + 2..start + 4].copy_from_slice(&words.to_be_bytes());
    }
}

/// Call `f(media_ssrc, seq)` for every sequence number in the Generic NACKs of an RTCP
/// compound. Invalid compounds deliver no feedback.
pub fn for_each_nack(compound: &[u8], f: impl FnMut(u32, u16)) {
    let _ = for_each_feedback(compound, |_| {}, f);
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
        // Generic NACK (FMT=1, PT=205) with P=1, 1 real FCI entry (pid=100, blp=1 -> 101),
        // followed by 4 bytes of padding [0x00, 0x00, 0x00, 0x04] (20 bytes total).
        // Length = (20 / 4) - 1 = 4 words.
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

    #[test]
    fn rejects_unclaimed_words_and_bad_alignment() {
        for tail in [
            &[0xa0, PT_RR, 0, 2, 0, 0, 0, 1, 0, 0, 0, 1][..],
            &[0x80, PT_SDES, 0, 1, 0, 0, 0, 0],
            &[0x81, PT_SDES, 0, 2, 0, 0, 0, 1, 0, 0, 1, 0],
            &[0x81, PT_BYE, 0, 2, 0, 0, 0, 1, 0, 0, 1, 0],
        ] {
            let mut wire = rr(1);
            wire.extend_from_slice(tail);
            assert!(parse_compound(&wire).is_err(), "{tail:?}");
        }
    }

    #[test]
    fn malformed_tail_suppresses_nacks() {
        let mut wire = Vec::new();
        write_nack_compound(1, 2, &[3], &mut wire);
        wire.push(0);
        for_each_nack(&wire, |_, _| panic!("invalid compound"));
        assert!(for_each_feedback(
            &wire,
            |_| panic!("invalid compound report"),
            |_, _| panic!("invalid compound nack"),
        )
        .is_err());
    }

    #[test]
    fn for_each_feedback_dispatches_reports_and_nacks() {
        let mut wire = Vec::new();
        let blocks = [ReportBlock {
            ssrc: 42,
            fraction_lost: 5,
            cumulative_lost: 1,
            extended_highest_seq: 100,
            jitter: 12,
            last_sr: 0,
            delay_since_last_sr: 0,
        }];
        write_receiver_report(7, &blocks, &mut wire);
        write_nack_compound(7, 42, &[10, 12], &mut wire);
        let mut seen_reports = Vec::new();
        let mut seen_nacks = Vec::new();
        for_each_feedback(
            &wire,
            |r| {
                for b in r.blocks() {
                    seen_reports.push((r.ssrc, b.ssrc, b.fraction_lost));
                }
            },
            |m, s| seen_nacks.push((m, s)),
        )
        .unwrap();
        assert_eq!(seen_reports, vec![(7, 42, 5)]);
        assert_eq!(seen_nacks, vec![(42, 10), (42, 12)]);
    }

    #[test]
    fn nack_length_never_truncates() {
        for seqs in [vec![], (0..65536).map(|i| (i * 17) as u16).collect()] {
            let mut wire = Vec::new();
            write_nack_compound(1, 2, &seqs, &mut wire);
            assert!(parse_compound(&wire).is_ok());
            let mut count = 0;
            for_each_nack(&wire, |_, _| count += 1);
            assert_eq!(count, seqs.len());
        }
    }

    #[test]
    fn accepts_sr_and_rr_profile_extensions_without_parsing_them_as_blocks() {
        // SR with 0 report blocks + 4 bytes of profile-specific extension.
        let mut sr = Vec::new();
        write_sender_report(0x1122_3344, 0, 0, 0, 0, &mut sr);
        sr[3] = 7;
        sr.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let parsed = parse_compound(&sr).unwrap();
        assert!(matches!(
            &parsed[..],
            [RtcpPacket::SenderReport { reports, .. }] if reports.is_empty()
        ));
        let mut block_count = 0usize;
        for_each_feedback(
            &sr,
            |r| block_count += r.blocks().count(),
            |_, _| panic!("unexpected nack"),
        )
        .unwrap();
        assert_eq!(block_count, 0);

        // RR with 0 report blocks + 24 bytes of profile-specific extension.
        let mut rr_ext = vec![0x80, PT_RR, 0, 7];
        rr_ext.extend_from_slice(&0x5566_7788u32.to_be_bytes());
        rr_ext.extend_from_slice(&[0xaa; 24]);
        let parsed_rr = parse_compound(&rr_ext).unwrap();
        assert!(matches!(
            &parsed_rr[..],
            [RtcpPacket::ReceiverReport { reports, .. }] if reports.is_empty()
        ));
        for_each_feedback(
            &rr_ext,
            |r| block_count += r.blocks().count(),
            |_, _| panic!("unexpected nack"),
        )
        .unwrap();
        assert_eq!(block_count, 0);
    }

    #[test]
    fn reduced_size_psfb_accepted_for_feedback_only() {
        // Reduced-size PLI (FMT=1, PT=206, length=2 words).
        let mut pli = vec![0x81, PT_PSFB, 0, 2];
        pli.extend_from_slice(&1u32.to_be_bytes());
        pli.extend_from_slice(&2u32.to_be_bytes());
        assert!(parse_compound(&pli).is_err());
        assert!(validate_feedback(&pli).is_ok());
        assert!(matches!(
            &parse_feedback(&pli).unwrap()[..],
            [RtcpPacket::Other {
                packet_type: PT_PSFB,
                count: 1,
                ..
            }]
        ));
    }
}
