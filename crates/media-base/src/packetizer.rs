//! RTP sender state for one source epoch (RFC 3550, RFC 7587 timing).

use media_rtp::rtcp::{ntp_from_unix, RtcpPacket, SDES_CNAME};
use media_rtp::rtp::RtpHeader;

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::FRAME_TS;

/// Sender-side RTP state. A new instance is created for every source epoch (new SSRC);
/// sequence and timestamp start at random values (RFC 3550 §5.1).
pub struct Packetizer {
    pub ssrc: u32,
    pub payload_type: u8,
    pub source_epoch: u32,
    pub cname: String,
    seq: u16,
    ts: u32,
    in_silence: bool,
    pub packets: u32,
    pub octets: u32,
    last_sent_ts: u32,
}

/// Fields of the next RTP packet, needed before encryption (SFrame metadata binding).
#[derive(Debug, Clone)]
pub struct NextPacket {
    pub header: RtpHeader,
}

impl Packetizer {
    /// New source epoch with random initial sequence number and timestamp.
    #[cfg(feature = "rand")]
    pub fn new(ssrc: u32, payload_type: u8, source_epoch: u32, cname: String) -> Self {
        Self::with_initial(
            ssrc,
            payload_type,
            source_epoch,
            cname,
            rand::random(),
            rand::random(),
        )
    }

    /// New source epoch with caller-chosen initial sequence number and timestamp
    /// (must be random, RFC 3550 §5.1; `no_std` callers draw them from the OS).
    pub fn with_initial(
        ssrc: u32,
        payload_type: u8,
        source_epoch: u32,
        cname: String,
        seq: u16,
        ts: u32,
    ) -> Self {
        Packetizer {
            ssrc,
            payload_type,
            source_epoch,
            cname,
            seq,
            ts,
            in_silence: true,
            packets: 0,
            octets: 0,
            last_sent_ts: 0,
        }
    }

    /// Advance the media clock by one 20 ms frame without sending (DTX gap, mute, drop).
    pub fn skip_frame(&mut self) {
        self.ts = self.ts.wrapping_add(FRAME_TS as u32);
        self.in_silence = true;
    }

    /// Header for the frame at the current media clock; marker set on talkspurt start.
    /// Call [`Packetizer::commit`] after sending, or [`Packetizer::skip_frame`] if not sent.
    pub fn next_header(&self) -> RtpHeader {
        RtpHeader {
            marker: self.in_silence,
            payload_type: self.payload_type,
            sequence: self.seq,
            timestamp: self.ts,
            ssrc: self.ssrc,
            ..Default::default()
        }
    }

    /// Record a sent packet. `dtx` marks an Opus DTX frame: the next voiced frame starts
    /// a new talkspurt.
    pub fn commit(&mut self, payload_len: usize, dtx: bool) {
        self.last_sent_ts = self.ts;
        self.seq = self.seq.wrapping_add(1);
        self.ts = self.ts.wrapping_add(FRAME_TS as u32);
        self.packets = self.packets.wrapping_add(1);
        self.octets = self.octets.wrapping_add(payload_len as u32);
        self.in_silence = dtx;
    }

    /// Sender report + SDES CNAME compound, mapping the current media clock to wall time.
    pub fn sender_report(&self, wall: core::time::Duration) -> Vec<RtcpPacket> {
        vec![
            RtcpPacket::SenderReport {
                ssrc: self.ssrc,
                ntp: ntp_from_unix(wall),
                rtp_timestamp: self.ts,
                packet_count: self.packets,
                octet_count: self.octets,
                reports: vec![],
            },
            RtcpPacket::Sdes {
                chunks: vec![(
                    self.ssrc,
                    vec![(SDES_CNAME, self.cname.as_bytes().to_vec())],
                )],
            },
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeline_and_marker() {
        let mut p = Packetizer::with_initial(5, 96, 1, "c".into(), 0xfff0, 0xffff_ff00);
        let h0 = p.next_header();
        assert!(h0.marker);
        p.commit(50, false);
        let h1 = p.next_header();
        assert!(!h1.marker);
        assert_eq!(h1.sequence, h0.sequence.wrapping_add(1));
        assert_eq!(h1.timestamp, h0.timestamp.wrapping_add(960));
        p.commit(2, true); // DTX
        p.skip_frame();
        p.skip_frame();
        let h2 = p.next_header();
        assert!(h2.marker, "talkspurt start after DTX");
        assert_eq!(
            h2.sequence,
            h1.sequence.wrapping_add(1),
            "sequence contiguous across silence"
        );
        assert_eq!(
            h2.timestamp,
            h1.timestamp.wrapping_add(3 * 960),
            "timestamp advances through silence"
        );
    }
}
