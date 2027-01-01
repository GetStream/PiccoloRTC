//! RTP sender state for one source epoch (RFC 3550, RFC 7587 timing).

use media_rtp::rtp::RtpHeader;

use crate::FRAME_TS;

/// Sender-side RTP state. A new instance is created for every source epoch (new SSRC);
/// sequence and timestamp start at random values (RFC 3550 §5.1).
pub struct Packetizer {
    pub ssrc: u32,
    pub payload_type: u8,
    pub source_epoch: u32,
    seq: u16,
    ts: u32,
    in_silence: bool,
}

impl Packetizer {
    /// New source epoch with caller-chosen initial sequence number and timestamp
    /// (must be random, RFC 3550 §5.1).
    pub fn new(ssrc: u32, payload_type: u8, source_epoch: u32, seq: u16, ts: u32) -> Self {
        Packetizer {
            ssrc,
            payload_type,
            source_epoch,
            seq,
            ts,
            in_silence: true,
        }
    }

    /// Advance the media clock by one 20 ms frame without sending (DTX gap, mute, drop).
    pub fn skip_frame(&mut self) {
        self.skip_samples(FRAME_TS as u32);
    }

    /// Advance the media clock by `samples` without sending and mark the next packet.
    pub fn skip_samples(&mut self, samples: u32) {
        self.ts = self.ts.wrapping_add(samples);
        self.in_silence = true;
    }

    /// Mark the packetizer as entering silence so the next sent packet sets the marker bit.
    pub fn set_silence(&mut self) {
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
    pub fn commit(&mut self, dtx: bool) {
        self.commit_samples(FRAME_TS as u32, dtx);
    }

    /// Record a sent packet advancing the media clock by `samples`.
    pub fn commit_samples(&mut self, samples: u32, dtx: bool) {
        self.seq = self.seq.wrapping_add(1);
        self.ts = self.ts.wrapping_add(samples);
        self.in_silence = dtx;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeline_and_marker() {
        let mut p = Packetizer::new(5, 96, 1, 0xfff0, 0xffff_ff00);
        let h0 = p.next_header();
        assert!(h0.marker);
        p.commit(false);
        let h1 = p.next_header();
        assert!(!h1.marker);
        assert_eq!(h1.sequence, h0.sequence.wrapping_add(1));
        assert_eq!(h1.timestamp, h0.timestamp.wrapping_add(960));
        p.commit(true); // DTX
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
