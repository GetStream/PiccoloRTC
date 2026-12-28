//! Per-source receive statistics (RFC 3550 A.1, A.3, A.8).

use crate::rtcp::ReportBlock;

const RTP_SEQ_MOD: u32 = 1 << 16;
const MAX_DROPOUT: u16 = 3000;
const MAX_MISORDER: u16 = 100;
const MIN_SEQUENTIAL: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqUpdate {
    /// Valid packet; extended sequence number.
    Valid(u64),
    /// Probation: not yet counted as valid.
    Probation,
    /// Duplicate or old (within misorder window); extended sequence number.
    Reordered(u64),
    /// Large jump; treated as invalid until a second sequential packet confirms a restart.
    BadJump,
    /// Confirmed source sequence restart; new extended sequence number.
    Restart(u64),
}

/// RFC 3550 A.1 source sequence state, extended with 64-bit sequence numbers.
#[derive(Debug, Clone)]
pub struct SourceStats {
    max_seq: u16,
    cycles: u64,
    base_seq: u64,
    bad_seq: Option<u16>,
    probation: u32,
    pub received: u64,
    expected_prior: u64,
    received_prior: u64,
    /// RFC 3550 A.8 interarrival jitter, in timestamp units, scaled by 16.
    jitter_q4: u64,
    transit: Option<i32>,
    pub last_sr_middle: u32,
    pub last_sr_arrival_ms: Option<u64>,
}

impl SourceStats {
    pub fn new(seq: u16) -> Self {
        Self {
            max_seq: seq.wrapping_sub(1),
            cycles: 0,
            base_seq: 0,
            bad_seq: None,
            probation: MIN_SEQUENTIAL,
            received: 0,
            expected_prior: 0,
            received_prior: 0,
            jitter_q4: 0,
            transit: None,
            last_sr_middle: 0,
            last_sr_arrival_ms: None,
        }
    }

    fn init(&mut self, seq: u16) {
        self.base_seq = seq as u64;
        self.max_seq = seq;
        self.bad_seq = None;
        self.cycles = 0;
        self.received = 0;
        self.received_prior = 0;
        self.expected_prior = 0;
    }

    pub fn extended_max(&self) -> u64 {
        self.cycles + self.max_seq as u64
    }

    /// Extend a 16-bit sequence relative to the current max.
    pub fn extend(&self, seq: u16) -> u64 {
        let ext = self.extended_max();
        let delta = seq.wrapping_sub(self.max_seq) as i16 as i64;
        (ext as i64 + delta).max(0) as u64
    }

    pub fn update_seq(&mut self, seq: u16) -> SeqUpdate {
        let udelta = seq.wrapping_sub(self.max_seq);
        if self.probation > 0 {
            if seq == self.max_seq.wrapping_add(1) {
                self.probation -= 1;
                self.max_seq = seq;
                if self.probation == 0 {
                    self.init(seq);
                    if seq == 0 {
                        // Probation ran across 65535 -> 0: keep counting up from the
                        // probation packets' extended numbers (extend() gave 65535).
                        self.cycles = RTP_SEQ_MOD as u64;
                        self.base_seq = self.cycles;
                    }
                    self.received += 1;
                    return SeqUpdate::Valid(self.extended_max());
                }
            } else {
                self.probation = MIN_SEQUENTIAL - 1;
                self.max_seq = seq;
            }
            return SeqUpdate::Probation;
        }
        let restart = self.bad_seq.take() == Some(seq);
        if udelta == 0 || udelta as u32 > RTP_SEQ_MOD - MAX_MISORDER as u32 {
            self.received += 1;
            return SeqUpdate::Reordered(self.extend(seq));
        }
        if udelta < MAX_DROPOUT {
            if seq < self.max_seq {
                self.cycles += RTP_SEQ_MOD as u64;
            }
            self.max_seq = seq;
        } else if restart {
            self.init(seq);
            self.transit = None;
            self.jitter_q4 = 0;
            self.received += 1;
            return SeqUpdate::Restart(self.extended_max());
        } else {
            self.bad_seq = Some(seq.wrapping_add(1));
            return SeqUpdate::BadJump;
        }
        self.received += 1;
        SeqUpdate::Valid(self.extended_max())
    }

    /// Update interarrival jitter. `arrival` is in RTP timestamp units of the local clock.
    pub fn update_jitter(&mut self, rtp_ts: u32, arrival: u32) {
        let transit = arrival.wrapping_sub(rtp_ts) as i32;
        if let Some(prev) = self.transit {
            let d = transit.wrapping_sub(prev).unsigned_abs() as u64;
            // J += (|D| - J) / 16, kept in Q4.
            self.jitter_q4 = self.jitter_q4 + d - ((self.jitter_q4 + 8) >> 4);
        }
        self.transit = Some(transit);
    }

    pub fn jitter(&self) -> u32 {
        (self.jitter_q4 >> 4) as u32
    }

    pub fn expected(&self) -> u64 {
        if self.probation > 0 {
            return 0;
        }
        self.extended_max().saturating_sub(self.base_seq) + 1
    }

    pub fn cumulative_lost(&self) -> i64 {
        self.expected() as i64 - self.received as i64
    }

    /// Build a report block and roll the interval counters (RFC 3550 A.3).
    pub fn report_block(&mut self, ssrc: u32, now_ms: u64) -> ReportBlock {
        let expected = self.expected();
        let expected_interval = expected - self.expected_prior;
        let received_interval = self.received - self.received_prior;
        self.expected_prior = expected;
        self.received_prior = self.received;
        let lost_interval = expected_interval as i64 - received_interval as i64;
        let fraction_lost = if expected_interval == 0 || lost_interval <= 0 {
            0
        } else {
            ((lost_interval << 8) / expected_interval as i64).min(255) as u8
        };
        let dlsr = match self.last_sr_arrival_ms {
            Some(t) => (crate::rtcp::ntp_from_monotonic_ms(now_ms.saturating_sub(t)) >> 16) as u32,
            None => 0,
        };
        ReportBlock {
            ssrc,
            fraction_lost,
            cumulative_lost: self.cumulative_lost().clamp(-0x80_0000, 0x7f_ffff) as i32,
            extended_highest_seq: self.extended_max() as u32,
            jitter: self.jitter(),
            last_sr: self.last_sr_middle,
            delay_since_last_sr: dlsr,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid(s: &mut SourceStats, seq: u16) -> u64 {
        match s.update_seq(seq) {
            SeqUpdate::Valid(e) => e,
            other => panic!("seq {seq}: {other:?}"),
        }
    }

    #[test]
    fn wrap_and_loss() {
        let mut s = SourceStats::new(65530);
        assert_eq!(s.update_seq(65530), SeqUpdate::Probation);
        let e0 = valid(&mut s, 65531);
        for (i, seq) in (65532u16..=65535).chain(0..10).enumerate() {
            assert_eq!(valid(&mut s, seq), e0 + 1 + i as u64);
        }
        assert_eq!(s.extended_max(), 65536 + 9);
        valid(&mut s, 15); // lose 10..=14
        let rb = s.report_block(1, 0);
        assert_eq!(rb.cumulative_lost, 5);
        assert_eq!(rb.extended_highest_seq, 65536 + 15);
        assert!(rb.fraction_lost > 0);
        assert!(matches!(s.update_seq(12), SeqUpdate::Reordered(e) if e == 65536 + 12));
        assert_eq!(s.cumulative_lost(), 4);
    }

    #[test]
    fn probation_across_wrap_keeps_counting_up() {
        let mut s = SourceStats::new(65535);
        assert_eq!(s.update_seq(65535), SeqUpdate::Probation);
        assert_eq!(s.extend(65535), 65535);
        assert_eq!(valid(&mut s, 0), 65536);
        assert_eq!(valid(&mut s, 1), 65537);
        assert_eq!(s.expected(), 2);
        assert_eq!(s.cumulative_lost(), 0);
    }

    #[test]
    fn restart_after_jump() {
        let mut s = SourceStats::new(100);
        s.update_seq(100);
        valid(&mut s, 101);
        assert_eq!(s.update_seq(40000), SeqUpdate::BadJump);
        assert_eq!(s.update_seq(40001), SeqUpdate::Restart(40001));
        valid(&mut s, 40002);
    }

    #[test]
    fn jitter_constant_transit_is_zero() {
        let mut s = SourceStats::new(0);
        for i in 0..50u32 {
            s.update_jitter(i * 960, 5000 + i * 960);
        }
        assert_eq!(s.jitter(), 0);
        s.update_jitter(50 * 960, 5000 + 50 * 960 + 1600);
        assert_eq!(s.jitter(), 100);
    }

    #[test]
    fn jitter_transit_delta_wraps_across_i32_boundary() {
        let mut s = SourceStats::new(0);
        s.update_jitter(0, i32::MAX as u32);
        s.update_jitter(0, (i32::MAX as u32).wrapping_add(1));
        assert_eq!(s.jitter(), 0);
        s.update_jitter(0, (i32::MAX as u32).wrapping_sub(1599));
        assert_eq!(s.jitter(), 100);
    }

    #[test]
    fn duplicate_highest_is_reordered() {
        let mut s = SourceStats::new(1);
        s.update_seq(1);
        valid(&mut s, 2);
        assert_eq!(s.update_seq(2), SeqUpdate::Reordered(2));
        assert_eq!(s.cumulative_lost(), -1);
    }

    #[test]
    fn restart_requires_consecutive_packets() {
        let mut s = SourceStats::new(1);
        s.update_seq(1);
        valid(&mut s, 2);
        assert_eq!(s.update_seq(40000), SeqUpdate::BadJump);
        valid(&mut s, 3);
        assert_eq!(s.update_seq(40001), SeqUpdate::BadJump);
    }

    #[test]
    fn probation_reports_no_loss() {
        let mut s = SourceStats::new(0);
        assert_eq!(s.report_block(1, 0).cumulative_lost, 0);
        s.update_seq(0);
        assert_eq!(s.report_block(1, 1).fraction_lost, 0);
    }

    #[test]
    fn delay_preserves_compact_time_after_large_clock_jump() {
        let mut s = SourceStats::new(1);
        s.last_sr_arrival_ms = Some(0);
        assert_eq!(
            s.report_block(1, u64::MAX).delay_since_last_sr,
            ((u64::MAX as u128 * 65536) / 1000) as u32
        );
    }
}
