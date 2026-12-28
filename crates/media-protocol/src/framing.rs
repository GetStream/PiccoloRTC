//! QUIC varints and QST1 stats frames.

use alloc::vec::Vec;

use crate::{
    WireError, MAX_STATS_FRAME, MAX_STATS_TRACKS, STATS_EXT_AUDIO_HEALTH, STATS_FLAG_FINAL,
    STATS_FLAG_HAS_EXT, STATS_VERSION,
};

const MAX_VARINT: u64 = (1 << 62) - 1;

/// Encode a QUIC variable-length integer (RFC 9000 §16).
pub fn put_varint(v: u64, out: &mut Vec<u8>) -> Result<(), WireError> {
    match v {
        0..=63 => out.push(v as u8),
        64..=16383 => out.extend_from_slice(&((v as u16) | 0x4000).to_be_bytes()),
        16384..=1_073_741_823 => out.extend_from_slice(&((v as u32) | 0x8000_0000).to_be_bytes()),
        1_073_741_824..=MAX_VARINT => {
            out.extend_from_slice(&(v | 0xc000_0000_0000_0000).to_be_bytes())
        }
        _ => return Err(WireError::Varint),
    }
    Ok(())
}

/// Decode a QUIC varint; returns (value, bytes consumed).
pub fn get_varint(b: &[u8]) -> Result<(u64, usize), WireError> {
    let first = *b.first().ok_or(WireError::Truncated)?;
    let len = 1usize << (first >> 6);
    if b.len() < len {
        return Err(WireError::Truncated);
    }
    let mut v = (first & 0x3f) as u64;
    for &x in &b[1..len] {
        v = (v << 8) | x as u64;
    }
    Ok((v, len))
}

pub fn varint_len(v: u64) -> usize {
    match v {
        0..=63 => 1,
        64..=16383 => 2,
        16384..=1_073_741_823 => 4,
        _ => 8,
    }
}

/// Cumulative client playout counters for one remote audio track (`QST1`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TrackRxStats {
    pub track_id: u32,
    pub source_epoch: u32,
    pub played_ms: u32,
    pub concealed_ms: u32,
    pub underruns: u32,
    pub buffer_ms: u32,
    pub packets_lost: u32,
    pub packets_recovered: u32,
}

/// Optional `QST1` extension (`ext_type = 1`): peak single glitch duration and local uplink drops.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AudioHealthStats {
    pub max_glitch_ms: u32,
    pub uplink_drops: u32,
}

/// Encode a `QST1` audio-only stats frame (`ver_flags | varint seq | u8 count | tracks... [| AudioHealth TLV]`).
pub fn encode_stats_report(
    seq: u64,
    is_final: bool,
    tracks: &[TrackRxStats],
    health: AudioHealthStats,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    if seq == 0 || tracks.len() > MAX_STATS_TRACKS {
        return Err(WireError::InvalidStats);
    }
    if seq > MAX_VARINT {
        return Err(WireError::Varint);
    }
    for (i, track) in tracks.iter().enumerate() {
        if tracks[..i].iter().any(|p| p.track_id == track.track_id) {
            return Err(WireError::InvalidStats);
        }
    }
    let start = out.len();
    let has_health = health.max_glitch_ms > 0 || health.uplink_drops > 0;
    let mut flags = if is_final { STATS_FLAG_FINAL } else { 0 };
    if has_health {
        flags |= STATS_FLAG_HAS_EXT;
    }
    out.push((STATS_VERSION << 4) | flags);
    put_varint(seq, out)?;
    out.push(tracks.len() as u8);
    for t in tracks {
        let concealed = t.concealed_ms.min(t.played_ms);
        for v in [
            t.track_id as u64,
            t.source_epoch as u64,
            t.played_ms as u64,
            concealed as u64,
            t.underruns as u64,
            t.buffer_ms as u64,
            t.packets_lost as u64,
            t.packets_recovered as u64,
        ] {
            put_varint(v, out)?;
        }
    }
    if has_health {
        let ext_len =
            varint_len(health.max_glitch_ms as u64) + varint_len(health.uplink_drops as u64);
        put_varint(STATS_EXT_AUDIO_HEALTH, out)?;
        put_varint(ext_len as u64, out)?;
        put_varint(health.max_glitch_ms as u64, out)?;
        put_varint(health.uplink_drops as u64, out)?;
    }
    if out.len() - start > MAX_STATS_FRAME {
        let n = out.len() - start;
        out.truncate(start);
        return Err(WireError::TooLong(n));
    }
    Ok(())
}

/// Decode and strictly validate a `QST1` frame, parsing `AudioHealth` (`ext_type = 1`) and skipping unknown TLVs.
pub fn decode_stats_report(
    b: &[u8],
) -> Result<(u64, bool, Vec<TrackRxStats>, AudioHealthStats), WireError> {
    if b.len() < 3 || b.len() > MAX_STATS_FRAME {
        return Err(WireError::InvalidStats);
    }
    if (b[0] >> 4) != STATS_VERSION || (b[0] & 0x0c) != 0 {
        return Err(WireError::InvalidStats);
    }
    let is_final = (b[0] & STATS_FLAG_FINAL) != 0;
    let has_ext = (b[0] & STATS_FLAG_HAS_EXT) != 0;
    let (seq, n) = get_varint(&b[1..]).map_err(|_| WireError::InvalidStats)?;
    if seq == 0 {
        return Err(WireError::InvalidStats);
    }
    let (&count, mut rem) = b[1 + n..].split_first().ok_or(WireError::InvalidStats)?;
    let count = count as usize;
    if count > MAX_STATS_TRACKS || rem.len() < count * 8 {
        return Err(WireError::InvalidStats);
    }
    let mut tracks = Vec::with_capacity(count);
    for _ in 0..count {
        let mut vals = [0u32; 8];
        for slot in &mut vals {
            let (v, k) = get_varint(rem).map_err(|_| WireError::InvalidStats)?;
            if v > u32::MAX as u64 {
                return Err(WireError::InvalidStats);
            }
            *slot = v as u32;
            rem = &rem[k..];
        }
        if tracks.iter().any(|p: &TrackRxStats| p.track_id == vals[0]) {
            return Err(WireError::InvalidStats);
        }
        tracks.push(TrackRxStats {
            track_id: vals[0],
            source_epoch: vals[1],
            played_ms: vals[2],
            concealed_ms: vals[3].min(vals[2]),
            underruns: vals[4],
            buffer_ms: vals[5],
            packets_lost: vals[6],
            packets_recovered: vals[7],
        });
    }
    let mut health = AudioHealthStats::default();
    if has_ext {
        if rem.is_empty() {
            return Err(WireError::InvalidStats);
        }
        while !rem.is_empty() {
            let (ext_type, k) = get_varint(rem).map_err(|_| WireError::InvalidStats)?;
            rem = &rem[k..];
            let (ext_len, k) = get_varint(rem).map_err(|_| WireError::InvalidStats)?;
            rem = &rem[k..];
            if ext_len > rem.len() as u64 {
                return Err(WireError::InvalidStats);
            }
            let body = &rem[..ext_len as usize];
            rem = &rem[ext_len as usize..];
            if ext_type == STATS_EXT_AUDIO_HEALTH {
                let (g, n1) = get_varint(body).map_err(|_| WireError::InvalidStats)?;
                let (d, n2) = get_varint(&body[n1..]).map_err(|_| WireError::InvalidStats)?;
                if g > u32::MAX as u64 || d > u32::MAX as u64 || n1 + n2 != body.len() {
                    return Err(WireError::InvalidStats);
                }
                health = AudioHealthStats {
                    max_glitch_ms: g as u32,
                    uplink_drops: d as u32,
                };
            }
        }
    } else if !rem.is_empty() {
        return Err(WireError::InvalidStats);
    }
    Ok((seq, is_final, tracks, health))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;

    #[test]
    fn varint_rfc9000_examples() {
        for (hex, v) in [
            ("c2197c5eff14e88c", 151_288_809_941_952_652u64),
            ("9d7f3e7d", 494_878_333),
            ("7bbd", 15_293),
            ("25", 37),
            ("4025", 37),
        ] {
            let b = hex::decode(hex).unwrap();
            assert_eq!(get_varint(&b).unwrap(), (v, b.len()));
        }
        for v in [0, 63, 64, 16383, 16384, 1 << 30, (1 << 62) - 1] {
            let mut o = Vec::new();
            put_varint(v, &mut o).unwrap();
            assert_eq!(o.len(), varint_len(v));
            assert_eq!(get_varint(&o).unwrap().0, v);
        }
        assert!(put_varint(1 << 62, &mut Vec::new()).is_err());
    }

    #[test]
    fn qst1_golden_and_has_ext() {
        let want = hex::decode("1001010101538828013c0203").unwrap();
        let tr = TrackRxStats {
            track_id: 1,
            source_epoch: 1,
            played_ms: 5000,
            concealed_ms: 40,
            underruns: 1,
            buffer_ms: 60,
            packets_lost: 2,
            packets_recovered: 3,
        };
        let mut raw = Vec::new();
        encode_stats_report(1, false, &[tr], AudioHealthStats::default(), &mut raw).unwrap();
        assert_eq!(raw, want);
        assert_eq!(
            decode_stats_report(&raw).unwrap(),
            (1, false, vec![tr], AudioHealthStats::default())
        );

        // AudioHealth TLV (ext_type = 1) round-trips and unknown ext_type = 2 is skipped.
        let health = AudioHealthStats {
            max_glitch_ms: 240,
            uplink_drops: 3,
        };
        let mut with_health = Vec::new();
        encode_stats_report(1, false, &[tr], health, &mut with_health).unwrap();
        assert_eq!(with_health[0], 0x12);
        with_health.extend_from_slice(&[0x02, 0x04, 0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(
            decode_stats_report(&with_health).unwrap(),
            (1, false, vec![tr], health)
        );

        // Reject bad version, reserved bit 2, empty/truncated ext, bad AudioHealth body, seq=0, trailing byte.
        let mut bad_health = raw.clone();
        bad_health[0] = 0x12;
        bad_health.extend_from_slice(&[0x01, 0x01, 0x05]);
        for bad in [
            vec![0x20, 0x01, 0x00],
            vec![0x14, 0x01, 0x00],
            vec![0x12, 0x01, 0x00],
            with_health[..with_health.len() - 2].to_vec(),
            bad_health,
            vec![0x10, 0x00, 0x00],
            [raw.as_slice(), &[0x00]].concat(),
        ] {
            assert_eq!(decode_stats_report(&bad), Err(WireError::InvalidStats));
        }
    }

    #[test]
    fn encode_stats_report_rejects_duplicate_track_ids_without_writing() {
        let t1 = TrackRxStats {
            track_id: 7,
            source_epoch: 1,
            played_ms: 100,
            ..Default::default()
        };
        let t2 = TrackRxStats {
            track_id: 9,
            source_epoch: 1,
            played_ms: 200,
            ..Default::default()
        };
        let dup = TrackRxStats {
            track_id: 7,
            source_epoch: 2,
            played_ms: 300,
            ..Default::default()
        };
        let mut out = vec![0xaa, 0xbb];
        assert_eq!(
            encode_stats_report(
                1,
                false,
                &[t1, t2, dup],
                AudioHealthStats::default(),
                &mut out
            ),
            Err(WireError::InvalidStats)
        );
        assert_eq!(out, vec![0xaa, 0xbb]);
    }

    #[test]
    fn oversized_sequence_preserves_output() {
        let mut out = Vec::from([42]);
        assert_eq!(
            encode_stats_report(1 << 62, false, &[], AudioHealthStats::default(), &mut out),
            Err(WireError::Varint)
        );
        assert_eq!(out, [42]);
    }
}
