//! Transport framing: QUIC varints/flow IDs, QUIC control stream, RFC 4571.

use alloc::vec::Vec;

use crate::{
    WireError, MAX_STATS_FRAME, MAX_STATS_TRACKS, STATS_EXT_AUDIO_HEALTH, STATS_FLAG_FINAL,
    STATS_FLAG_HAS_EXT, STATS_VERSION, STREAM_MAGIC, STREAM_PREFACE_LEN,
};

/// 16-byte unidirectional QUIC media stream preface (`QAS1 | track_id | source_epoch | speech_epoch`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamPreface {
    pub track_id: u32,
    pub source_epoch: u32,
    pub speech_epoch: u32,
}

impl StreamPreface {
    pub fn encode(self) -> [u8; STREAM_PREFACE_LEN] {
        let mut out = [0u8; STREAM_PREFACE_LEN];
        out[0..4].copy_from_slice(&STREAM_MAGIC);
        out[4..8].copy_from_slice(&self.track_id.to_be_bytes());
        out[8..12].copy_from_slice(&self.source_epoch.to_be_bytes());
        out[12..16].copy_from_slice(&self.speech_epoch.to_be_bytes());
        out
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, WireError> {
        if bytes.len() < STREAM_PREFACE_LEN {
            return Err(WireError::Truncated);
        }
        if bytes[0..4] != STREAM_MAGIC {
            return Err(WireError::InvalidPreface);
        }
        Ok(Self {
            track_id: u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            source_epoch: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            speech_epoch: u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
        })
    }
}

/// Maximum application control JSON (PROTOCOL.md §6).
pub const MAX_CONTROL_JSON: usize = 16 * 1024;

/// Encode a QUIC variable-length integer (RFC 9000 §16).
pub fn put_varint(v: u64, out: &mut Vec<u8>) -> Result<(), WireError> {
    match v {
        0..=63 => out.push(v as u8),
        64..=16383 => out.extend_from_slice(&((v as u16) | 0x4000).to_be_bytes()),
        16384..=1_073_741_823 => out.extend_from_slice(&((v as u32) | 0x8000_0000).to_be_bytes()),
        1_073_741_824..=4_611_686_018_427_387_903 => {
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

/// `varint flow_id | packet`
pub fn encode_flow_datagram(
    flow_id: u64,
    packet: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    put_varint(flow_id, out)?;
    out.extend_from_slice(packet);
    Ok(())
}

pub fn decode_flow_datagram(d: &[u8]) -> Result<(u64, &[u8]), WireError> {
    let (id, n) = get_varint(d)?;
    if n == d.len() {
        return Err(WireError::Truncated);
    }
    Ok((id, &d[n..]))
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
    for i in 0..tracks.len() {
        if tracks[..i].iter().any(|p| p.track_id == tracks[i].track_id) {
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
    let mut rem = &b[1 + n..];
    let count = *rem.first().ok_or(WireError::InvalidStats)? as usize;
    if count > MAX_STATS_TRACKS {
        return Err(WireError::InvalidStats);
    }
    rem = &rem[1..];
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

/// QUIC control stream record: `u32 json_length | json`.
pub fn encode_control(json: &[u8], out: &mut Vec<u8>) -> Result<(), WireError> {
    if json.is_empty() || json.len() > MAX_CONTROL_JSON {
        return Err(WireError::TooLong(json.len()));
    }
    out.extend_from_slice(&(json.len() as u32).to_be_bytes());
    out.extend_from_slice(json);
    Ok(())
}

/// RFC 4571 frame: `u16 length | packet`. Zero-length null frames are allowed.
pub fn encode_rfc4571(packet: &[u8], out: &mut Vec<u8>) -> Result<(), WireError> {
    if packet.len() > u16::MAX as usize {
        return Err(WireError::TooLong(packet.len()));
    }
    out.extend_from_slice(&(packet.len() as u16).to_be_bytes());
    out.extend_from_slice(packet);
    Ok(())
}

/// Incremental stream decoder for length-prefixed frames. Handles partial reads and
/// multiple frames per read. The length is validated against `max` before buffering.
pub struct FrameReader {
    buf: Vec<u8>,
    prefix: usize,
    max: usize,
    allow_empty: bool,
}

impl FrameReader {
    /// RFC 4571 reader (u16 prefix). `max` caps accepted packets; null frames are skipped.
    pub fn rfc4571(max: usize) -> Self {
        Self {
            buf: Vec::with_capacity(4096),
            prefix: 2,
            max: max.min(u16::MAX as usize),
            allow_empty: true,
        }
    }

    /// QUIC control stream reader (u32 prefix, 1..=16 KiB).
    pub fn control() -> Self {
        Self {
            buf: Vec::with_capacity(1024),
            prefix: 4,
            max: MAX_CONTROL_JSON,
            allow_empty: false,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// Next complete non-null frame, or `Ok(None)` if more bytes are needed.
    /// Errors are fatal for the stream.
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, WireError> {
        loop {
            if self.buf.len() < self.prefix {
                return Ok(None);
            }
            let len = if self.prefix == 2 {
                u16::from_be_bytes([self.buf[0], self.buf[1]]) as usize
            } else {
                u32::from_be_bytes(self.buf[..4].try_into().unwrap()) as usize
            };
            if len > self.max || (len == 0 && !self.allow_empty) {
                return Err(WireError::TooLong(len));
            }
            let total = self.prefix + len;
            if self.buf.len() < total {
                return Ok(None);
            }
            let frame = self.buf[self.prefix..total].to_vec();
            self.buf.drain(..total);
            if len == 0 {
                continue; // RFC 4571 null packet
            }
            return Ok(Some(frame));
        }
    }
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
    fn rfc4571_partial_null_multiple() {
        let mut w = Vec::new();
        encode_rfc4571(b"abc", &mut w).unwrap();
        encode_rfc4571(b"", &mut w).unwrap();
        encode_rfc4571(&[7; 300], &mut w).unwrap();
        let mut r = FrameReader::rfc4571(1100);
        let mut got = Vec::new();
        for chunk in w.chunks(3) {
            r.push(chunk);
            while let Some(f) = r.next_frame().unwrap() {
                got.push(f);
            }
        }
        assert_eq!(got, vec![b"abc".to_vec(), vec![7; 300]]);
        let mut r = FrameReader::rfc4571(1100);
        r.push(&[0x10, 0x00]);
        assert_eq!(r.next_frame(), Err(WireError::TooLong(4096)));
    }

    #[test]
    fn control_limits() {
        let mut r = FrameReader::control();
        r.push(&0u32.to_be_bytes());
        assert!(r.next_frame().is_err());
        let mut r = FrameReader::control();
        r.push(&((MAX_CONTROL_JSON + 1) as u32).to_be_bytes());
        assert!(r.next_frame().is_err());
        assert!(encode_control(&[b'x'; MAX_CONTROL_JSON + 1], &mut Vec::new()).is_err());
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
        let mut dg = Vec::new();
        encode_flow_datagram(crate::FLOW_STATS, &raw, &mut dg).unwrap();
        assert_eq!(dg, hex::decode("021001010101538828013c0203").unwrap());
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
}
