//! Stream 0 / TLS-TCP LEB128 varint framing and QUIC datagram flow framing.

use alloc::vec::Vec;

use crate::{SignalError, FLOW_EPHEMERAL, MAX_MESSAGE_BYTES};

/// Maximum length of a 64-bit unsigned LEB128 varint (matches Go `binary.MaxVarintLen64`).
pub const MAX_UVARINT_LEN: usize = 10;

/// Maximum buffered bytes retained by [`VarintFrameReader`] before rejecting input.
pub const MAX_READER_BUF: usize = 2 * (MAX_MESSAGE_BYTES + MAX_UVARINT_LEN);

/// Encode a 64-bit unsigned integer as LEB128 (matches Go `binary.PutUvarint`).
#[inline]
pub fn encode_uvarint(mut v: u64, dst: &mut Vec<u8>) {
    while v >= 0x80 {
        dst.push((v as u8) | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

pub(crate) fn uvarint_len(v: u64) -> usize {
    (64 - v.leading_zeros() as usize).max(1).div_ceil(7)
}

/// Decoded result of [`decode_uvarint`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UvarintRead {
    /// Complete varint: `(value, bytes_consumed)`.
    Complete(u64, usize),
    /// Need more bytes to finish the varint.
    Incomplete,
    /// Overflowed 64 bits (more than 10 bytes or 10th byte > 1).
    Overflow,
}

/// Decode an unsigned LEB128 varint from `buf` (matches Go `binary.ReadUvarint`).
#[inline]
pub fn decode_uvarint(buf: &[u8]) -> UvarintRead {
    let mut x: u64 = 0;
    for (i, &b) in buf.iter().enumerate() {
        if i == MAX_UVARINT_LEN - 1 && b > 1 {
            return UvarintRead::Overflow;
        }
        x |= u64::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            return UvarintRead::Complete(x, i + 1);
        }
    }
    UvarintRead::Incomplete
}

/// Clear `dst` and write `[uvarint length][payload]` into it, enforcing `1..=MAX_MESSAGE_BYTES`.
#[inline]
pub fn write_varint_frame_into(payload: &[u8], dst: &mut Vec<u8>) -> Result<(), SignalError> {
    if payload.is_empty() || payload.len() > MAX_MESSAGE_BYTES {
        return Err(SignalError::InvalidFrameLength(payload.len()));
    }
    dst.clear();
    dst.reserve(MAX_UVARINT_LEN + payload.len());
    encode_uvarint(payload.len() as u64, dst);
    dst.extend_from_slice(payload);
    Ok(())
}

/// Clear `dst` and write `[flow_id (1 byte 0x00..=0x03)][payload]` into it.
#[inline]
pub fn encode_flow_into(
    flow_id: u64,
    payload: &[u8],
    dst: &mut Vec<u8>,
) -> Result<(), SignalError> {
    if payload.is_empty() {
        return Err(SignalError::InvalidFrameLength(0));
    }
    if flow_id > FLOW_EPHEMERAL {
        return Err(SignalError::Invalid("invalid flow id"));
    }
    dst.clear();
    dst.reserve(1 + payload.len());
    dst.push(flow_id as u8);
    dst.extend_from_slice(payload);
    Ok(())
}

/// Decode canonical 1-byte `[flow_id (0x00..=0x03)][payload]`, rejecting
/// multi-byte varint encodings and unregistered flow IDs.
#[inline]
pub fn decode_flow(datagram: &[u8]) -> Result<(u64, &[u8]), SignalError> {
    let (&first, rest) = datagram
        .split_first()
        .ok_or(SignalError::InvalidFrameLength(0))?;
    if rest.is_empty() {
        return Err(SignalError::InvalidFrameLength(0));
    }
    if first as u64 > FLOW_EPHEMERAL {
        return Err(SignalError::Invalid("invalid flow id"));
    }
    Ok((first as u64, rest))
}

/// Incremental LEB128 length-prefixed frame reader for reliable streams.
///
/// Validates frame length against `1..=MAX_MESSAGE_BYTES` before copying into
/// the caller's destination buffer (`next_frame_into`).
pub struct VarintFrameReader {
    buf: Vec<u8>,
    pos: usize,
    max: usize,
}

impl Default for VarintFrameReader {
    fn default() -> Self {
        Self::new()
    }
}

impl VarintFrameReader {
    pub fn new() -> Self {
        Self::with_max(MAX_MESSAGE_BYTES)
    }

    pub fn with_max(max: usize) -> Self {
        Self {
            buf: Vec::with_capacity(4096),
            pos: 0,
            max: max.min(MAX_MESSAGE_BYTES),
        }
    }

    /// Append newly received stream bytes, rejecting input that would exceed [`MAX_READER_BUF`].
    pub fn try_push(&mut self, data: &[u8]) -> Result<(), SignalError> {
        let total = self.buffered().saturating_add(data.len());
        if total > MAX_READER_BUF {
            return Err(SignalError::InvalidFrameLength(total));
        }
        self.push(data);
        Ok(())
    }

    /// Append trusted bytes. Use `try_push` for bounded stream input.
    pub fn push(&mut self, data: &[u8]) {
        if self.pos > 0
            && (self.pos >= 4096
                || self.buf.len().saturating_add(data.len())
                    > self.buf.capacity().min(MAX_READER_BUF))
        {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        self.buf.extend_from_slice(data);
    }

    /// Number of unconsumed buffered bytes.
    pub fn buffered(&self) -> usize {
        self.buf.len() - self.pos
    }

    /// Decode the next complete frame into `dst`, reusing `dst`'s allocation.
    /// Returns `Ok(true)` if `dst` was populated, `Ok(false)` if more bytes are needed.
    pub fn next_frame_into(&mut self, dst: &mut Vec<u8>) -> Result<bool, SignalError> {
        let avail = &self.buf[self.pos..];
        let (len, hdr_len) = match decode_uvarint(avail) {
            UvarintRead::Incomplete => return Ok(false),
            UvarintRead::Overflow => return Err(SignalError::InvalidVarint),
            UvarintRead::Complete(v, n) => (v, n),
        };
        if hdr_len != uvarint_len(len) {
            return Err(SignalError::InvalidVarint);
        }
        if len == 0 || len > self.max as u64 {
            return Err(SignalError::InvalidFrameLength(
                usize::try_from(len).unwrap_or(usize::MAX),
            ));
        }
        let frame_len = len as usize;
        let total = hdr_len
            .checked_add(frame_len)
            .ok_or(SignalError::InvalidFrameLength(frame_len))?;
        if avail.len() < total {
            return Ok(false);
        }
        dst.clear();
        dst.extend_from_slice(&avail[hdr_len..total]);
        self.pos += total;
        if self.pos == self.buf.len() {
            if self.buf.capacity() > 16 * 1024 {
                self.buf = Vec::with_capacity(4096);
            } else {
                self.buf.clear();
            }
            self.pos = 0;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;
    use media_protocol::framing::{
        decode_stats_report, encode_stats_report, AudioHealthStats, TrackRxStats,
    };
    use media_protocol::WireError;

    #[test]
    fn rejects_overlong_frame_length() {
        let mut reader = VarintFrameReader::new();
        reader.try_push(&[0x81, 0, 42]).unwrap();
        assert!(matches!(
            reader.next_frame_into(&mut Vec::new()),
            Err(SignalError::InvalidVarint)
        ));
    }

    #[test]
    fn uvarint_boundaries_and_overflow() {
        let mut buf = Vec::new();
        for v in [
            0u64,
            1,
            127,
            128,
            16_383,
            16_384,
            65_536,
            (1u64 << 32) - 1,
            u64::MAX,
        ] {
            buf.clear();
            encode_uvarint(v, &mut buf);
            assert_eq!(decode_uvarint(&buf), UvarintRead::Complete(v, buf.len()));
            if buf.len() > 1 {
                assert_eq!(
                    decode_uvarint(&buf[..buf.len() - 1]),
                    UvarintRead::Incomplete
                );
            }
        }
        assert_eq!(decode_uvarint(&[]), UvarintRead::Incomplete);
        // 10th byte = 2 overflows u64.
        let overflow = [0x80u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        assert_eq!(decode_uvarint(&overflow), UvarintRead::Overflow);
        // Exactly 10 continuation bytes overflows u64 immediately (matches Go binary.ReadUvarint).
        let overflow10 = [0x80u8; 10];
        assert_eq!(decode_uvarint(&overflow10), UvarintRead::Overflow);
        let overflow10_hi = [0x80u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x81];
        assert_eq!(decode_uvarint(&overflow10_hi), UvarintRead::Overflow);
        // 11 bytes with continuation bit set overflows u64.
        let overflow11 = [0x80u8; 11];
        assert_eq!(decode_uvarint(&overflow11), UvarintRead::Overflow);
    }

    #[test]
    fn varint_frame_reader_incremental_and_zero_alloc_reuse() {
        let mut stream = Vec::new();
        let mut scratch = Vec::new();
        for payload in [b"a".as_slice(), b"hello world", &[7u8; 300]] {
            write_varint_frame_into(payload, &mut scratch).unwrap();
            stream.extend_from_slice(&scratch);
        }

        let mut reader = VarintFrameReader::new();
        let mut dst = Vec::with_capacity(512);
        let initial_cap = dst.capacity();
        let mut got = Vec::new();
        for chunk in stream.chunks(2) {
            reader.push(chunk);
            while reader.next_frame_into(&mut dst).unwrap() {
                assert_eq!(dst.capacity(), initial_cap);
                got.push(dst.clone());
            }
        }
        assert_eq!(
            got,
            vec![b"a".to_vec(), b"hello world".to_vec(), vec![7u8; 300]]
        );
        assert_eq!(reader.buffered(), 0);
    }

    #[test]
    fn varint_frame_limits_rejected() {
        let mut dst = Vec::new();
        assert_eq!(
            write_varint_frame_into(&[], &mut dst),
            Err(SignalError::InvalidFrameLength(0))
        );
        assert_eq!(
            write_varint_frame_into(&vec![0u8; MAX_MESSAGE_BYTES + 1], &mut dst),
            Err(SignalError::InvalidFrameLength(MAX_MESSAGE_BYTES + 1))
        );

        let mut r = VarintFrameReader::new();
        r.push(&[0x00]);
        assert_eq!(
            r.next_frame_into(&mut dst),
            Err(SignalError::InvalidFrameLength(0))
        );

        let mut r = VarintFrameReader::new();
        let mut too_big = Vec::new();
        encode_uvarint((MAX_MESSAGE_BYTES + 1) as u64, &mut too_big);
        r.push(&too_big);
        assert_eq!(
            r.next_frame_into(&mut dst),
            Err(SignalError::InvalidFrameLength(MAX_MESSAGE_BYTES + 1))
        );
    }

    #[test]
    fn varint_frame_reader_try_push_bounds() {
        let mut r = VarintFrameReader::new();
        let max_chunk = vec![0xaa; MAX_READER_BUF];
        r.try_push(&max_chunk).unwrap();
        assert_eq!(r.buffered(), MAX_READER_BUF);
        assert_eq!(
            r.try_push(&[0xbb]),
            Err(SignalError::InvalidFrameLength(MAX_READER_BUF + 1))
        );
        assert_eq!(r.buffered(), MAX_READER_BUF);
    }

    #[test]
    fn flow_datagrams_and_qst1_roundtrip() {
        let mut dg = Vec::with_capacity(128);
        for flow in [crate::FLOW_RTP, crate::FLOW_RTCP, crate::FLOW_EPHEMERAL] {
            encode_flow_into(flow, b"payload", &mut dg).unwrap();
            assert_eq!(decode_flow(&dg).unwrap(), (flow, b"payload".as_slice()));
        }

        let tr = TrackRxStats {
            track_id: 1,
            source_epoch: 2,
            played_ms: 1000,
            concealed_ms: 20,
            underruns: 0,
            buffer_ms: 40,
            packets_lost: 1,
            packets_recovered: 1,
        };
        let mut qst = Vec::new();
        encode_stats_report(3, true, &[tr], AudioHealthStats::default(), &mut qst).unwrap();
        encode_flow_into(crate::FLOW_STATS, &qst, &mut dg).unwrap();
        let (flow, body) = decode_flow(&dg).unwrap();
        assert_eq!(flow, crate::FLOW_STATS);
        let (seq, is_final, tracks, _) = decode_stats_report(body).unwrap();
        assert_eq!((seq, is_final, tracks.len()), (3, true, 1));
    }

    #[test]
    fn adversarial_varint_reader_random_splits_qst1_and_flow_ids() {
        let mut state: u64 = 0x243f_6a88_85a3_08d3;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        // 1. Registered flow IDs 0x00..=0x03 round-trip byte-for-byte; 0x04..=0xFF and empty payload are rejected.
        let mut dg = Vec::with_capacity(64);
        for flow in 0x00u64..=0xffu64 {
            assert_eq!(
                encode_flow_into(flow, &[], &mut dg),
                Err(SignalError::InvalidFrameLength(0))
            );
            let payload = [flow as u8, 0xaa, 0x55];
            if flow <= FLOW_EPHEMERAL {
                encode_flow_into(flow, &payload, &mut dg).unwrap();
                let (got_flow, got_body) = decode_flow(&dg).unwrap();
                assert_eq!(got_flow, flow);
                assert_eq!(got_body, payload.as_slice());
            } else {
                assert!(encode_flow_into(flow, &payload, &mut dg).is_err());
                assert!(decode_flow(&[flow as u8, 0xaa]).is_err());
            }
        }

        // 2. Random byte-split feeding into VarintFrameReader::try_push over back-to-back frames.
        let mut expected = Vec::new();
        let mut stream = Vec::new();
        let mut frame = Vec::new();
        for i in 0..80usize {
            let len = match i % 5 {
                0 => 1,
                1 => 127,
                2 => 128,
                3 => 1024,
                _ => ((next() as usize) % 512) + 1,
            };
            let payload: Vec<u8> = (0..len).map(|_| next() as u8).collect();
            write_varint_frame_into(&payload, &mut frame).unwrap();
            stream.extend_from_slice(&frame);
            expected.push(payload);
        }

        // Exercise both 1-byte splits and random variable splits (1..=64).
        for single_byte in [true, false] {
            let mut r = VarintFrameReader::new();
            let mut dst = Vec::new();
            let mut got = Vec::new();
            let mut off = 0usize;
            while off < stream.len() {
                let step = if single_byte {
                    1
                } else {
                    ((next() as usize) % 64) + 1
                };
                let end = (off + step).min(stream.len());
                r.try_push(&stream[off..end]).unwrap();
                off = end;
                while r.next_frame_into(&mut dst).unwrap() {
                    got.push(dst.clone());
                }
            }
            assert_eq!(got, expected);
            assert_eq!(r.buffered(), 0);
        }

        // Adversarial corrupted varint streams never panic.
        let mut dst = Vec::new();
        for _ in 0..1000usize {
            let mut r = VarintFrameReader::new();
            let len = ((next() as usize) % 48) + 1;
            let noise: Vec<u8> = (0..len).map(|_| next() as u8).collect();
            let mut off = 0usize;
            while off < noise.len() {
                let end = (off + ((next() as usize) % 7) + 1).min(noise.len());
                if r.try_push(&noise[off..end]).is_err() {
                    break;
                }
                off = end;
                while let Ok(true) = r.next_frame_into(&mut dst) {}
            }
        }

        // 3. Malformed QST1 TLVs.
        let tr = TrackRxStats {
            track_id: 1,
            source_epoch: 1,
            played_ms: 1000,
            concealed_ms: 10,
            underruns: 0,
            buffer_ms: 20,
            packets_lost: 0,
            packets_recovered: 0,
        };
        let mut base = Vec::new();
        encode_stats_report(1, false, &[tr], AudioHealthStats::default(), &mut base).unwrap();

        let with_ext_header = |extra: &[u8]| {
            let mut v = base.clone();
            v[0] |= 0x02; // STATS_FLAG_HAS_EXT
            v.extend_from_slice(extra);
            v
        };
        for bad in [
            // Truncated ext_type varint.
            with_ext_header(&[0x40]),
            // ext_type present, missing ext_len.
            with_ext_header(&[0x01]),
            // Truncated ext_len varint.
            with_ext_header(&[0x01, 0x80]),
            // ext_len exceeds remaining bytes (small and huge QUIC varint).
            with_ext_header(&[0x01, 0x05, 0x01, 0x02]),
            with_ext_header(&[0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
            // AudioHealth (ext_type = 1) with 0, 1, or 3 varints.
            with_ext_header(&[0x01, 0x00]),
            with_ext_header(&[0x01, 0x01, 0x05]),
            with_ext_header(&[0x01, 0x03, 0x01, 0x02, 0x03]),
            // AudioHealth with max_glitch_ms > u32::MAX (0x1_0000_0000).
            with_ext_header(&[
                0x01, 0x09, 0xc0, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
            ]),
            // Unknown ext type truncated.
            with_ext_header(&[0x09, 0x04, 0xde, 0xad]),
            // Trailing bytes without HAS_EXT.
            [base.as_slice(), &[0x01, 0x00]].concat(),
            // Duplicate track_id.
            vec![
                0x10, 0x01, 0x02, 0x01, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x01,
                0x00, 0x00, 0x00, 0x00, 0x00,
            ],
            // Count > MAX_STATS_TRACKS (17).
            vec![0x10, 0x01, 17],
        ] {
            assert_eq!(decode_stats_report(&bad), Err(WireError::InvalidStats));
        }

        // Seeded xorshift fuzz on QST1 never panics.
        let mut qbuf = Vec::with_capacity(64);
        for i in 0..2000usize {
            qbuf.clear();
            if i % 2 == 0 {
                qbuf.extend_from_slice(&base);
                qbuf[0] |= (next() as u8) & 0x0f;
                let extra = (next() as usize) % 24;
                for _ in 0..extra {
                    qbuf.push(next() as u8);
                }
            } else {
                let len = (next() as usize) % 64;
                for _ in 0..len {
                    qbuf.push(next() as u8);
                }
            }
            let _ = decode_stats_report(&qbuf);
        }
    }

    #[test]
    fn strict_one_byte_flow_ids() {
        let mut buf = Vec::new();
        for f in 0..=FLOW_EPHEMERAL {
            encode_flow_into(f, &[0xaa, 0xbb], &mut buf).unwrap();
            assert_eq!(buf[0], f as u8);
            assert_eq!(decode_flow(&buf).unwrap(), (f, &[0xaa, 0xbb][..]));
        }
        assert!(encode_flow_into(FLOW_EPHEMERAL + 1, &[0xaa], &mut buf).is_err());
        assert!(decode_flow(&[0x40, 0x00, 0x01]).is_err()); // non-canonical multi-byte varint
        assert!(decode_flow(&[0x04, 0x01]).is_err()); // unregistered flow ID
        assert!(decode_flow(&[0x00]).is_err()); // empty payload
        assert!(decode_flow(&[]).is_err());
    }
}
