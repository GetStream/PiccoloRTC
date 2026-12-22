//! Stream 0 / TLS-TCP LEB128 varint framing and QUIC datagram flow framing.

use alloc::vec::Vec;

use media_protocol::framing::{decode_flow_datagram, put_varint};

use crate::{SignalError, MAX_MESSAGE_BYTES};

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
    let mut s: u32 = 0;
    for (i, &b) in buf.iter().enumerate() {
        if i == MAX_UVARINT_LEN {
            return UvarintRead::Overflow;
        }
        if i == MAX_UVARINT_LEN - 1 && b > 1 {
            return UvarintRead::Overflow;
        }
        if b < 0x80 {
            return UvarintRead::Complete(x | ((b as u64) << s), i + 1);
        }
        x |= ((b & 0x7f) as u64) << s;
        s += 7;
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

/// Clear `dst` and write `[quic_varint flow_id][payload]` into it.
#[inline]
pub fn encode_flow_into(
    flow_id: u64,
    payload: &[u8],
    dst: &mut Vec<u8>,
) -> Result<(), SignalError> {
    if payload.is_empty() {
        return Err(SignalError::InvalidFrameLength(0));
    }
    dst.clear();
    put_varint(flow_id, dst)?;
    dst.extend_from_slice(payload);
    Ok(())
}

/// Decode `[quic_varint flow_id][payload]`.
#[inline]
pub fn decode_flow(datagram: &[u8]) -> Result<(u64, &[u8]), SignalError> {
    Ok(decode_flow_datagram(datagram)?)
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
        if self.pos > 0
            && (self.pos == self.buf.len()
                || self.buffered() + data.len() > MAX_READER_BUF
                || self.pos >= 4096)
        {
            self.compact();
        }
        let total = self.buffered().saturating_add(data.len());
        if total > MAX_READER_BUF {
            return Err(SignalError::InvalidFrameLength(total));
        }
        self.buf.extend_from_slice(data);
        Ok(())
    }

    /// Append newly received stream bytes.
    pub fn push(&mut self, data: &[u8]) {
        if self.pos > 0 && (self.pos == self.buf.len() || self.pos >= 4096) {
            self.compact();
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

    fn compact(&mut self) {
        if self.pos == self.buf.len() {
            self.buf.clear();
        } else {
            self.buf.drain(..self.pos);
        }
        self.pos = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;
    use media_protocol::framing::{
        decode_stats_report, encode_stats_report, AudioHealthStats, TrackRxStats,
    };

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
}
