//! RTP fixed header, CSRCs, RFC 8285 extensions, padding.

use crate::RtpError;
use alloc::vec::Vec;

pub const RTP_VERSION: u8 = 2;
pub const RTP_FIXED_HEADER_LEN: usize = 12;
const ONE_BYTE_PROFILE: u16 = 0xBEDE;
const TWO_BYTE_PROFILE_MASK: u16 = 0xFFF0;
const TWO_BYTE_PROFILE: u16 = 0x1000;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Extension {
    pub id: u8,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RtpHeader {
    pub marker: bool,
    pub payload_type: u8,
    pub sequence: u16,
    pub timestamp: u32,
    pub ssrc: u32,
    pub csrcs: Vec<u32>,
    /// RFC 8285 elements. Empty = no extension block.
    pub extensions: Vec<Extension>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtpPacket<'a> {
    pub header: RtpHeader,
    pub payload: &'a [u8],
    /// Offset of the payload inside the original packet.
    pub payload_offset: usize,
}

impl<'a> RtpPacket<'a> {
    /// Parse and validate an RTP packet.
    pub fn parse(buf: &'a [u8]) -> Result<Self, RtpError> {
        if buf.len() < RTP_FIXED_HEADER_LEN {
            return Err(RtpError::Truncated);
        }
        if buf[0] >> 6 != RTP_VERSION {
            return Err(RtpError::Version);
        }
        let padding = buf[0] & 0x20 != 0;
        let x = buf[0] & 0x10 != 0;
        let cc = (buf[0] & 0x0f) as usize;
        let mut off = RTP_FIXED_HEADER_LEN + 4 * cc;
        if buf.len() < off {
            return Err(RtpError::Truncated);
        }
        let csrcs = (0..cc)
            .map(|i| u32::from_be_bytes(buf[12 + 4 * i..16 + 4 * i].try_into().unwrap()))
            .collect();
        let mut extensions = Vec::new();
        if x {
            if buf.len() < off + 4 {
                return Err(RtpError::Truncated);
            }
            let profile = u16::from_be_bytes([buf[off], buf[off + 1]]);
            let words = u16::from_be_bytes([buf[off + 2], buf[off + 3]]) as usize;
            let end = off + 4 + 4 * words;
            if buf.len() < end {
                return Err(RtpError::Truncated);
            }
            let data = &buf[off + 4..end];
            if profile == ONE_BYTE_PROFILE {
                let mut i = 0;
                while i < data.len() {
                    let b = data[i];
                    if b == 0 {
                        i += 1;
                        continue;
                    }
                    let id = b >> 4;
                    if id == 15 {
                        break;
                    }
                    let l = (b & 0x0f) as usize + 1;
                    if i + 1 + l > data.len() {
                        return Err(RtpError::Extension);
                    }
                    extensions.push(Extension {
                        id,
                        data: data[i + 1..i + 1 + l].to_vec(),
                    });
                    i += 1 + l;
                }
            } else if profile & TWO_BYTE_PROFILE_MASK == TWO_BYTE_PROFILE {
                let mut i = 0;
                while i < data.len() {
                    let id = data[i];
                    if id == 0 {
                        i += 1;
                        continue;
                    }
                    if i + 2 > data.len() {
                        return Err(RtpError::Extension);
                    }
                    let l = data[i + 1] as usize;
                    if i + 2 + l > data.len() {
                        return Err(RtpError::Extension);
                    }
                    extensions.push(Extension {
                        id,
                        data: data[i + 2..i + 2 + l].to_vec(),
                    });
                    i += 2 + l;
                }
            }
            // Other (non-RFC 8285) profiles are skipped and not interpreted.
            off = end;
        }
        let mut end = buf.len();
        if padding {
            let p = *buf.last().unwrap() as usize;
            if p == 0 || off + p > buf.len() {
                return Err(RtpError::Padding);
            }
            end -= p;
        }
        let header = RtpHeader {
            marker: buf[1] & 0x80 != 0,
            payload_type: buf[1] & 0x7f,
            sequence: u16::from_be_bytes([buf[2], buf[3]]),
            timestamp: u32::from_be_bytes(buf[4..8].try_into().unwrap()),
            ssrc: u32::from_be_bytes(buf[8..12].try_into().unwrap()),
            csrcs,
            extensions,
        };
        Ok(RtpPacket {
            header,
            payload: &buf[off..end],
            payload_offset: off,
        })
    }
}

/// Serializes test packets. `ext` is the RFC 8285 profile and its padded elements.
#[cfg(test)]
pub(crate) fn build(h: &RtpHeader, ext: Option<(u16, &[u8])>, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push((RTP_VERSION << 6) | (u8::from(ext.is_some()) << 4) | h.csrcs.len() as u8);
    out.push((u8::from(h.marker) << 7) | h.payload_type);
    out.extend_from_slice(&h.sequence.to_be_bytes());
    out.extend_from_slice(&h.timestamp.to_be_bytes());
    out.extend_from_slice(&h.ssrc.to_be_bytes());
    for c in &h.csrcs {
        out.extend_from_slice(&c.to_be_bytes());
    }
    if let Some((profile, data)) = ext {
        out.extend_from_slice(&profile.to_be_bytes());
        out.extend_from_slice(&((data.len() / 4) as u16).to_be_bytes());
        out.extend_from_slice(data);
    }
    out.extend_from_slice(payload);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;

    fn ext(id: u8, data: &[u8]) -> Extension {
        Extension {
            id,
            data: data.to_vec(),
        }
    }

    #[test]
    fn parses_header_csrcs_and_extensions() {
        let mut two_byte = vec![20, 20];
        two_byte.extend_from_slice(&[9; 20]);
        two_byte.extend_from_slice(&[0, 0]);
        for (block, extensions) in [
            (None, vec![]),
            // One-byte elements: id 1 (1 byte), id 3 (3 bytes), padding.
            (
                Some((0xBEDE, &[0x10, 0x80, 0x32, 1, 2, 3, 0, 0][..])),
                vec![ext(1, &[0x80]), ext(3, &[1, 2, 3])],
            ),
            // Two-byte elements.
            (Some((0x1000, &two_byte[..])), vec![ext(20, &[9; 20])]),
            // Another profile is skipped.
            (Some((0x1234, &[1, 2, 3, 4][..])), vec![]),
        ] {
            let h = RtpHeader {
                marker: true,
                payload_type: 96,
                sequence: 65535,
                timestamp: u32::MAX,
                ssrc: 7,
                csrcs: vec![1, 2],
                extensions,
            };
            let b = build(&h, block, b"hello");
            let p = RtpPacket::parse(&b).unwrap();
            assert_eq!(p.header, h);
            assert_eq!(p.payload, b"hello");
            assert_eq!(p.payload_offset, b.len() - 5);
        }
    }

    #[test]
    fn rejects_elements_past_the_extension_block() {
        let h = RtpHeader::default();
        for block in [
            (0xBEDE, &[0x1f, 1, 2, 3][..]),
            (0x1000, &[1, 9, 0, 0][..]),
            (0x1000, &[0, 0, 0, 1][..]),
        ] {
            let b = build(&h, Some(block), b"hello");
            assert_eq!(RtpPacket::parse(&b), Err(RtpError::Extension));
        }
        let b = build(&h, Some((0xBEDE, &[0; 8])), &[]);
        assert_eq!(RtpPacket::parse(&b[..20]), Err(RtpError::Truncated));
    }

    #[test]
    fn padding_and_errors() {
        let h = RtpHeader {
            payload_type: 96,
            ssrc: 1,
            ..Default::default()
        };
        let mut b = build(&h, None, b"abc");
        b[0] |= 0x20;
        b.extend_from_slice(&[0, 0, 3]);
        assert_eq!(RtpPacket::parse(&b).unwrap().payload, b"abc");
        *b.last_mut().unwrap() = 200;
        assert_eq!(RtpPacket::parse(&b), Err(RtpError::Padding));
        assert_eq!(RtpPacket::parse(&b[..11]), Err(RtpError::Truncated));
        let mut v1 = b.clone();
        v1[0] = 0x40;
        assert_eq!(RtpPacket::parse(&v1), Err(RtpError::Version));
        // CSRC count beyond buffer.
        let mut c = vec![0x8f, 96];
        c.extend_from_slice(&[0; 10]);
        assert_eq!(RtpPacket::parse(&c), Err(RtpError::Truncated));
    }
}
