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

impl RtpHeader {
    /// Serialized header length.
    pub fn len(&self) -> usize {
        RTP_FIXED_HEADER_LEN + 4 * self.csrcs.len() + self.ext_block_len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    fn two_byte(&self) -> bool {
        self.extensions
            .iter()
            .any(|e| e.id > 14 || e.data.is_empty() || e.data.len() > 16)
    }

    fn ext_block_len(&self) -> usize {
        if self.extensions.is_empty() {
            return 0;
        }
        let per = if self.two_byte() { 2 } else { 1 };
        let body: usize = self.extensions.iter().map(|e| per + e.data.len()).sum();
        4 + body.div_ceil(4) * 4
    }

    /// Append the serialized header (no padding) to `out`.
    pub fn write(&self, out: &mut Vec<u8>) -> Result<(), RtpError> {
        if self.payload_type > 127 || self.csrcs.len() > 15 {
            return Err(RtpError::Truncated);
        }
        let x = !self.extensions.is_empty();
        out.push((RTP_VERSION << 6) | ((x as u8) << 4) | self.csrcs.len() as u8);
        out.push(((self.marker as u8) << 7) | self.payload_type);
        out.extend_from_slice(&self.sequence.to_be_bytes());
        out.extend_from_slice(&self.timestamp.to_be_bytes());
        out.extend_from_slice(&self.ssrc.to_be_bytes());
        for c in &self.csrcs {
            out.extend_from_slice(&c.to_be_bytes());
        }
        if x {
            let two = self.two_byte();
            let start = out.len();
            out.extend_from_slice(
                &if two {
                    TWO_BYTE_PROFILE
                } else {
                    ONE_BYTE_PROFILE
                }
                .to_be_bytes(),
            );
            out.extend_from_slice(&[0, 0]);
            for e in &self.extensions {
                if two {
                    if e.id == 0 || e.data.len() > 255 {
                        return Err(RtpError::Extension);
                    }
                    out.push(e.id);
                    out.push(e.data.len() as u8);
                } else {
                    if e.id == 0 || e.id == 15 {
                        return Err(RtpError::Extension);
                    }
                    out.push((e.id << 4) | (e.data.len() as u8 - 1));
                }
                out.extend_from_slice(&e.data);
            }
            while (out.len() - start - 4) % 4 != 0 {
                out.push(0);
            }
            let words = ((out.len() - start - 4) / 4) as u16;
            out[start + 2..start + 4].copy_from_slice(&words.to_be_bytes());
        }
        Ok(())
    }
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

/// Serialize header + payload into a new buffer.
pub fn build(header: &RtpHeader, payload: &[u8], out: &mut Vec<u8>) -> Result<(), RtpError> {
    header.write(out)?;
    out.extend_from_slice(payload);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;

    #[test]
    fn roundtrip_plain_and_ext() {
        for exts in [
            vec![],
            vec![
                Extension {
                    id: 1,
                    data: vec![0x80],
                },
                Extension {
                    id: 3,
                    data: vec![1, 2, 3],
                },
            ],
            vec![Extension {
                id: 20,
                data: vec![9; 20],
            }],
        ] {
            let h = RtpHeader {
                marker: true,
                payload_type: 96,
                sequence: 65535,
                timestamp: u32::MAX,
                ssrc: 7,
                csrcs: vec![1, 2],
                extensions: exts,
            };
            let mut b = Vec::new();
            build(&h, b"hello", &mut b).unwrap();
            assert_eq!(b.len(), h.len() + 5);
            let p = RtpPacket::parse(&b).unwrap();
            assert_eq!(p.header, h);
            assert_eq!(p.payload, b"hello");
        }
    }

    #[test]
    fn padding_and_errors() {
        let h = RtpHeader {
            payload_type: 96,
            ssrc: 1,
            ..Default::default()
        };
        let mut b = Vec::new();
        build(&h, b"abc", &mut b).unwrap();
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
