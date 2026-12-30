//! RTP fixed header, CSRCs, RFC 8285 extensions, padding.

use crate::RtpError;
use alloc::vec::Vec;

pub const RTP_VERSION: u8 = 2;
pub const RTP_FIXED_HEADER_LEN: usize = 12;
pub const MAX_RTP_EXTENSIONS: usize = 32;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawRtp<'a> {
    pub marker: bool,
    pub payload_type: u8,
    pub sequence: u16,
    pub timestamp: u32,
    pub ssrc: u32,
    pub payload: &'a [u8],
    pub payload_offset: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioLevelExt {
    /// Attenuation level in dBov (0 = 0 dBov loudest, 127 = digital silence).
    pub dbov: u8,
    /// RFC 6464 voice activity bit.
    pub voice: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtpPacket<'a> {
    pub header: RtpHeader,
    pub payload: &'a [u8],
    /// Offset of the payload inside the original packet.
    pub payload_offset: usize,
}

fn parse_fields<'a>(
    buf: &'a [u8],
    mut on_ext: impl FnMut(u8, &[u8]),
) -> Result<(RawRtp<'a>, &'a [u8]), RtpError> {
    let (fixed, mut rest) = buf
        .split_first_chunk::<RTP_FIXED_HEADER_LEN>()
        .ok_or(RtpError::Truncated)?;
    let words = fixed.as_chunks::<4>().0;
    let [flags, pt, seq_hi, seq_lo] = words[0];
    if flags >> 6 != RTP_VERSION {
        return Err(RtpError::Version);
    }
    let (sources, tail) = rest
        .split_at_checked(4 * (flags & 15) as usize)
        .ok_or(RtpError::Truncated)?;
    rest = tail;
    if flags & 0x10 != 0 {
        let (&[hi, lo, n, m], tail) = rest.split_first_chunk().ok_or(RtpError::Truncated)?;
        let profile = u16::from_be_bytes([hi, lo]);
        let bytes = 4 * u16::from_be_bytes([n, m]) as usize;
        let (mut data, tail) = tail.split_at_checked(bytes).ok_or(RtpError::Truncated)?;
        rest = tail;
        let one_byte = profile == ONE_BYTE_PROFILE;
        if one_byte || profile & TWO_BYTE_PROFILE_MASK == TWO_BYTE_PROFILE {
            let mut ext_count = 0usize;
            while let Some((&tag, tail)) = data.split_first() {
                data = tail;
                if tag == 0 {
                    continue;
                }
                let (id, len) = if one_byte {
                    let id = tag >> 4;
                    if id == 0 || id == 15 {
                        break;
                    }
                    (id, (tag & 15) + 1)
                } else {
                    let (&len, tail) = data.split_first().ok_or(RtpError::Extension)?;
                    data = tail;
                    (tag, len)
                };
                if ext_count >= MAX_RTP_EXTENSIONS {
                    return Err(RtpError::Extension);
                }
                let (value, tail) = data
                    .split_at_checked(len as usize)
                    .ok_or(RtpError::Extension)?;
                ext_count += 1;
                on_ext(id, value);
                data = tail;
            }
        }
    }
    let payload_offset = buf.len() - rest.len();
    if flags & 0x20 != 0 {
        let pad = *rest.last().ok_or(RtpError::Padding)? as usize;
        if pad == 0 || pad > rest.len() {
            return Err(RtpError::Padding);
        }
        rest = &rest[..rest.len() - pad];
    }
    Ok((
        RawRtp {
            marker: pt & 0x80 != 0,
            payload_type: pt & 0x7f,
            sequence: u16::from_be_bytes([seq_hi, seq_lo]),
            timestamp: u32::from_be_bytes(words[1]),
            ssrc: u32::from_be_bytes(words[2]),
            payload: rest,
            payload_offset,
        },
        sources,
    ))
}

impl<'a> RtpPacket<'a> {
    /// Parse and validate an RTP packet without allocating.
    pub fn parse_raw(buf: &'a [u8]) -> Result<RawRtp<'a>, RtpError> {
        parse_fields(buf, |_, _| {}).map(|(raw, _)| raw)
    }

    /// Parse and validate an RTP packet.
    pub fn parse(buf: &'a [u8]) -> Result<Self, RtpError> {
        let mut extensions = Vec::new();
        let (raw, sources) = parse_fields(buf, |id, value| {
            extensions.push(Extension {
                id,
                data: value.to_vec(),
            });
        })?;
        let header = RtpHeader {
            marker: raw.marker,
            payload_type: raw.payload_type,
            sequence: raw.sequence,
            timestamp: raw.timestamp,
            ssrc: raw.ssrc,
            csrcs: sources
                .as_chunks::<4>()
                .0
                .iter()
                .copied()
                .map(u32::from_be_bytes)
                .collect(),
            extensions,
        };
        Ok(RtpPacket {
            header,
            payload: raw.payload,
            payload_offset: raw.payload_offset,
        })
    }
}

/// Extract the RFC 6464 client-to-mixer audio level extension (`ext_id`) without allocating.
pub fn parse_audio_level_ext(buf: &[u8], ext_id: u8) -> Option<AudioLevelExt> {
    if ext_id == 0 || buf.len() < RTP_FIXED_HEADER_LEN || (buf[0] & 0x10) == 0 {
        return None;
    }
    let mut found = None;
    parse_fields(buf, |id, val| {
        if found.is_none() && id == ext_id && val.len() == 1 {
            found = Some(AudioLevelExt {
                dbov: val[0] & 0x7f,
                voice: (val[0] & 0x80) != 0,
            });
        }
    })
    .ok()?;
    found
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

    #[test]
    fn reserved_one_byte_header_stops_parsing() {
        let wire = build(
            &RtpHeader::default(),
            Some((0xBEDE, &[0x01, 0, 0x10, 1])),
            b"audio",
        );
        let packet = RtpPacket::parse(&wire).unwrap();
        assert!(packet.header.extensions.is_empty());
        assert_eq!(packet.payload, b"audio");
    }

    #[test]
    fn parse_raw_and_extension_cap() {
        let mut ext_data = Vec::new();
        for i in 0..MAX_RTP_EXTENSIONS {
            ext_data.push((i % 14 + 1) as u8);
            ext_data.push(0);
        }
        let h = RtpHeader {
            marker: true,
            payload_type: 111,
            sequence: 7,
            timestamp: 960,
            ssrc: 0x1234,
            csrcs: vec![1, 2],
            extensions: vec![],
        };
        let ok_wire = build(&h, Some((TWO_BYTE_PROFILE, &ext_data)), b"ok");
        let raw = RtpPacket::parse_raw(&ok_wire).unwrap();
        assert!(raw.marker);
        assert_eq!(raw.payload_type, 111);
        assert_eq!(raw.sequence, 7);
        assert_eq!(raw.timestamp, 960);
        assert_eq!(raw.ssrc, 0x1234);
        assert_eq!(raw.payload, b"ok");
        assert_eq!(raw.payload_offset, ok_wire.len() - 2);
        assert_eq!(
            RtpPacket::parse(&ok_wire).unwrap().header.extensions.len(),
            MAX_RTP_EXTENSIONS
        );

        // One more extension exceeds MAX_RTP_EXTENSIONS.
        ext_data.extend_from_slice(&[1, 0, 0, 0]);
        let too_many = build(&h, Some((TWO_BYTE_PROFILE, &ext_data)), b"no");
        assert_eq!(RtpPacket::parse_raw(&too_many), Err(RtpError::Extension));
        assert_eq!(RtpPacket::parse(&too_many), Err(RtpError::Extension));
    }

    #[test]
    fn parses_rfc6464_audio_level_extension() {
        let h = RtpHeader {
            payload_type: 111,
            sequence: 10,
            timestamp: 960,
            ssrc: 0x42,
            csrcs: vec![0x1111, 0x2222],
            extensions: vec![],
            marker: false,
        };
        // One-byte profile: id=1 len=1 (0x10), voice=1 dbov=42 (0xAA), pad.
        let one_byte = build(
            &h,
            Some((ONE_BYTE_PROFILE, &[0x10, 0x80 | 42, 0, 0])),
            b"pcm",
        );
        assert_eq!(
            parse_audio_level_ext(&one_byte, 1),
            Some(AudioLevelExt {
                dbov: 42,
                voice: true
            })
        );
        assert_eq!(parse_audio_level_ext(&one_byte, 2), None);
        assert_eq!(parse_audio_level_ext(&one_byte, 0), None);

        // Two-byte profile: id=12 len=1, voice=0 dbov=127, pad.
        let two_byte = build(&h, Some((TWO_BYTE_PROFILE, &[12, 1, 127, 0])), b"pcm");
        assert_eq!(
            parse_audio_level_ext(&two_byte, 12),
            Some(AudioLevelExt {
                dbov: 127,
                voice: false
            })
        );

        // With RTP padding and dbov=0.
        let mut padded = build(&h, Some((ONE_BYTE_PROFILE, &[0x10, 0x80, 0, 0])), b"abc");
        padded[0] |= 0x20;
        padded.extend_from_slice(&[0, 2]);
        assert_eq!(
            parse_audio_level_ext(&padded, 1),
            Some(AudioLevelExt {
                dbov: 0,
                voice: true
            })
        );

        // X=0 fast path and short buffer.
        let no_ext = build(&h, None, b"abc");
        assert_eq!(parse_audio_level_ext(&no_ext, 1), None);
        assert_eq!(parse_audio_level_ext(&no_ext[..8], 1), None);

        // Wrong extension length (len=2 instead of 1).
        let wrong_len = build(&h, Some((ONE_BYTE_PROFILE, &[0x11, 10, 20, 0])), b"abc");
        assert_eq!(parse_audio_level_ext(&wrong_len, 1), None);

        // Malformed/truncated extension block.
        let bad_ext = build(&h, Some((ONE_BYTE_PROFILE, &[0x1f, 1, 2, 3])), b"abc");
        assert_eq!(parse_audio_level_ext(&bad_ext, 1), None);
        assert_eq!(parse_audio_level_ext(&one_byte[..22], 1), None);
    }
}
