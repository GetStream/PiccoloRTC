//! Hand-coded, single-pass, `#![no_std]` proto3 wire codec for
//! `stream.video.sfu.signal.v2` (`signal.proto`).
//!
//! Uses standard protobuf LEB128 varints (not QUIC varints), non-generic
//! single-pass length backpatching ([`begin_len_delimited`] /
//! [`finish_len_delimited`]), and preserves presence on optional submessages and
//! `oneof` variants so empty messages like `TrackList {}`,
//! `ParticipantMetadata {}`, and `PinList {}` encode their tag + zero-length
//! byte and decode as `Some(...)`.

use alloc::string::String;
use alloc::vec::Vec;

use crate::wire::{decode_uvarint, encode_uvarint as put_varint, uvarint_len, UvarintRead};
use crate::{SignalError, MAX_MESSAGE_BYTES};

const MAX_DEPTH: usize = 16;
const MAX_FIELD_NUMBER: u64 = (1 << 29) - 1;

/// Maximum tracks allowed in a single `Publish`, `Attach.active_tracks`, or `TrackList`.
pub const MAX_TRACKS_PER_LIST: usize = 16;
/// Maximum encodings allowed on a single `Track`.
pub const MAX_ENCODINGS_PER_TRACK: usize = 8;
/// Maximum layers allowed on a single `Track`.
pub const MAX_LAYERS_PER_TRACK: usize = 4;
/// Maximum subscriptions allowed in a single `Subscribe`.
pub const MAX_SUBSCRIPTIONS: usize = 256;
/// Maximum participants decoded from a single `CallState` frame.
pub const MAX_PARTICIPANTS_PER_FRAME: usize = 1024;
/// Maximum inbound track entries decoded from a single frame.
pub const MAX_INBOUND_TRACKS_PER_FRAME: usize = 1024;
/// Maximum remote mutes decoded from a single `SessionUpdate` frame.
pub const MAX_REMOTE_MUTES_PER_FRAME: usize = 64;
/// Maximum publish options decoded from a single `SessionUpdate` frame.
pub const MAX_PUBLISH_OPTIONS_PER_FRAME: usize = 64;
/// Maximum codecs decoded from a single `Attach` frame.
pub const MAX_CODECS_PER_FRAME: usize = 32;
/// Maximum roles decoded from a single `ParticipantMetadata`.
pub const MAX_ROLES_PER_FRAME: usize = 32;
/// Maximum active RIDs or publish layers decoded from a single `PublishOption`.
pub const MAX_ACTIVE_RIDS_PER_FRAME: usize = 16;
/// Maximum u32 entries decoded from a single repeated u32 field.
pub const MAX_U32_LIST_PER_FRAME: usize = 2048;
/// Maximum estimated decoded memory per frame (prevents small-frame expansion bombs).
pub const MAX_DECODED_BYTES_PER_FRAME: usize = 2 * 1024 * 1024;
// Universal 1-byte wire frame type registry shared across QUIC datagrams,
// QUIC Stream 0, TLS/TCP, WSS, and QUIC unidirectional streams.
pub const FRAME_RTP: u8 = 0x00;
pub const FRAME_RTCP: u8 = 0x01;
pub const FRAME_STATS: u8 = 0x02;
pub const FRAME_EPHEMERAL: u8 = 0x03;
pub const FRAME_ATTACH: u8 = 0x10;
pub const FRAME_PUBLISH: u8 = 0x11;
pub const FRAME_SUBSCRIBE: u8 = 0x12;
pub const FRAME_CLIENT_CLOSE: u8 = 0x13;
pub const FRAME_CLIENT_EVENT: u8 = 0x14;
pub const FRAME_ATTACHED: u8 = 0x20;
pub const FRAME_CALL_STATE: u8 = 0x21;
pub const FRAME_SESSION_UPDATE: u8 = 0x22;
pub const FRAME_MIGRATE: u8 = 0x23;
pub const FRAME_SERVER_CLOSE: u8 = 0x24;
pub const FRAME_SERVER_EVENT: u8 = 0x25;
pub const FRAME_FRAGMENT: u8 = 0x30;

/// Fixed header bytes after `FRAME_FRAGMENT` (`0x30`): `[u32 BE msg_id][u8 chunk_idx][u8 flags]`.
pub const FRAGMENT_HEADER_BYTES: usize = 6;
/// Flag bit marking non-final chunks in a `FRAME_FRAGMENT` sequence.
pub const FRAGMENT_FLAG_MORE: u8 = 0x01;

/// Maximum UTF-8 byte length of `CustomEvent.name` (must be non-empty, no NUL).
pub const MAX_CUSTOM_EVENT_NAME: usize = 64;
/// Unified single-frame reliable `CustomEvent.data` cap on Stream 0 (4 KiB).
pub const MAX_CUSTOM_EVENT_SINGLE_DATA: usize = 4 * 1024;
/// Maximum slice payload per `FRAME_FRAGMENT` chunk on TCP/WSS (4 KiB).
pub const MAX_TUNNEL_FRAGMENT_PAYLOAD: usize = 4 * 1024;
/// Maximum complete reliable `CustomEvent.data` length (256 KiB).
pub const MAX_CUSTOM_EVENT_DATA: usize = 256 * 1024;
/// Maximum fragment count allowed per `msg_id` (`256 KiB + 66 B` fits in `65 * 4 KiB`).
pub const MAX_WIRE_FRAGMENTS: usize = 65;
/// Maximum concurrent in-flight wire fragment reassemblies per link.
pub const MAX_INFLIGHT_FRAGMENTS: usize = 4;
/// Maximum buffered bytes across active fragment reassemblies per link (512 KiB).
pub const MAX_INFLIGHT_FRAGMENT_BYTES: usize = 512 * 1024;
/// Maximum raw `[type][payload]` carried on one QUIC unidirectional stream.
pub const MAX_UNI_STREAM_MESSAGE_BYTES: usize = MAX_CUSTOM_EVENT_DATA + 128;
/// Maximum concurrent inbound QUIC unidirectional streams per connection.
pub const MAX_INCOMING_UNI_STREAMS: usize = 16;
/// Maximum byte length of `CustomEvent.data` on `FLOW_EPHEMERAL` (no chunking).
pub const MAX_UNRELIABLE_CUSTOM_EVENT_DATA: usize = 1100;

/// Validate `CustomEvent` bounds for reliable or unreliable delivery.
#[inline]
pub fn validate_custom_event(name: &str, data: &[u8], reliable: bool) -> bool {
    let max = if reliable {
        MAX_CUSTOM_EVENT_DATA
    } else {
        MAX_UNRELIABLE_CUSTOM_EVENT_DATA
    };
    !name.is_empty()
        && name.len() <= MAX_CUSTOM_EVENT_NAME
        && !name.as_bytes().contains(&0)
        && data.len() <= max
}

/// Encode `[u8 name_len][utf8 name][data]` into `dst`.
pub fn encode_custom_event_payload_into(
    name: &str,
    data: &[u8],
    reliable: bool,
    dst: &mut Vec<u8>,
) -> Result<(), SignalError> {
    if !validate_custom_event(name, data, reliable) {
        return Err(SignalError::Invalid("invalid custom event"));
    }
    dst.clear();
    dst.reserve(1 + name.len() + data.len());
    dst.push(name.len() as u8);
    dst.extend_from_slice(name.as_bytes());
    dst.extend_from_slice(data);
    Ok(())
}

/// Encode `[frame_type][u8 name_len][utf8 name][data]` into `dst`.
pub fn encode_custom_event_into(
    frame_type: u8,
    name: &str,
    data: &[u8],
    dst: &mut Vec<u8>,
) -> Result<(), SignalError> {
    if frame_type != FRAME_CLIENT_EVENT && frame_type != FRAME_SERVER_EVENT {
        return Err(SignalError::Invalid("invalid custom event frame type"));
    }
    if !validate_custom_event(name, data, true) {
        return Err(SignalError::Invalid("invalid custom event"));
    }
    dst.clear();
    dst.reserve(2 + name.len() + data.len());
    dst.push(frame_type);
    dst.push(name.len() as u8);
    dst.extend_from_slice(name.as_bytes());
    dst.extend_from_slice(data);
    Ok(())
}

/// Decode `[u8 name_len][utf8 name][data]` (without leading frame type byte).
pub fn decode_custom_event(payload: &[u8], reliable: bool) -> Result<CustomEvent, SignalError> {
    if payload.len() < 2 {
        return Err(SignalError::Invalid("truncated custom event"));
    }
    let name_len = payload[0] as usize;
    if name_len == 0 || name_len > MAX_CUSTOM_EVENT_NAME || 1 + name_len > payload.len() {
        return Err(SignalError::Invalid("invalid custom event name len"));
    }
    let name = core::str::from_utf8(&payload[1..1 + name_len])
        .map_err(|_| SignalError::Proto(ProtoError::InvalidUtf8))?;
    let data = &payload[1 + name_len..];
    if !validate_custom_event(name, data, reliable) {
        return Err(SignalError::Invalid("invalid custom event"));
    }
    Ok(CustomEvent {
        name: String::from(name),
        data: data.to_vec(),
    })
}

/// Encode one `FRAME_FRAGMENT` (`0x30`) frame into `dst`.
pub fn encode_fragment_into(
    msg_id: u32,
    chunk_idx: u8,
    more: bool,
    slice: &[u8],
    dst: &mut Vec<u8>,
) {
    dst.clear();
    dst.reserve(1 + FRAGMENT_HEADER_BYTES + slice.len());
    dst.push(FRAME_FRAGMENT);
    dst.extend_from_slice(&msg_id.to_be_bytes());
    dst.push(chunk_idx);
    dst.push(if more { FRAGMENT_FLAG_MORE } else { 0 });
    dst.extend_from_slice(slice);
}

/// Errors returned while decoding a proto3 Signal v2 frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtoError {
    Truncated,
    InvalidVarint,
    InvalidTag,
    InvalidWireType(u8),
    InvalidUtf8,
    DepthExceeded,
    LengthOverflow,
    LimitExceeded,
}

impl core::fmt::Display for ProtoError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Truncated => f.write_str("truncated proto buffer"),
            Self::InvalidVarint => f.write_str("invalid proto varint"),
            Self::InvalidTag => f.write_str("invalid proto tag"),
            Self::InvalidWireType(wt) => write!(f, "invalid proto wire type {wt}"),
            Self::InvalidUtf8 => f.write_str("invalid utf-8 string"),
            Self::DepthExceeded => f.write_str("message nesting depth exceeded"),
            Self::LengthOverflow => f.write_str("length-delimited field exceeds bounds"),
            Self::LimitExceeded => f.write_str("decoded element or memory limit exceeded"),
        }
    }
}

impl core::error::Error for ProtoError {}

// -----------------------------------------------------------------------------
// Low-level proto3 primitives
// -----------------------------------------------------------------------------

const WT_VARINT: u8 = 0;
const WT_FIXED64: u8 = 1;
const WT_BYTES: u8 = 2;
const WT_START_GROUP: u8 = 3;
const WT_END_GROUP: u8 = 4;
const WT_FIXED32: u8 = 5;

fn put_tag(field: u32, wt: u8, dst: &mut Vec<u8>) {
    put_varint(((field as u64) << 3) | (wt as u64), dst);
}

/// Non-generic single-pass length-delimited framing: writes `field` tag and a
/// 1-byte placeholder, returning the placeholder index for
/// [`finish_len_delimited`].
fn begin_len_delimited(field: u32, dst: &mut Vec<u8>) -> usize {
    put_tag(field, WT_BYTES, dst);
    let len_pos = dst.len();
    dst.push(0);
    len_pos
}

/// Backpatches the length byte reserved by [`begin_len_delimited`], shifting
/// in-place only when the encoded body is >= 128 bytes.
#[inline(never)]
fn finish_len_delimited(len_pos: usize, dst: &mut Vec<u8>) {
    let body_start = len_pos + 1;
    let len = dst.len() - body_start;
    if len < 0x80 {
        dst[len_pos] = len as u8;
    } else {
        let vlen = uvarint_len(len as u64);
        let extra = vlen - 1;
        dst.resize(dst.len() + extra, 0);
        dst.copy_within(body_start..body_start + len, body_start + extra);
        let mut v = len as u64;
        for i in 0..vlen {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            dst[len_pos + i] = b;
        }
    }
}

fn put_u32_field(field: u32, v: u32, dst: &mut Vec<u8>) {
    if v != 0 {
        put_tag(field, WT_VARINT, dst);
        put_varint(v as u64, dst);
    }
}

#[inline]
fn put_enum_varint(v: u32, dst: &mut Vec<u8>) {
    // Protobuf enums are signed int32; negative values sign-extend to 10-byte varints.
    put_varint(v as i32 as i64 as u64, dst);
}

fn put_enum_field(field: u32, v: u32, dst: &mut Vec<u8>) {
    if v != 0 {
        put_tag(field, WT_VARINT, dst);
        put_enum_varint(v, dst);
    }
}

fn charge_budget(budget: &mut usize, bytes: usize) -> Result<(), ProtoError> {
    if *budget < bytes {
        return Err(ProtoError::LimitExceeded);
    }
    *budget -= bytes;
    Ok(())
}

fn check_vec_cap(len: usize, max: usize) -> Result<(), ProtoError> {
    if len >= max {
        Err(ProtoError::LimitExceeded)
    } else {
        Ok(())
    }
}

fn put_bool_field(field: u32, v: bool, dst: &mut Vec<u8>) {
    if v {
        put_tag(field, WT_VARINT, dst);
        dst.push(1);
    }
}

fn put_fixed32_field(field: u32, v: u32, dst: &mut Vec<u8>) {
    if v != 0 {
        put_tag(field, WT_FIXED32, dst);
        dst.extend_from_slice(&v.to_le_bytes());
    }
}

fn put_bytes_field(field: u32, b: &[u8], dst: &mut Vec<u8>) {
    if !b.is_empty() {
        put_tag(field, WT_BYTES, dst);
        put_varint(b.len() as u64, dst);
        dst.extend_from_slice(b);
    }
}

fn put_str_field(field: u32, s: &str, dst: &mut Vec<u8>) {
    put_bytes_field(field, s.as_bytes(), dst);
}

fn put_str_always(field: u32, s: &str, dst: &mut Vec<u8>) {
    put_tag(field, WT_BYTES, dst);
    put_varint(s.len() as u64, dst);
    dst.extend_from_slice(s.as_bytes());
}

fn put_packed_u32_field(field: u32, vals: &[u32], dst: &mut Vec<u8>) {
    if vals.is_empty() {
        return;
    }
    let pos = begin_len_delimited(field, dst);
    for &v in vals {
        put_varint(v as u64, dst);
    }
    finish_len_delimited(pos, dst);
}

#[derive(Clone, Copy)]
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline(never)]
    fn read_varint(&mut self) -> Result<u64, ProtoError> {
        match decode_uvarint(&self.buf[self.pos..]) {
            UvarintRead::Complete(value, n) if n == uvarint_len(value) => {
                self.pos += n;
                Ok(value)
            }
            UvarintRead::Incomplete => Err(ProtoError::Truncated),
            _ => Err(ProtoError::InvalidVarint),
        }
    }

    fn read_u32(&mut self) -> Result<u32, ProtoError> {
        u32::try_from(self.read_varint()?).map_err(|_| ProtoError::InvalidVarint)
    }

    fn enum_val(&mut self, wt: u8) -> Result<u32, ProtoError> {
        if wt != WT_VARINT {
            return Err(ProtoError::InvalidWireType(wt));
        }
        let value = self.read_varint()?;
        // Negative int32 enum values are sign extended to 64 bits.
        if value > u64::from(u32::MAX) && value < i32::MIN as u64 {
            return Err(ProtoError::InvalidVarint);
        }
        Ok(value as u32)
    }

    fn read_tag(&mut self) -> Result<(u32, u8), ProtoError> {
        let raw = self.read_varint()?;
        let field = raw >> 3;
        if field == 0 || field > MAX_FIELD_NUMBER {
            return Err(ProtoError::InvalidTag);
        }
        Ok((field as u32, (raw & 0x07) as u8))
    }

    fn read_fixed32(&mut self) -> Result<u32, ProtoError> {
        let end = self.pos.checked_add(4).ok_or(ProtoError::LengthOverflow)?;
        if end > self.buf.len() {
            return Err(ProtoError::Truncated);
        }
        let v = u32::from_le_bytes([
            self.buf[self.pos],
            self.buf[self.pos + 1],
            self.buf[self.pos + 2],
            self.buf[self.pos + 3],
        ]);
        self.pos = end;
        Ok(v)
    }

    #[inline(never)]
    fn read_bytes(&mut self) -> Result<&'a [u8], ProtoError> {
        let len = self.read_varint()?;
        if len > (self.buf.len() - self.pos) as u64 {
            return Err(ProtoError::Truncated);
        }
        let end = self.pos + len as usize;
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    #[inline(never)]
    fn u32_val(&mut self, wt: u8) -> Result<u32, ProtoError> {
        if wt != WT_VARINT {
            return Err(ProtoError::InvalidWireType(wt));
        }
        self.read_u32()
    }

    #[inline(never)]
    fn bool_val(&mut self, wt: u8) -> Result<bool, ProtoError> {
        if wt != WT_VARINT {
            return Err(ProtoError::InvalidWireType(wt));
        }
        Ok(self.read_varint()? != 0)
    }

    #[inline(never)]
    fn fixed32_val(&mut self, wt: u8) -> Result<u32, ProtoError> {
        if wt != WT_FIXED32 {
            return Err(ProtoError::InvalidWireType(wt));
        }
        self.read_fixed32()
    }

    #[inline(never)]
    fn bytes_val(&mut self, wt: u8) -> Result<&'a [u8], ProtoError> {
        if wt != WT_BYTES {
            return Err(ProtoError::InvalidWireType(wt));
        }
        self.read_bytes()
    }

    #[inline(never)]
    fn str_val(&mut self, wt: u8) -> Result<&'a str, ProtoError> {
        core::str::from_utf8(self.bytes_val(wt)?).map_err(|_| ProtoError::InvalidUtf8)
    }

    #[inline(never)]
    fn read_str_into(
        &mut self,
        wt: u8,
        dst: &mut String,
        budget: &mut usize,
    ) -> Result<(), ProtoError> {
        let s = self.str_val(wt)?;
        charge_budget(budget, s.len())?;
        dst.clear();
        dst.push_str(s);
        Ok(())
    }

    #[inline(never)]
    fn read_u32_list(
        &mut self,
        wt: u8,
        out: &mut Vec<u32>,
        max: usize,
        budget: &mut usize,
    ) -> Result<(), ProtoError> {
        match wt {
            WT_VARINT => {
                check_vec_cap(out.len(), max)?;
                charge_budget(budget, core::mem::size_of::<u32>())?;
                out.push(self.read_u32()?);
                Ok(())
            }
            WT_BYTES => {
                let mut sub = Reader::new(self.read_bytes()?);
                while !sub.is_empty() {
                    check_vec_cap(out.len(), max)?;
                    charge_budget(budget, core::mem::size_of::<u32>())?;
                    out.push(sub.read_u32()?);
                }
                Ok(())
            }
            _ => Err(ProtoError::InvalidWireType(wt)),
        }
    }

    #[inline(never)]
    fn skip_non_group(&mut self, wt: u8) -> Result<(), ProtoError> {
        match wt {
            WT_VARINT => {
                let _ = self.read_varint()?;
                Ok(())
            }
            WT_FIXED64 => {
                let end = self.pos.checked_add(8).ok_or(ProtoError::LengthOverflow)?;
                if end > self.buf.len() {
                    return Err(ProtoError::Truncated);
                }
                self.pos = end;
                Ok(())
            }
            WT_BYTES => {
                let _ = self.read_bytes()?;
                Ok(())
            }
            WT_FIXED32 => {
                let _ = self.read_fixed32()?;
                Ok(())
            }
            _ => Err(ProtoError::InvalidWireType(wt)),
        }
    }

    #[inline(never)]
    fn skip_group(&mut self, start_field: u32, depth: usize) -> Result<(), ProtoError> {
        if depth >= MAX_DEPTH {
            return Err(ProtoError::DepthExceeded);
        }
        let mut stack = [0u32; MAX_DEPTH];
        let mut sp = 1usize;
        stack[0] = start_field;
        while sp > 0 {
            let (f, wt) = self.read_tag()?;
            match wt {
                WT_START_GROUP => {
                    if depth + sp >= MAX_DEPTH {
                        return Err(ProtoError::DepthExceeded);
                    }
                    stack[sp] = f;
                    sp += 1;
                }
                WT_END_GROUP => {
                    sp -= 1;
                    if stack[sp] != f {
                        return Err(ProtoError::InvalidTag);
                    }
                }
                _ => self.skip_non_group(wt)?,
            }
        }
        Ok(())
    }

    #[inline(never)]
    fn skip(&mut self, field: u32, wt: u8, depth: usize) -> Result<(), ProtoError> {
        if wt == WT_START_GROUP {
            self.skip_group(field, depth)
        } else {
            self.skip_non_group(wt)
        }
    }
}

fn check_depth(depth: usize) -> Result<usize, ProtoError> {
    if depth >= MAX_DEPTH {
        Err(ProtoError::DepthExceeded)
    } else {
        Ok(depth + 1)
    }
}

macro_rules! put_msg {
    ($field:expr, $msg:expr, $dst:expr) => {{
        let p = begin_len_delimited($field, $dst);
        $msg.encode_into($dst);
        finish_len_delimited(p, $dst);
    }};
}

// -----------------------------------------------------------------------------
// Enums
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TrackType {
    #[default]
    Unspecified,
    Audio,
    Video,
    ScreenShare,
    ScreenShareAudio,
    Unknown(u32),
}

impl TrackType {
    pub fn to_u32(self) -> u32 {
        match self {
            Self::Unspecified => 0,
            Self::Audio => 1,
            Self::Video => 2,
            Self::ScreenShare => 3,
            Self::ScreenShareAudio => 4,
            Self::Unknown(v) => v,
        }
    }

    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Unspecified,
            1 => Self::Audio,
            2 => Self::Video,
            3 => Self::ScreenShare,
            4 => Self::ScreenShareAudio,
            other => Self::Unknown(other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CodecId {
    #[default]
    Unspecified,
    Opus,
    Vp8,
    H264,
    Vp9,
    Av1,
    Pcmu,
    Pcma,
    Unknown(u32),
}

impl CodecId {
    pub fn to_u32(self) -> u32 {
        match self {
            Self::Unspecified => 0,
            Self::Opus => 1,
            Self::Vp8 => 2,
            Self::H264 => 3,
            Self::Vp9 => 4,
            Self::Av1 => 5,
            Self::Pcmu => 6,
            Self::Pcma => 7,
            Self::Unknown(v) => v,
        }
    }

    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Unspecified,
            1 => Self::Opus,
            2 => Self::Vp8,
            3 => Self::H264,
            4 => Self::Vp9,
            5 => Self::Av1,
            6 => Self::Pcmu,
            7 => Self::Pcma,
            other => Self::Unknown(other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CloseCode {
    #[default]
    Unspecified,
    Leave,
    Replaced,
    Kicked,
    CallEnded,
    Drain,
    ResumeExpired,
    Unauthorized,
    Forbidden,
    CallFull,
    E2eeRequired,
    StaleGeneration,
    Invalid,
    Unavailable,
    Unknown(u32),
}

impl CloseCode {
    /// The `snake_case` name the SDKs report.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::Leave => "leave",
            Self::Replaced => "replaced",
            Self::Kicked => "kicked",
            Self::CallEnded => "call_ended",
            Self::Drain => "drain",
            Self::ResumeExpired => "resume_expired",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::CallFull => "call_full",
            Self::E2eeRequired => "e2ee_required",
            Self::StaleGeneration => "stale_generation",
            Self::Invalid => "invalid",
            Self::Unavailable => "unavailable",
            Self::Unknown(_) => "unknown",
        }
    }

    pub fn to_u32(self) -> u32 {
        match self {
            Self::Unspecified => 0,
            Self::Leave => 1,
            Self::Replaced => 2,
            Self::Kicked => 3,
            Self::CallEnded => 4,
            Self::Drain => 5,
            Self::ResumeExpired => 6,
            Self::Unauthorized => 7,
            Self::Forbidden => 8,
            Self::CallFull => 9,
            Self::E2eeRequired => 10,
            Self::StaleGeneration => 11,
            Self::Invalid => 12,
            Self::Unavailable => 13,
            Self::Unknown(v) => v,
        }
    }

    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Unspecified,
            1 => Self::Leave,
            2 => Self::Replaced,
            3 => Self::Kicked,
            4 => Self::CallEnded,
            5 => Self::Drain,
            6 => Self::ResumeExpired,
            7 => Self::Unauthorized,
            8 => Self::Forbidden,
            9 => Self::CallFull,
            10 => Self::E2eeRequired,
            11 => Self::StaleGeneration,
            12 => Self::Invalid,
            13 => Self::Unavailable,
            other => Self::Unknown(other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TrackUnpublishReason {
    #[default]
    Unspecified,
    UserMuted,
    PermissionRevoked,
    Moderation,
    UnsupportedCodec,
    Unknown(u32),
}

impl TrackUnpublishReason {
    pub fn to_u32(self) -> u32 {
        match self {
            Self::Unspecified => 0,
            Self::UserMuted => 1,
            Self::PermissionRevoked => 2,
            Self::Moderation => 3,
            Self::UnsupportedCodec => 4,
            Self::Unknown(v) => v,
        }
    }

    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Unspecified,
            1 => Self::UserMuted,
            2 => Self::PermissionRevoked,
            3 => Self::Moderation,
            4 => Self::UnsupportedCodec,
            other => Self::Unknown(other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GoAwayReason {
    #[default]
    Unspecified,
    ShuttingDown,
    Rebalance,
    Unknown(u32),
}

impl GoAwayReason {
    pub fn to_u32(self) -> u32 {
        match self {
            Self::Unspecified => 0,
            Self::ShuttingDown => 1,
            Self::Rebalance => 2,
            Self::Unknown(v) => v,
        }
    }

    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Unspecified,
            1 => Self::ShuttingDown,
            2 => Self::Rebalance,
            other => Self::Unknown(other),
        }
    }
}

// -----------------------------------------------------------------------------
// Envelopes
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum SfuRequest {
    Attach(Attach),
    Publish(Publish),
    Subscribe(Subscribe),
    Close(Close),
    CustomEvent(CustomEvent),
}

impl SfuRequest {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        match self {
            Self::Attach(m) => {
                dst.push(FRAME_ATTACH);
                m.encode_into(dst);
            }
            Self::Publish(m) => {
                dst.push(FRAME_PUBLISH);
                m.encode_into(dst);
            }
            Self::Subscribe(m) => {
                dst.push(FRAME_SUBSCRIBE);
                m.encode_into(dst);
            }
            Self::Close(m) => {
                dst.push(FRAME_CLIENT_CLOSE);
                m.encode_into(dst);
            }
            Self::CustomEvent(m) => {
                if m.name.len() > u8::MAX as usize {
                    return;
                }
                dst.push(FRAME_CLIENT_EVENT);
                dst.push(m.name.len() as u8);
                dst.extend_from_slice(m.name.as_bytes());
                dst.extend_from_slice(&m.data);
            }
        }
    }

    /// Clear `dst` and encode `[type][payload]`, enforcing `1..=MAX_MESSAGE_BYTES`.
    /// On error, `dst` is left empty.
    pub fn encode_frame_into(&self, dst: &mut Vec<u8>) -> Result<(), SignalError> {
        dst.clear();
        if let Self::CustomEvent(m) = self {
            if !validate_custom_event(&m.name, &m.data, true)
                || m.data.len() > MAX_CUSTOM_EVENT_SINGLE_DATA
            {
                return Err(SignalError::Invalid("invalid custom event"));
            }
        }
        self.encode_into(dst);
        finish_frame(dst)
    }

    /// Encode an `Attach` frame `[0x10][proto3 Attach]` from borrowed slices.
    #[allow(clippy::too_many_arguments)]
    pub fn encode_attach_frame_into(
        mode: Option<&AttachMode>,
        generation: u32,
        include_metadata: bool,
        e2ee: bool,
        codecs: &[CodecId],
        active_tracks: Option<&[Track]>,
        subscribe: Option<&Subscribe>,
        dst: &mut Vec<u8>,
    ) -> Result<(), SignalError> {
        dst.clear();
        dst.push(FRAME_ATTACH);
        encode_attach_fields(
            mode,
            generation,
            include_metadata,
            e2ee,
            codecs,
            active_tracks,
            subscribe,
            dst,
        );
        finish_frame(dst)
    }

    /// Encode a `Publish` frame `[0x11][proto3 Publish]` from borrowed slices.
    pub fn encode_publish_frame_into(
        tracks: &[Track],
        dst: &mut Vec<u8>,
    ) -> Result<(), SignalError> {
        dst.clear();
        dst.push(FRAME_PUBLISH);
        for t in tracks {
            put_msg!(1, t, dst);
        }
        finish_frame(dst)
    }

    /// Encode a `Subscribe` frame `[0x12][proto3 Subscribe]` from borrowed slices.
    pub fn encode_subscribe_frame_into(
        subscriptions: &[TrackSubscription],
        dst: &mut Vec<u8>,
    ) -> Result<(), SignalError> {
        dst.clear();
        dst.push(FRAME_SUBSCRIBE);
        for s in subscriptions {
            put_msg!(1, s, dst);
        }
        finish_frame(dst)
    }

    pub fn decode(buf: &[u8]) -> Result<Option<Self>, ProtoError> {
        let (&ft, body) = buf.split_first().ok_or(ProtoError::Truncated)?;
        let mut budget = MAX_DECODED_BYTES_PER_FRAME;
        let out = match ft {
            FRAME_ATTACH => Self::Attach(Attach::decode_at(body, 1, &mut budget)?),
            FRAME_PUBLISH => Self::Publish(Publish::decode_at(body, 1, &mut budget)?),
            FRAME_SUBSCRIBE => Self::Subscribe(Subscribe::decode_at(body, 1, &mut budget)?),
            FRAME_CLIENT_CLOSE => Self::Close(Close::decode_at(body, 1, &mut budget)?),
            FRAME_CLIENT_EVENT => {
                let ce = decode_custom_event(body, true).map_err(|_| ProtoError::LimitExceeded)?;
                Self::CustomEvent(ce)
            }
            _ => return Ok(None),
        };
        Ok(Some(out))
    }
}

fn finish_frame(dst: &mut Vec<u8>) -> Result<(), SignalError> {
    let len = dst.len();
    if len == 0 || len > MAX_MESSAGE_BYTES {
        dst.clear();
        return Err(SignalError::InvalidFrameLength(len));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn encode_attach_fields(
    mode: Option<&AttachMode>,
    generation: u32,
    include_metadata: bool,
    e2ee: bool,
    codecs: &[CodecId],
    active_tracks: Option<&[Track]>,
    subscribe: Option<&Subscribe>,
    dst: &mut Vec<u8>,
) {
    // Emit regular fields before oneof `mode` to match vtproto's exact byte order.
    put_u32_field(3, generation, dst);
    put_bool_field(4, include_metadata, dst);
    put_bool_field(5, e2ee, dst);
    if !codecs.is_empty() {
        let p = begin_len_delimited(6, dst);
        for c in codecs {
            put_enum_varint(c.to_u32(), dst);
        }
        finish_len_delimited(p, dst);
    }
    if let Some(tracks) = active_tracks {
        let p = begin_len_delimited(7, dst);
        for tr in tracks {
            put_msg!(1, tr, dst);
        }
        finish_len_delimited(p, dst);
    }
    if let Some(sub) = subscribe {
        put_msg!(8, sub, dst);
    }
    match mode {
        Some(AttachMode::Join(j)) => put_msg!(1, j, dst),
        Some(AttachMode::Resume(r)) => put_msg!(2, r, dst),
        None => {}
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SfuEvent {
    Attached(Attached),
    CallState(CallState),
    SessionUpdate(SessionUpdate),
    Migrate(Migrate),
    Close(Close),
    CustomEvent(CustomEvent),
}

impl SfuEvent {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        match self {
            Self::Attached(m) => {
                dst.push(FRAME_ATTACHED);
                m.encode_into(dst);
            }
            Self::CallState(m) => {
                dst.push(FRAME_CALL_STATE);
                m.encode_into(dst);
            }
            Self::SessionUpdate(m) => {
                dst.push(FRAME_SESSION_UPDATE);
                m.encode_into(dst);
            }
            Self::Migrate(m) => {
                dst.push(FRAME_MIGRATE);
                m.encode_into(dst);
            }
            Self::Close(m) => {
                dst.push(FRAME_SERVER_CLOSE);
                m.encode_into(dst);
            }
            Self::CustomEvent(m) => {
                if m.name.len() > u8::MAX as usize {
                    return;
                }
                dst.push(FRAME_SERVER_EVENT);
                dst.push(m.name.len() as u8);
                dst.extend_from_slice(m.name.as_bytes());
                dst.extend_from_slice(&m.data);
            }
        }
    }

    /// Clear `dst` and encode `[type][payload]`, enforcing `1..=MAX_MESSAGE_BYTES`.
    /// On error, `dst` is left empty.
    pub fn encode_frame_into(&self, dst: &mut Vec<u8>) -> Result<(), SignalError> {
        dst.clear();
        if let Self::CustomEvent(m) = self {
            if !validate_custom_event(&m.name, &m.data, true)
                || m.data.len() > MAX_CUSTOM_EVENT_SINGLE_DATA
            {
                return Err(SignalError::Invalid("invalid custom event"));
            }
        }
        self.encode_into(dst);
        finish_frame(dst)
    }

    pub fn decode(buf: &[u8]) -> Result<Option<Self>, ProtoError> {
        let (&ft, body) = buf.split_first().ok_or(ProtoError::Truncated)?;
        let mut budget = MAX_DECODED_BYTES_PER_FRAME;
        let out = match ft {
            FRAME_ATTACHED => Self::Attached(Attached::decode_at(body, 1, &mut budget)?),
            FRAME_CALL_STATE => Self::CallState(CallState::decode_at(body, 1, &mut budget)?),
            FRAME_SESSION_UPDATE => {
                Self::SessionUpdate(SessionUpdate::decode_at(body, 1, &mut budget)?)
            }
            FRAME_MIGRATE => Self::Migrate(Migrate::decode_at(body, 1, &mut budget)?),
            FRAME_SERVER_CLOSE => Self::Close(Close::decode_at(body, 1, &mut budget)?),
            FRAME_SERVER_EVENT => {
                let ce = decode_custom_event(body, true).map_err(|_| ProtoError::LimitExceeded)?;
                Self::CustomEvent(ce)
            }
            _ => return Ok(None),
        };
        Ok(Some(out))
    }
}

// -----------------------------------------------------------------------------
// Messages
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClientDetails {
    pub sdk: String,
    pub sdk_version: String,
    pub os: String,
    pub device: String,
}

impl ClientDetails {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_str_field(1, &self.sdk, dst);
        put_str_field(2, &self.sdk_version, dst);
        put_str_field(3, &self.os, dst);
        put_str_field(4, &self.device, dst);
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => r.read_str_into(wt, &mut self.sdk, budget)?,
                2 => r.read_str_into(wt, &mut self.sdk_version, budget)?,
                3 => r.read_str_into(wt, &mut self.os, budget)?,
                4 => r.read_str_into(wt, &mut self.device, budget)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CallGrants {
    pub can_publish_audio: bool,
    pub can_publish_video: bool,
    pub can_screenshare: bool,
}

impl CallGrants {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_bool_field(1, self.can_publish_audio, dst);
        put_bool_field(2, self.can_publish_video, dst);
        put_bool_field(3, self.can_screenshare, dst);
    }
    fn merge(&mut self, buf: &[u8], depth: usize, _budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.can_publish_audio = r.bool_val(wt)?,
                2 => self.can_publish_video = r.bool_val(wt)?,
                3 => self.can_screenshare = r.bool_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Join {
    pub token: Vec<u8>,
    pub call_cid: String,
    pub unified_session_id: String,
    pub client_details: Option<ClientDetails>,
}

impl Join {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_bytes_field(1, &self.token, dst);
        put_str_field(2, &self.call_cid, dst);
        put_str_field(3, &self.unified_session_id, dst);
        if let Some(d) = &self.client_details {
            put_msg!(4, d, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    let b = r.bytes_val(wt)?;
                    charge_budget(budget, b.len())?;
                    self.token = b.to_vec();
                }
                2 => r.read_str_into(wt, &mut self.call_cid, budget)?,
                3 => r.read_str_into(wt, &mut self.unified_session_id, budget)?,
                4 => {
                    let sub = r.bytes_val(wt)?;
                    self.client_details
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Resume {
    pub token: Vec<u8>,
    pub epoch: u32,
    pub state_version: u32,
}

impl Resume {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_bytes_field(1, &self.token, dst);
        put_fixed32_field(2, self.epoch, dst);
        put_u32_field(3, self.state_version, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    let b = r.bytes_val(wt)?;
                    charge_budget(budget, b.len())?;
                    self.token = b.to_vec();
                }
                2 => self.epoch = r.fixed32_val(wt)?,
                3 => self.state_version = r.u32_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachMode {
    Join(Join),
    Resume(Resume),
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Attach {
    pub mode: Option<AttachMode>,
    pub generation: u32,
    pub include_metadata: bool,
    pub e2ee: bool,
    pub codecs: Vec<CodecId>,
    pub active_tracks: Option<Vec<Track>>,
    pub subscribe: Option<Subscribe>,
}

impl Attach {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        encode_attach_fields(
            self.mode.as_ref(),
            self.generation,
            self.include_metadata,
            self.e2ee,
            &self.codecs,
            self.active_tracks.as_deref(),
            self.subscribe.as_ref(),
            dst,
        );
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    let sub = r.bytes_val(wt)?;
                    let j = match self.mode.take() {
                        Some(AttachMode::Join(mut prev)) => {
                            prev.merge(sub, next, budget)?;
                            prev
                        }
                        _ => Join::decode_at(sub, next, budget)?,
                    };
                    self.mode = Some(AttachMode::Join(j));
                }
                2 => {
                    let sub = r.bytes_val(wt)?;
                    let res = match self.mode.take() {
                        Some(AttachMode::Resume(mut prev)) => {
                            prev.merge(sub, next, budget)?;
                            prev
                        }
                        _ => Resume::decode_at(sub, next, budget)?,
                    };
                    self.mode = Some(AttachMode::Resume(res));
                }
                3 => self.generation = r.u32_val(wt)?,
                4 => self.include_metadata = r.bool_val(wt)?,
                5 => self.e2ee = r.bool_val(wt)?,
                6 => match wt {
                    WT_VARINT => {
                        check_vec_cap(self.codecs.len(), MAX_CODECS_PER_FRAME)?;
                        charge_budget(budget, core::mem::size_of::<CodecId>())?;
                        self.codecs.push(CodecId::from_u32(r.enum_val(wt)?));
                    }
                    WT_BYTES => {
                        let mut sub = Reader::new(r.read_bytes()?);
                        while !sub.is_empty() {
                            check_vec_cap(self.codecs.len(), MAX_CODECS_PER_FRAME)?;
                            charge_budget(budget, core::mem::size_of::<CodecId>())?;
                            self.codecs
                                .push(CodecId::from_u32(sub.enum_val(WT_VARINT)?));
                        }
                    }
                    _ => return Err(ProtoError::InvalidWireType(wt)),
                },
                7 => {
                    let sub = r.bytes_val(wt)?;
                    let tl = self.active_tracks.get_or_insert_with(Vec::new);
                    let mut list = TrackList {
                        tracks: core::mem::take(tl),
                    };
                    list.merge(sub, next, budget)?;
                    *tl = list.tracks;
                }
                8 => {
                    let sub = r.bytes_val(wt)?;
                    match self.subscribe.as_mut() {
                        Some(prev) => prev.merge(sub, next, budget)?,
                        None => self.subscribe = Some(Subscribe::decode_at(sub, next, budget)?),
                    }
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Attached {
    pub session_id: String,
    pub resume_token: Vec<u8>,
    pub resume_ttl_seconds: u32,
    pub self_participant_id: u32,
    pub epoch: u32,
    pub started_at_unix: u32,
    pub e2ee_enabled: bool,
    pub session_update: Option<SessionUpdate>,
}

impl Attached {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_str_field(1, &self.session_id, dst);
        put_bytes_field(2, &self.resume_token, dst);
        put_u32_field(3, self.resume_ttl_seconds, dst);
        put_u32_field(4, self.self_participant_id, dst);
        put_fixed32_field(5, self.epoch, dst);
        put_fixed32_field(6, self.started_at_unix, dst);
        put_bool_field(7, self.e2ee_enabled, dst);
        if let Some(d) = &self.session_update {
            put_msg!(8, d, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => r.read_str_into(wt, &mut self.session_id, budget)?,
                2 => {
                    let b = r.bytes_val(wt)?;
                    charge_budget(budget, b.len())?;
                    self.resume_token = b.to_vec();
                }
                3 => self.resume_ttl_seconds = r.u32_val(wt)?,
                4 => self.self_participant_id = r.u32_val(wt)?,
                5 => self.epoch = r.fixed32_val(wt)?,
                6 => self.started_at_unix = r.fixed32_val(wt)?,
                7 => self.e2ee_enabled = r.bool_val(wt)?,
                8 => {
                    let sub = r.bytes_val(wt)?;
                    self.session_update
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PinList {
    pub participant_ids: Vec<u32>,
}

impl PinList {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_packed_u32_field(1, &self.participant_ids, dst);
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => r.read_u32_list(
                    wt,
                    &mut self.participant_ids,
                    MAX_U32_LIST_PER_FRAME,
                    budget,
                )?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TrackList {
    pub tracks: Vec<Track>,
}

impl TrackList {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        for t in &self.tracks {
            put_msg!(1, t, dst);
        }
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    check_vec_cap(self.tracks.len(), MAX_TRACKS_PER_LIST)?;
                    charge_budget(budget, core::mem::size_of::<Track>())?;
                    self.tracks
                        .push(Track::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PublishOptionList {
    pub publish_options: Vec<PublishOption>,
}

impl PublishOptionList {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        for o in &self.publish_options {
            put_msg!(1, o, dst);
        }
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    check_vec_cap(self.publish_options.len(), MAX_PUBLISH_OPTIONS_PER_FRAME)?;
                    charge_budget(budget, core::mem::size_of::<PublishOption>())?;
                    self.publish_options.push(PublishOption::decode_at(
                        r.bytes_val(wt)?,
                        next,
                        budget,
                    )?);
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParticipantCount {
    pub total: u32,
    pub anonymous: u32,
}

impl ParticipantCount {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_u32_field(1, self.total, dst);
        put_u32_field(2, self.anonymous, dst);
    }
    fn merge(&mut self, buf: &[u8], depth: usize, _budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.total = r.u32_val(wt)?,
                2 => self.anonymous = r.u32_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CallState {
    pub epoch: u32,
    pub version: u32,
    pub is_snapshot: bool,
    pub chunk_index: u32,
    pub more_chunks: bool,
    pub truncated: bool,
    pub participant_count: Option<ParticipantCount>,
    pub pins: Option<PinList>,
    pub removed_participant_ids: Vec<u32>,
    pub participants: Vec<Participant>,
}

impl CallState {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_fixed32_field(1, self.epoch, dst);
        put_u32_field(2, self.version, dst);
        put_bool_field(3, self.is_snapshot, dst);
        put_u32_field(4, self.chunk_index, dst);
        put_bool_field(5, self.more_chunks, dst);
        put_bool_field(6, self.truncated, dst);
        if let Some(c) = &self.participant_count {
            put_msg!(7, c, dst);
        }
        if let Some(pins) = &self.pins {
            put_msg!(8, pins, dst);
        }
        put_packed_u32_field(9, &self.removed_participant_ids, dst);
        for part in &self.participants {
            put_msg!(10, part, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.epoch = r.fixed32_val(wt)?,
                2 => self.version = r.u32_val(wt)?,
                3 => self.is_snapshot = r.bool_val(wt)?,
                4 => self.chunk_index = r.u32_val(wt)?,
                5 => self.more_chunks = r.bool_val(wt)?,
                6 => self.truncated = r.bool_val(wt)?,
                7 => {
                    let sub = r.bytes_val(wt)?;
                    self.participant_count
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                8 => {
                    let sub = r.bytes_val(wt)?;
                    self.pins
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                9 => r.read_u32_list(
                    wt,
                    &mut self.removed_participant_ids,
                    MAX_U32_LIST_PER_FRAME,
                    budget,
                )?,
                10 => {
                    check_vec_cap(self.participants.len(), MAX_PARTICIPANTS_PER_FRAME)?;
                    charge_budget(budget, core::mem::size_of::<Participant>())?;
                    self.participants
                        .push(Participant::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Participant {
    pub participant_id: u32,
    pub backstage: bool,
    pub user_id: String,
    pub session_id: String,
    pub tracks: Option<TrackList>,
    pub metadata: Option<ParticipantMetadata>,
}

impl Participant {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_u32_field(1, self.participant_id, dst);
        put_bool_field(2, self.backstage, dst);
        put_str_field(3, &self.user_id, dst);
        put_str_field(4, &self.session_id, dst);
        if let Some(t) = &self.tracks {
            put_msg!(5, t, dst);
        }
        if let Some(m) = &self.metadata {
            put_msg!(6, m, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    #[inline(never)]
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.participant_id = r.u32_val(wt)?,
                2 => self.backstage = r.bool_val(wt)?,
                3 => r.read_str_into(wt, &mut self.user_id, budget)?,
                4 => r.read_str_into(wt, &mut self.session_id, budget)?,
                5 => {
                    let sub = r.bytes_val(wt)?;
                    self.tracks
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                6 => {
                    let sub = r.bytes_val(wt)?;
                    self.metadata
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParticipantMetadata {
    pub name: String,
    pub image: String,
    pub roles: Vec<String>,
    pub custom: Vec<u8>,
    pub joined_at_offset_seconds: u32,
}

impl ParticipantMetadata {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_str_field(1, &self.name, dst);
        put_str_field(2, &self.image, dst);
        for role in &self.roles {
            put_str_always(3, role, dst);
        }
        put_bytes_field(4, &self.custom, dst);
        put_u32_field(5, self.joined_at_offset_seconds, dst);
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => r.read_str_into(wt, &mut self.name, budget)?,
                2 => r.read_str_into(wt, &mut self.image, budget)?,
                3 => {
                    check_vec_cap(self.roles.len(), MAX_ROLES_PER_FRAME)?;
                    let s = r.str_val(wt)?;
                    charge_budget(budget, core::mem::size_of::<String>() + s.len())?;
                    self.roles.push(String::from(s));
                }
                4 => {
                    let b = r.bytes_val(wt)?;
                    charge_budget(budget, b.len())?;
                    self.custom = b.to_vec();
                }
                5 => self.joined_at_offset_seconds = r.u32_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Track {
    pub track_id: u32,
    pub track_type: TrackType,
    pub muted: bool,
    pub paused: bool,
    pub encodings: Vec<Encoding>,
    pub layers: Vec<Layer>,
}

impl Track {
    #[inline(never)]
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_u32_field(1, self.track_id, dst);
        put_enum_field(2, self.track_type.to_u32(), dst);
        put_bool_field(3, self.muted, dst);
        put_bool_field(4, self.paused, dst);
        for e in &self.encodings {
            put_msg!(5, e, dst);
        }
        for l in &self.layers {
            put_msg!(6, l, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    #[inline(never)]
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.track_id = r.u32_val(wt)?,
                2 => self.track_type = TrackType::from_u32(r.enum_val(wt)?),
                3 => self.muted = r.bool_val(wt)?,
                4 => self.paused = r.bool_val(wt)?,
                5 => {
                    check_vec_cap(self.encodings.len(), MAX_ENCODINGS_PER_TRACK)?;
                    charge_budget(budget, core::mem::size_of::<Encoding>())?;
                    self.encodings
                        .push(Encoding::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                6 => {
                    check_vec_cap(self.layers.len(), MAX_LAYERS_PER_TRACK)?;
                    charge_budget(budget, core::mem::size_of::<Layer>())?;
                    self.layers
                        .push(Layer::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Encoding {
    pub codec: CodecId,
    pub payload_type: u32,
    pub rtx_payload_type: u32,
    pub red_payload_type: u32,
    pub clock_rate: u32,
    pub channels: u32,
    pub dtx: bool,
    pub fmtp: String,
}

impl Encoding {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_enum_field(1, self.codec.to_u32(), dst);
        put_u32_field(2, self.payload_type, dst);
        put_u32_field(3, self.rtx_payload_type, dst);
        put_u32_field(4, self.red_payload_type, dst);
        put_u32_field(5, self.clock_rate, dst);
        put_u32_field(6, self.channels, dst);
        put_bool_field(7, self.dtx, dst);
        put_str_field(8, &self.fmtp, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.codec = CodecId::from_u32(r.enum_val(wt)?),
                2 => self.payload_type = r.u32_val(wt)?,
                3 => self.rtx_payload_type = r.u32_val(wt)?,
                4 => self.red_payload_type = r.u32_val(wt)?,
                5 => self.clock_rate = r.u32_val(wt)?,
                6 => self.channels = r.u32_val(wt)?,
                7 => self.dtx = r.bool_val(wt)?,
                8 => r.read_str_into(wt, &mut self.fmtp, budget)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Layer {
    pub ssrc: u32,
    pub rtx_ssrc: u32,
    pub rid: String,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub max_bitrate_bps: u32,
    pub inactive: bool,
}

impl Layer {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_fixed32_field(1, self.ssrc, dst);
        put_fixed32_field(2, self.rtx_ssrc, dst);
        put_str_field(3, &self.rid, dst);
        put_u32_field(4, self.width, dst);
        put_u32_field(5, self.height, dst);
        put_u32_field(6, self.fps, dst);
        put_u32_field(7, self.max_bitrate_bps, dst);
        put_bool_field(8, self.inactive, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.ssrc = r.fixed32_val(wt)?,
                2 => self.rtx_ssrc = r.fixed32_val(wt)?,
                3 => r.read_str_into(wt, &mut self.rid, budget)?,
                4 => self.width = r.u32_val(wt)?,
                5 => self.height = r.u32_val(wt)?,
                6 => self.fps = r.u32_val(wt)?,
                7 => self.max_bitrate_bps = r.u32_val(wt)?,
                8 => self.inactive = r.bool_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PublishLayer {
    pub rid: String,
    pub active: bool,
    pub max_bitrate_bps: u32,
    pub scale_resolution_down_by_bits: u32,
    pub scalability_mode: String,
}

impl PublishLayer {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_str_field(1, &self.rid, dst);
        put_bool_field(2, self.active, dst);
        put_u32_field(3, self.max_bitrate_bps, dst);
        if self.scale_resolution_down_by_bits != 0 {
            put_tag(4, WT_FIXED32, dst);
            dst.extend_from_slice(&self.scale_resolution_down_by_bits.to_le_bytes());
        }
        put_str_field(5, &self.scalability_mode, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let _ = check_depth(depth)?;
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => r.read_str_into(wt, &mut m.rid, budget)?,
                2 => m.active = r.bool_val(wt)?,
                3 => m.max_bitrate_bps = r.u32_val(wt)?,
                4 => m.scale_resolution_down_by_bits = r.fixed32_val(wt)?,
                5 => r.read_str_into(wt, &mut m.scalability_mode, budget)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(m)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PublishOption {
    pub track_type: TrackType,
    pub codec: CodecId,
    pub max_bitrate_bps: u32,
    pub max_width: u32,
    pub max_height: u32,
    pub max_fps: u32,
    pub paused: bool,
    pub layers: Vec<PublishLayer>,
    pub track_id: u32,
    /// Max bitrate per `AudioProfile` index (`0..3`); zero means unset.
    pub audio_bitrates: [u32; 3],
    pub degradation_preference: u32,
}

impl PublishOption {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_enum_field(1, self.track_type.to_u32(), dst);
        put_enum_field(2, self.codec.to_u32(), dst);
        put_u32_field(3, self.max_bitrate_bps, dst);
        put_u32_field(4, self.max_width, dst);
        put_u32_field(5, self.max_height, dst);
        put_u32_field(6, self.max_fps, dst);
        put_bool_field(7, self.paused, dst);
        for l in &self.layers {
            put_msg!(8, l, dst);
        }
        put_u32_field(9, self.track_id, dst);
        for (profile, &bps) in self.audio_bitrates.iter().enumerate() {
            if bps != 0 {
                let p = begin_len_delimited(10, dst);
                put_enum_field(1, profile as u32, dst);
                put_u32_field(2, bps, dst);
                finish_len_delimited(p, dst);
            }
        }
        put_enum_field(11, self.degradation_preference, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.track_type = TrackType::from_u32(r.enum_val(wt)?),
                2 => self.codec = CodecId::from_u32(r.enum_val(wt)?),
                3 => self.max_bitrate_bps = r.u32_val(wt)?,
                4 => self.max_width = r.u32_val(wt)?,
                5 => self.max_height = r.u32_val(wt)?,
                6 => self.max_fps = r.u32_val(wt)?,
                7 => self.paused = r.bool_val(wt)?,
                8 => {
                    check_vec_cap(self.layers.len(), MAX_ACTIVE_RIDS_PER_FRAME)?;
                    charge_budget(budget, core::mem::size_of::<PublishLayer>())?;
                    self.layers
                        .push(PublishLayer::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                9 => self.track_id = r.u32_val(wt)?,
                10 => {
                    let mut r2 = Reader::new(r.bytes_val(wt)?);
                    let (mut profile, mut bps) = (0u32, 0u32);
                    while !r2.is_empty() {
                        let (af, awt) = r2.read_tag()?;
                        match af {
                            1 => profile = r2.enum_val(awt)?,
                            2 => bps = r2.u32_val(awt)?,
                            _ => r2.skip(af, awt, next)?,
                        }
                    }
                    if let Some(slot) = self.audio_bitrates.get_mut(profile as usize) {
                        *slot = bps;
                    }
                }
                11 => self.degradation_preference = r.enum_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Publish {
    pub tracks: Vec<Track>,
}

impl Publish {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        for t in &self.tracks {
            put_msg!(1, t, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    check_vec_cap(self.tracks.len(), MAX_TRACKS_PER_LIST)?;
                    charge_budget(budget, core::mem::size_of::<Track>())?;
                    self.tracks
                        .push(Track::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Subscribe {
    pub subscriptions: Vec<TrackSubscription>,
}

impl Subscribe {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        for s in &self.subscriptions {
            put_msg!(1, s, dst);
        }
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    check_vec_cap(self.subscriptions.len(), MAX_SUBSCRIPTIONS)?;
                    charge_budget(budget, core::mem::size_of::<TrackSubscription>())?;
                    self.subscriptions.push(TrackSubscription::decode_at(
                        r.bytes_val(wt)?,
                        next,
                        budget,
                    )?);
                }
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TrackSubscription {
    pub participant_id: u32,
    pub track_id: u32,
    pub rid: String,
    pub width: u32,
    pub height: u32,
    pub max_fps: u32,
    pub session_id: String,
    pub track_type: TrackType,
}

impl TrackSubscription {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_u32_field(1, self.participant_id, dst);
        put_u32_field(2, self.track_id, dst);
        put_str_field(3, &self.rid, dst);
        put_u32_field(4, self.width, dst);
        put_u32_field(5, self.height, dst);
        put_u32_field(6, self.max_fps, dst);
        put_str_field(7, &self.session_id, dst);
        put_enum_field(8, self.track_type.to_u32(), dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.participant_id = r.u32_val(wt)?,
                2 => self.track_id = r.u32_val(wt)?,
                3 => r.read_str_into(wt, &mut self.rid, budget)?,
                4 => self.width = r.u32_val(wt)?,
                5 => self.height = r.u32_val(wt)?,
                6 => self.max_fps = r.u32_val(wt)?,
                7 => r.read_str_into(wt, &mut self.session_id, budget)?,
                8 => self.track_type = TrackType::from_u32(r.enum_val(wt)?),
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SessionUpdate {
    pub grants: Option<CallGrants>,
    pub publish_options: Option<PublishOptionList>,
    pub remote_mutes: Vec<RemoteMute>,
    pub inbound_tracks: Option<InboundTracks>,
    pub resume_token: Vec<u8>,
    pub resume_ttl_seconds: u32,
}

impl SessionUpdate {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        if let Some(g) = &self.grants {
            put_msg!(1, g, dst);
        }
        if let Some(opts) = &self.publish_options {
            put_msg!(2, opts, dst);
        }
        for m in &self.remote_mutes {
            put_msg!(3, m, dst);
        }
        if let Some(it) = &self.inbound_tracks {
            put_msg!(4, it, dst);
        }
        put_bytes_field(5, &self.resume_token, dst);
        put_u32_field(6, self.resume_ttl_seconds, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    #[inline(never)]
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => {
                    let sub = r.bytes_val(wt)?;
                    self.grants
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                2 => {
                    let sub = r.bytes_val(wt)?;
                    self.publish_options
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                3 => {
                    check_vec_cap(self.remote_mutes.len(), MAX_REMOTE_MUTES_PER_FRAME)?;
                    charge_budget(budget, core::mem::size_of::<RemoteMute>())?;
                    self.remote_mutes
                        .push(RemoteMute::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                4 => {
                    let sub = r.bytes_val(wt)?;
                    self.inbound_tracks
                        .get_or_insert_with(Default::default)
                        .merge(sub, next, budget)?;
                }
                5 => {
                    let b = r.bytes_val(wt)?;
                    charge_budget(budget, b.len())?;
                    self.resume_token = b.to_vec();
                }
                6 => self.resume_ttl_seconds = r.u32_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RemoteMute {
    pub track_id: u32,
    pub reason: TrackUnpublishReason,
}

impl RemoteMute {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_u32_field(1, self.track_id, dst);
        put_enum_field(2, self.reason.to_u32(), dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, _budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.track_id = r.u32_val(wt)?,
                2 => self.reason = TrackUnpublishReason::from_u32(r.enum_val(wt)?),
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct InboundTracks {
    pub is_snapshot: bool,
    pub tracks: Vec<InboundTrack>,
    pub removed_receiver_ids: Vec<u32>,
}

impl InboundTracks {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_bool_field(1, self.is_snapshot, dst);
        for t in &self.tracks {
            put_msg!(2, t, dst);
        }
        put_packed_u32_field(3, &self.removed_receiver_ids, dst);
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let next = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.is_snapshot = r.bool_val(wt)?,
                2 => {
                    check_vec_cap(self.tracks.len(), MAX_INBOUND_TRACKS_PER_FRAME)?;
                    charge_budget(budget, core::mem::size_of::<InboundTrack>())?;
                    self.tracks
                        .push(InboundTrack::decode_at(r.bytes_val(wt)?, next, budget)?);
                }
                3 => r.read_u32_list(
                    wt,
                    &mut self.removed_receiver_ids,
                    MAX_U32_LIST_PER_FRAME,
                    budget,
                )?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct InboundTrack {
    pub receiver_id: u32,
    pub participant_id: u32,
    pub track_id: u32,
    pub paused: bool,
    pub ssrc: u32,
    pub rtx_ssrc: u32,
}

impl InboundTrack {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_u32_field(1, self.receiver_id, dst);
        put_u32_field(2, self.participant_id, dst);
        put_u32_field(3, self.track_id, dst);
        put_bool_field(4, self.paused, dst);
        put_fixed32_field(5, self.ssrc, dst);
        put_fixed32_field(6, self.rtx_ssrc, dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, _budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.receiver_id = r.u32_val(wt)?,
                2 => self.participant_id = r.u32_val(wt)?,
                3 => self.track_id = r.u32_val(wt)?,
                4 => self.paused = r.bool_val(wt)?,
                5 => self.ssrc = r.fixed32_val(wt)?,
                6 => self.rtx_ssrc = r.fixed32_val(wt)?,
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Migrate {
    pub url: String,
    pub resume_token: Vec<u8>,
    pub deadline_ms: u32,
    pub reason: GoAwayReason,
}

impl Migrate {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_str_field(1, &self.url, dst);
        put_bytes_field(2, &self.resume_token, dst);
        put_u32_field(3, self.deadline_ms, dst);
        put_enum_field(4, self.reason.to_u32(), dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => r.read_str_into(wt, &mut self.url, budget)?,
                2 => {
                    let b = r.bytes_val(wt)?;
                    charge_budget(budget, b.len())?;
                    self.resume_token = b.to_vec();
                }
                3 => self.deadline_ms = r.u32_val(wt)?,
                4 => self.reason = GoAwayReason::from_u32(r.enum_val(wt)?),
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Close {
    pub code: CloseCode,
}

impl Close {
    pub fn encode_into(&self, dst: &mut Vec<u8>) {
        put_enum_field(1, self.code.to_u32(), dst);
    }
    fn decode_at(buf: &[u8], depth: usize, budget: &mut usize) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        m.merge(buf, depth, budget)?;
        Ok(m)
    }
    fn merge(&mut self, buf: &[u8], depth: usize, _budget: &mut usize) -> Result<(), ProtoError> {
        let _ = check_depth(depth)?;
        let mut r = Reader::new(buf);
        while !r.is_empty() {
            let (f, wt) = r.read_tag()?;
            match f {
                1 => self.code = CloseCode::from_u32(r.enum_val(wt)?),
                _ => r.skip(f, wt, depth)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CustomEvent {
    pub name: String,
    pub data: Vec<u8>,
}

/// Compact `Vec`-backed per-link reassembler for TCP/WSS `FRAME_FRAGMENT` (`0x30`) frames.
pub struct WireFragmentAssembler {
    max_total_bytes: usize,
    allowed_type: u8,
    inflight: Vec<(u32, Vec<u8>, u8)>,
    inflight_bytes: usize,
}

impl WireFragmentAssembler {
    pub fn new(max_total_bytes: usize, allowed_type: u8) -> Self {
        let cap = if max_total_bytes == 0 || max_total_bytes > MAX_UNI_STREAM_MESSAGE_BYTES {
            MAX_UNI_STREAM_MESSAGE_BYTES
        } else {
            max_total_bytes
        };
        Self {
            max_total_bytes: cap,
            allowed_type,
            inflight: Vec::new(),
            inflight_bytes: 0,
        }
    }

    pub fn reset(&mut self) {
        self.inflight.clear();
        self.inflight_bytes = 0;
    }

    fn drop_id(&mut self, msg_id: u32) {
        if let Some(pos) = self.inflight.iter().position(|e| e.0 == msg_id) {
            let (_, data, _) = self.inflight.swap_remove(pos);
            self.inflight_bytes = self.inflight_bytes.saturating_sub(data.len());
        }
    }

    /// Feed one `FRAME_FRAGMENT` payload (without the leading `0x30` byte).
    pub fn push(&mut self, body: &[u8]) -> Result<Option<Vec<u8>>, SignalError> {
        if body.len() < FRAGMENT_HEADER_BYTES {
            return Err(SignalError::Invalid("invalid wire fragment"));
        }
        let msg_id = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        let idx = body[4];
        let flags = body[5];
        let slice = &body[FRAGMENT_HEADER_BYTES..];
        if msg_id == 0
            || (flags & !FRAGMENT_FLAG_MORE) != 0
            || slice.len() > MAX_TUNNEL_FRAGMENT_PAYLOAD
        {
            self.drop_id(msg_id);
            return Err(SignalError::Invalid("invalid wire fragment"));
        }
        let more = (flags & FRAGMENT_FLAG_MORE) != 0;
        if idx == 0 {
            if self.inflight.iter().any(|e| e.0 == msg_id) {
                self.drop_id(msg_id);
                return Err(SignalError::Invalid("invalid wire fragment"));
            }
            if !more
                || slice.is_empty()
                || slice[0] == FRAME_FRAGMENT
                || (self.allowed_type != 0 && slice[0] != self.allowed_type)
                || self.inflight.len() >= MAX_INFLIGHT_FRAGMENTS
                || slice.len() > self.max_total_bytes
                || self.inflight_bytes.saturating_add(slice.len()) > MAX_INFLIGHT_FRAGMENT_BYTES
            {
                return Err(SignalError::Invalid("invalid wire fragment"));
            }
            self.inflight_bytes += slice.len();
            self.inflight.push((msg_id, slice.to_vec(), 1));
            return Ok(None);
        }
        let Some(pos) = self.inflight.iter().position(|e| e.0 == msg_id) else {
            return Err(SignalError::Invalid("invalid wire fragment"));
        };
        if idx != self.inflight[pos].2
            || idx as usize >= MAX_WIRE_FRAGMENTS
            || self.inflight[pos].1.len().saturating_add(slice.len()) > self.max_total_bytes
            || self.inflight_bytes.saturating_add(slice.len()) > MAX_INFLIGHT_FRAGMENT_BYTES
        {
            self.drop_id(msg_id);
            return Err(SignalError::Invalid("invalid wire fragment"));
        }
        self.inflight_bytes += slice.len();
        self.inflight[pos].1.extend_from_slice(slice);
        self.inflight[pos].2 += 1;
        if !more {
            let (_, data, _) = self.inflight.swap_remove(pos);
            self.inflight_bytes = self.inflight_bytes.saturating_sub(data.len());
            return Ok(Some(data));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::write_varint_frame_into;
    use alloc::vec;

    fn sample_track() -> Track {
        Track {
            track_id: 7,
            track_type: TrackType::Video,
            muted: true,
            paused: false,
            encodings: vec![
                Encoding {
                    codec: CodecId::Vp8,
                    payload_type: 96,
                    rtx_payload_type: 97,
                    red_payload_type: 63,
                    clock_rate: 90_000,
                    channels: 0,
                    dtx: false,
                    fmtp: "x=1".into(),
                },
                Encoding {
                    codec: CodecId::Pcmu,
                    payload_type: 0,
                    channels: 1,
                    dtx: true,
                    ..Default::default()
                },
            ],
            layers: vec![Layer {
                ssrc: 0x1234_5678,
                rtx_ssrc: 0x89ab_cdef,
                rid: "f".into(),
                width: 1280,
                height: 720,
                fps: 30,
                max_bitrate_bps: 1_500_000,
                inactive: false,
            }],
        }
    }

    fn sample_session_update() -> SessionUpdate {
        SessionUpdate {
            grants: Some(CallGrants {
                can_publish_audio: true,
                can_publish_video: true,
                can_screenshare: false,
            }),
            publish_options: Some(PublishOptionList {
                publish_options: vec![PublishOption {
                    track_type: TrackType::Video,
                    codec: CodecId::Vp8,
                    max_bitrate_bps: 800_000,
                    max_width: 1280,
                    max_height: 720,
                    max_fps: 30,
                    paused: false,
                    layers: vec![
                        PublishLayer {
                            rid: "q".into(),
                            active: true,
                            ..Default::default()
                        },
                        PublishLayer {
                            rid: "h".into(),
                            active: true,
                            ..Default::default()
                        },
                    ],
                    track_id: 7,
                    ..Default::default()
                }],
            }),
            remote_mutes: vec![RemoteMute {
                track_id: 3,
                reason: TrackUnpublishReason::Moderation,
            }],
            inbound_tracks: Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 9,
                    track_id: 2,
                    paused: true,
                    ssrc: 0x1122_3344,
                    rtx_ssrc: 0x5566_7788,
                }],
                removed_receiver_ids: vec![4, 5],
            }),
            resume_token: vec![0xde, 0xad],
            resume_ttl_seconds: 60,
        }
    }

    fn assert_req_golden(msg: &SfuRequest, go_hex: &str) {
        let want = hex::decode(go_hex).unwrap();
        let decoded = SfuRequest::decode(&want).unwrap().unwrap();
        assert_eq!(&decoded, msg);
        let mut buf = Vec::new();
        msg.encode_frame_into(&mut buf).unwrap();
        assert_eq!(buf, want, "encoded SfuRequest mismatch for {go_hex}");
    }

    fn assert_ev_golden(msg: &SfuEvent, go_hex: &str) {
        let want = hex::decode(go_hex).unwrap();
        let decoded = SfuEvent::decode(&want).unwrap().unwrap();
        assert_eq!(&decoded, msg);
        let mut buf = Vec::new();
        msg.encode_frame_into(&mut buf).unwrap();
        assert_eq!(buf, want, "encoded SfuEvent mismatch for {go_hex}");
    }

    #[test]
    fn rejects_overflowing_call_state_numbers() {
        for tag in [0x10, 0x48, 0x4a] {
            let mut frame = vec![FRAME_CALL_STATE, tag];
            if tag == 0x4a {
                frame.push(5);
            }
            put_varint(1 << 32, &mut frame);
            assert_eq!(SfuEvent::decode(&frame), Err(ProtoError::InvalidVarint));
        }
    }

    #[test]
    fn go_vtproto_goldens_match_byte_for_byte() {
        let track = sample_track();
        let dir = sample_session_update();

        assert_req_golden(
            &SfuRequest::Attach(Attach {
                mode: Some(AttachMode::Join(Join {
                    token: vec![0xaa, 0xbb, 0xcc],
                    call_cid: "default:call-1".into(),
                    unified_session_id: "usid-1".into(),
                    client_details: Some(ClientDetails {
                        sdk: "rust".into(),
                        sdk_version: "0.1.0".into(),
                        os: "ios".into(),
                        device: "iphone".into(),
                    }),
                })),
                generation: 2,
                include_metadata: true,
                e2ee: true,
                codecs: vec![CodecId::Opus, CodecId::Vp8, CodecId::H264],
                active_tracks: Some(vec![track.clone()]),
                subscribe: None,
            }),
            "1018022001280132030102033a3e0a3c0807100218012a11080210601861203f2890bf054203783d312a0608063001380132190d7856341215efcdab891a016620800a28d005301e38e0c65b0a390a03aabbcc120e64656661756c743a63616c6c2d311a06757369642d31221a0a04727573741205302e312e301a03696f7322066970686f6e65",
        );

        assert_req_golden(
            &SfuRequest::Attach(Attach {
                mode: Some(AttachMode::Resume(Resume {
                    token: vec![0x01, 0x02, 0x03, 0x04],
                    epoch: 0xdead_beef,
                    state_version: 42,
                })),
                generation: 5,
                ..Default::default()
            }),
            "101805120d0a040102030415efbeadde182a",
        );

        assert_req_golden(&SfuRequest::Publish(Publish::default()), "11");
        assert_req_golden(
            &SfuRequest::Publish(Publish {
                tracks: vec![track.clone()],
            }),
            "110a3c0807100218012a11080210601861203f2890bf054203783d312a0608063001380132190d7856341215efcdab891a016620800a28d005301e38e0c65b",
        );

        assert_req_golden(&SfuRequest::Subscribe(Subscribe::default()), "12");
        assert_req_golden(
            &SfuRequest::Subscribe(Subscribe {
                subscriptions: vec![TrackSubscription {
                    participant_id: 42,
                    track_id: 7,
                    rid: "h".into(),
                    width: 640,
                    height: 360,
                    max_fps: 15,
                    ..Default::default()
                }],
            }),
            "120a0f082a10071a016820800528e802300f",
        );

        assert_req_golden(
            &SfuRequest::Close(Close {
                code: CloseCode::Leave,
            }),
            "130801",
        );

        assert_ev_golden(
            &SfuEvent::Attached(Attached {
                session_id: "sess-1".into(),
                resume_token: vec![0x10, 0x20],
                resume_ttl_seconds: 120,
                self_participant_id: 11,
                epoch: 0x0102_0304,
                started_at_unix: 1_700_000_000,
                e2ee_enabled: true,
                session_update: Some(dir.clone()),
            }),
            "200a06736573732d31120210201878200b2d040302013500f15365380142520a040801100112220a20080210021880ea3020800a28d005301e42050a0171100142050a0168100148071a0408031003221a0801121208011009180220012d4433221135887766551a0204052a02dead303c",
        );

        assert_ev_golden(
            &SfuEvent::CallState(CallState {
                epoch: 0x0a0b_0c0d,
                version: 12,
                is_snapshot: true,
                chunk_index: 0,
                more_chunks: true,
                truncated: true,
                participant_count: Some(ParticipantCount {
                    total: 150,
                    anonymous: 12,
                }),
                pins: Some(PinList {
                    participant_ids: vec![1, 200],
                }),
                removed_participant_ids: vec![5, 6],
                participants: vec![
                    Participant {
                        participant_id: 1,
                        backstage: true,
                        user_id: "alice".into(),
                        session_id: "sa".into(),
                        tracks: Some(TrackList::default()),
                        metadata: Some(ParticipantMetadata::default()),
                    },
                    Participant {
                        participant_id: 2,
                        backstage: false,
                        user_id: "bob".into(),
                        session_id: "sb".into(),
                        tracks: Some(TrackList {
                            tracks: vec![track],
                        }),
                        metadata: Some(ParticipantMetadata {
                            name: "Bob".into(),
                            image: "https://x/b.png".into(),
                            roles: vec!["host".into(), "mod".into()],
                            custom: br#"{"k":1}"#.to_vec(),
                            joined_at_offset_seconds: 15,
                        }),
                    },
                ],
            }),
            "210d0d0c0b0a100c1801280130013a05089601100c42050a0301c8014a0205065213080110011a05616c696365220273612a003200527908021a03626f62220273622a3e0a3c0807100218012a11080210601861203f2890bf054203783d312a0608063001380132190d7856341215efcdab891a016620800a28d005301e38e0c65b322c0a03426f62120f68747470733a2f2f782f622e706e671a04686f73741a036d6f6422077b226b223a317d280f",
        );

        assert_ev_golden(
            &SfuEvent::SessionUpdate(dir),
            "220a040801100112220a20080210021880ea3020800a28d005301e42050a0171100142050a0168100148071a0408031003221a0801121208011009180220012d4433221135887766551a0204052a02dead303c",
        );

        assert_ev_golden(
            &SfuEvent::Migrate(Migrate {
                url: "wss://sfu2.stream.io/signal/v2".into(),
                resume_token: vec![0xca, 0xfe],
                deadline_ms: 3000,
                reason: GoAwayReason::Rebalance,
            }),
            "230a1e7773733a2f2f736675322e73747265616d2e696f2f7369676e616c2f76321202cafe18b8172002",
        );

        assert_ev_golden(
            &SfuEvent::Close(Close {
                code: CloseCode::StaleGeneration,
            }),
            "24080b",
        );

        let ce = SfuEvent::CustomEvent(CustomEvent {
            name: "ping".into(),
            data: b"ok".to_vec(),
        });
        assert_ev_golden(&ce, "250470696e676f6b");

        let mut raw = Vec::new();
        let mut framed = Vec::new();
        ce.encode_frame_into(&mut raw).unwrap();
        write_varint_frame_into(&raw, &mut framed).unwrap();
        assert_eq!(framed, hex::decode("08250470696e676f6b").unwrap());
    }

    #[test]
    fn large_nested_message_length_backpatch() {
        let mut big = Vec::new();
        let ev = SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participants: (1..=30)
                .map(|i| Participant {
                    participant_id: i,
                    user_id: "user-with-a-long-identifier".into(),
                    session_id: "session-identifier".into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        ev.encode_frame_into(&mut big).unwrap();
        assert!(big.len() > 1000);
        assert_eq!(SfuEvent::decode(&big).unwrap().unwrap(), ev);
    }

    #[test]
    fn unpacked_repeated_and_unknown_fields_and_errors() {
        let mut buf = Vec::new();
        put_str_field(1, "sess-1", &mut buf);
        put_tag(99, WT_VARINT, &mut buf);
        put_varint(42, &mut buf);
        put_tag(100, WT_FIXED64, &mut buf);
        buf.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        put_bytes_field(101, b"skip", &mut buf);
        put_fixed32_field(102, 0x1122_3344, &mut buf);

        let mut frame = vec![FRAME_ATTACHED];
        frame.extend_from_slice(&buf);
        assert_eq!(
            SfuEvent::decode(&frame).unwrap().unwrap(),
            SfuEvent::Attached(Attached {
                session_id: "sess-1".into(),
                ..Default::default()
            })
        );

        for bad_wt in [4u8, 6, 7] {
            let b = [FRAME_ATTACHED, (1u8 << 3) | bad_wt];
            assert_eq!(
                SfuEvent::decode(&b),
                Err(ProtoError::InvalidWireType(bad_wt))
            );
        }
        // Unclosed group is Truncated.
        let mut unclosed = vec![FRAME_SERVER_CLOSE];
        put_tag(99, WT_START_GROUP, &mut unclosed);
        assert_eq!(SfuEvent::decode(&unclosed), Err(ProtoError::Truncated));
        // Valid nested unknown group is skipped cleanly.
        let mut grp = vec![FRAME_SERVER_CLOSE];
        put_tag(99, WT_START_GROUP, &mut grp);
        put_u32_field(1, 7, &mut grp);
        put_tag(100, WT_START_GROUP, &mut grp);
        put_fixed32_field(2, 42, &mut grp);
        put_tag(100, WT_END_GROUP, &mut grp);
        put_tag(99, WT_END_GROUP, &mut grp);
        Close {
            code: CloseCode::Leave,
        }
        .encode_into(&mut grp);
        assert_eq!(
            SfuEvent::decode(&grp).unwrap().unwrap(),
            SfuEvent::Close(Close {
                code: CloseCode::Leave
            })
        );
        // Mismatched group end tag fails.
        let mut bad_grp = vec![FRAME_SERVER_CLOSE];
        put_tag(99, WT_START_GROUP, &mut bad_grp);
        put_tag(100, WT_END_GROUP, &mut bad_grp);
        assert_eq!(SfuEvent::decode(&bad_grp), Err(ProtoError::InvalidTag));
        // Over-deep nested groups fail with DepthExceeded.
        let mut deep_grp = vec![FRAME_SERVER_CLOSE];
        for i in 0..=(MAX_DEPTH as u32) {
            put_tag(99 + i, WT_START_GROUP, &mut deep_grp);
        }
        assert_eq!(SfuEvent::decode(&deep_grp), Err(ProtoError::DepthExceeded));

        // 29-bit field number limit enforced.
        let mut too_big_field = vec![FRAME_SERVER_CLOSE];
        put_varint(((1u64 << 29) << 3) | WT_VARINT as u64, &mut too_big_field);
        too_big_field.push(0);
        assert_eq!(
            SfuEvent::decode(&too_big_field),
            Err(ProtoError::InvalidTag)
        );

        // Negative unknown enum sign-extends to 10-byte varint on encode (matches vtproto).
        let neg_close = SfuEvent::Close(Close {
            code: CloseCode::Unknown((-1i32) as u32),
        });
        let mut neg_raw = Vec::new();
        neg_close.encode_frame_into(&mut neg_raw).unwrap();
        // [0x24][tag 1][10-byte negative enum] = 12 bytes.
        assert_eq!(neg_raw.len(), 12);
        assert_eq!(SfuEvent::decode(&neg_raw).unwrap().unwrap(), neg_close);

        // Per-frame element cap blocks 64 KiB empty-participant expansion bomb.
        let mut bomb = vec![FRAME_CALL_STATE];
        for _ in 0..=MAX_PARTICIPANTS_PER_FRAME {
            bomb.push((10u8 << 3) | WT_BYTES);
            bomb.push(0);
        }
        assert_eq!(SfuEvent::decode(&bomb), Err(ProtoError::LimitExceeded));

        let mut bad_utf8 = vec![FRAME_MIGRATE];
        put_bytes_field(1, &[0xff, 0xfe], &mut bad_utf8);
        assert_eq!(SfuEvent::decode(&bad_utf8), Err(ProtoError::InvalidUtf8));

        assert_eq!(
            SfuRequest::decode(&[FRAME_ATTACH, 0x80]),
            Err(ProtoError::Truncated)
        );
        assert_eq!(
            SfuRequest::decode(&[
                FRAME_ATTACH,
                0x80,
                0x80,
                0x80,
                0x80,
                0x80,
                0x80,
                0x80,
                0x80,
                0x80,
                0x80
            ]),
            Err(ProtoError::InvalidVarint)
        );
        assert_eq!(
            SfuRequest::decode(&[FRAME_ATTACH, 0x00]),
            Err(ProtoError::InvalidTag)
        );
    }

    #[test]
    fn fuzz_decode_never_panics() {
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let seed = hex::decode("0a540a06736573732d31120210201878200b2d0403020130093d00f1536540014a340a040801100112180a16080210021880ea3020800a28d005301e4201714201681a040803100322060809100218012a02dead303c").unwrap();
        let mut buf = Vec::with_capacity(96);
        for i in 0..5000usize {
            buf.clear();
            if i % 2 == 0 {
                buf.extend_from_slice(&seed);
                let flips = (next_u64() as usize % 5) + 1;
                for _ in 0..flips {
                    let idx = next_u64() as usize % buf.len();
                    buf[idx] ^= (next_u64() as u8).max(1);
                }
                let cut = next_u64() as usize % (buf.len() + 1);
                buf.truncate(cut);
            } else {
                let len = next_u64() as usize % 64;
                for _ in 0..len {
                    buf.push(next_u64() as u8);
                }
            }
            let _ = SfuRequest::decode(&buf);
            let _ = SfuEvent::decode(&buf);
        }
    }

    #[test]
    fn stress_adversarial_proto3_and_dos_bombs() {
        // 1. 64 KiB repeated empty-participant DoS bomb (CallState.participants = field 10).
        let wrap_typed = |ft: u8, body: &[u8]| {
            let mut out = Vec::with_capacity(body.len() + 1);
            out.push(ft);
            out.extend_from_slice(body);
            out
        };
        let wrap_env = |field: u32, body: &[u8]| {
            let mut out = Vec::with_capacity(body.len() + 16);
            put_tag(field, WT_BYTES, &mut out);
            put_varint(body.len() as u64, &mut out);
            out.extend_from_slice(body);
            out
        };
        let repeated_empty = |sub_field: u32, count: usize| {
            let mut body = Vec::with_capacity(count * 3);
            for _ in 0..count {
                put_tag(sub_field, WT_BYTES, &mut body);
                body.push(0);
            }
            body
        };

        // CallState with 32_000 empty Participant (field 10) entries (~64 KiB).
        let cs_bomb = wrap_typed(FRAME_CALL_STATE, &repeated_empty(10, 32_000));
        assert_eq!(SfuEvent::decode(&cs_bomb), Err(ProtoError::LimitExceeded));

        // Publish with > MAX_TRACKS_PER_LIST empty Track (field 1) entries.
        let pub_bomb = wrap_typed(FRAME_PUBLISH, &repeated_empty(1, MAX_TRACKS_PER_LIST + 1));
        assert_eq!(
            SfuRequest::decode(&pub_bomb),
            Err(ProtoError::LimitExceeded)
        );

        // Subscribe with > MAX_SUBSCRIPTIONS empty TrackSubscription entries.
        let sub_bomb = wrap_typed(FRAME_SUBSCRIBE, &repeated_empty(1, MAX_SUBSCRIPTIONS + 1));
        assert_eq!(
            SfuRequest::decode(&sub_bomb),
            Err(ProtoError::LimitExceeded)
        );

        // SessionUpdate with > MAX_INBOUND_TRACKS_PER_FRAME InboundTracks.
        let it_body = repeated_empty(2, MAX_INBOUND_TRACKS_PER_FRAME + 1);
        let dir_body = wrap_env(4, &it_body);
        assert_eq!(
            SfuEvent::decode(&wrap_typed(FRAME_SESSION_UPDATE, &dir_body)),
            Err(ProtoError::LimitExceeded)
        );

        // 2. Track with > MAX_ENCODINGS_PER_TRACK or > MAX_LAYERS_PER_TRACK rejected.
        let enc_bomb = wrap_env(1, &repeated_empty(5, MAX_ENCODINGS_PER_TRACK + 1));
        assert_eq!(
            SfuRequest::decode(&wrap_typed(FRAME_PUBLISH, &enc_bomb)),
            Err(ProtoError::LimitExceeded)
        );
        let layer_bomb = wrap_env(1, &repeated_empty(6, MAX_LAYERS_PER_TRACK + 1));
        assert_eq!(
            SfuRequest::decode(&wrap_typed(FRAME_PUBLISH, &layer_bomb)),
            Err(ProtoError::LimitExceeded)
        );

        // 3. 29-bit field number overflow and u32::MAX tag rejected.
        for bad_field in [0u64, 1u64 << 29, u32::MAX as u64, (1u64 << 32) + 5] {
            let mut raw = Vec::new();
            put_varint((bad_field << 3) | WT_VARINT as u64, &mut raw);
            raw.push(0);
            assert_eq!(
                SfuEvent::decode(&wrap_typed(FRAME_SERVER_CLOSE, &raw)),
                Err(ProtoError::InvalidTag)
            );
            assert_eq!(
                SfuRequest::decode(&wrap_typed(FRAME_CLIENT_CLOSE, &raw)),
                Err(ProtoError::InvalidTag)
            );
        }

        // 4. 10-byte continuation varint overflow rejected.
        assert_eq!(
            SfuEvent::decode(&wrap_typed(FRAME_SERVER_CLOSE, &[0x80; 10])),
            Err(ProtoError::InvalidVarint)
        );
        assert_eq!(
            SfuRequest::decode(&wrap_typed(
                FRAME_CLIENT_CLOSE,
                &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02]
            )),
            Err(ProtoError::InvalidVarint)
        );

        // 5. Negative unknown enums sign-extend to 10-byte varints and roundtrip losslessly.
        let neg = (-42i32) as u32;
        let evs = [
            SfuEvent::Close(Close {
                code: CloseCode::Unknown(neg),
            }),
            SfuEvent::Migrate(Migrate {
                reason: GoAwayReason::Unknown(neg),
                ..Default::default()
            }),
            SfuEvent::SessionUpdate(SessionUpdate {
                remote_mutes: vec![RemoteMute {
                    track_id: 1,
                    reason: TrackUnpublishReason::Unknown(neg),
                }],
                ..Default::default()
            }),
        ];
        for ev in &evs {
            let mut raw = Vec::new();
            ev.encode_frame_into(&mut raw).unwrap();
            assert_eq!(SfuEvent::decode(&raw).unwrap().as_ref(), Some(ev));
        }
        let att_neg = SfuRequest::Attach(Attach {
            codecs: vec![CodecId::Unknown(neg)],
            ..Default::default()
        });
        let mut att_raw = Vec::new();
        att_neg.encode_frame_into(&mut att_raw).unwrap();
        assert_eq!(
            SfuRequest::decode(&att_raw).unwrap().as_ref(),
            Some(&att_neg)
        );
        // [0x10][tag 6][len 10][10-byte negative CodecId] = 13 bytes.
        assert!(att_raw.len() >= 13);

        // Attach.subscribe (field 8) + TrackSubscription.session_id (7) + track_type (8) roundtrip.
        let att_sub = SfuRequest::Attach(Attach {
            mode: Some(AttachMode::Join(Join {
                token: b"jwt".to_vec(),
                call_cid: "default:call".into(),
                ..Default::default()
            })),
            generation: 3,
            subscribe: Some(Subscribe {
                subscriptions: vec![TrackSubscription {
                    participant_id: 0,
                    track_id: 2,
                    rid: "h".into(),
                    width: 1280,
                    height: 720,
                    max_fps: 30,
                    session_id: "sess-pub-1".into(),
                    track_type: TrackType::Video,
                }],
            }),
            ..Default::default()
        });
        let mut att_sub_raw = Vec::new();
        att_sub.encode_frame_into(&mut att_sub_raw).unwrap();
        let decoded = SfuRequest::decode(&att_sub_raw).unwrap().unwrap();
        assert_eq!(decoded, att_sub);
        // Empty Attach.subscribe is present on wire (distinct from None).
        let att_empty_sub = SfuRequest::Attach(Attach {
            generation: 4,
            subscribe: Some(Subscribe::default()),
            ..Default::default()
        });
        let mut empty_sub_raw = Vec::new();
        att_empty_sub.encode_frame_into(&mut empty_sub_raw).unwrap();
        let decoded_empty = SfuRequest::decode(&empty_sub_raw).unwrap().unwrap();
        assert_eq!(decoded_empty, att_empty_sub);
        assert!(matches!(
            decoded_empty,
            SfuRequest::Attach(a) if a.subscribe == Some(Subscribe::default())
        ));

        // 6. Group depth boundary (decode_at starts at depth 1): MAX_DEPTH - 1 succeeds, MAX_DEPTH fails.
        let mut ok_grp = vec![FRAME_SERVER_CLOSE];
        for i in 0..(MAX_DEPTH - 1) as u32 {
            put_tag(99 + i, WT_START_GROUP, &mut ok_grp);
        }
        for i in (0..(MAX_DEPTH - 1) as u32).rev() {
            put_tag(99 + i, WT_END_GROUP, &mut ok_grp);
        }
        assert_eq!(
            SfuEvent::decode(&ok_grp),
            Ok(Some(SfuEvent::Close(Close::default())))
        );

        let mut too_deep = vec![FRAME_SERVER_CLOSE];
        for i in 0..MAX_DEPTH as u32 {
            put_tag(99 + i, WT_START_GROUP, &mut too_deep);
        }
        assert_eq!(SfuEvent::decode(&too_deep), Err(ProtoError::DepthExceeded));

        // 7. 5,000+ randomized adversarial frames combining groups, bad UTF-8, overflows.
        let mut state: u64 = 0xcafe_babe_dead_beef;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut scratch = Vec::with_capacity(128);
        for i in 0..5_000usize {
            scratch.clear();
            let mode = i % 5;
            match mode {
                0 => {
                    // Random group open/close sequences.
                    let n = (next() as usize % 20) + 1;
                    for _ in 0..n {
                        let f = 99 + (next() as u32 % 4);
                        let wt = if next() & 1 == 0 {
                            WT_START_GROUP
                        } else {
                            WT_END_GROUP
                        };
                        put_tag(f, wt, &mut scratch);
                    }
                }
                1 => {
                    // Invalid UTF-8 in Migrate.url (field 4 -> field 1).
                    let bad = wrap_env(1, &[0xff, 0xfe, 0x80 | (next() as u8 & 0x3f)]);
                    scratch = wrap_env(4, &bad);
                }
                2 => {
                    // Random varint tags with arbitrary wire types.
                    let n = (next() as usize % 12) + 1;
                    for _ in 0..n {
                        put_varint(next(), &mut scratch);
                    }
                }
                3 => {
                    // Valid Close envelope with random extra trailing bytes.
                    let mut c = Vec::new();
                    Close {
                        code: CloseCode::Unknown(next() as u32),
                    }
                    .encode_into(&mut c);
                    scratch = wrap_env(5, &c);
                    scratch.push(next() as u8);
                    scratch.push(next() as u8);
                }
                _ => {
                    // Repeated truncated length-delimited fields.
                    put_tag(2, WT_BYTES, &mut scratch);
                    put_varint((next() % 100_000) + 1, &mut scratch);
                    scratch.push(next() as u8);
                }
            }
            let _ = SfuEvent::decode(&scratch);
            let _ = SfuRequest::decode(&scratch);
        }
    }

    #[test]
    fn custom_event_roundtrip_and_bounds() {
        let ev = CustomEvent {
            name: "chat.reaction".into(),
            data: b"thumbs_up".to_vec(),
        };
        let mut buf = Vec::new();
        SfuRequest::CustomEvent(ev.clone())
            .encode_frame_into(&mut buf)
            .unwrap();
        assert_eq!(buf[0], FRAME_CLIENT_EVENT);
        assert_eq!(
            SfuRequest::decode(&buf).unwrap(),
            Some(SfuRequest::CustomEvent(ev.clone()))
        );

        SfuEvent::CustomEvent(ev.clone())
            .encode_frame_into(&mut buf)
            .unwrap();
        assert_eq!(buf[0], FRAME_SERVER_EVENT);
        assert_eq!(
            SfuEvent::decode(&buf).unwrap(),
            Some(SfuEvent::CustomEvent(ev))
        );

        let max_name = "a".repeat(MAX_CUSTOM_EVENT_NAME);
        let max_rel = vec![0x42u8; MAX_CUSTOM_EVENT_DATA];
        let max_unrel = vec![0x43u8; MAX_UNRELIABLE_CUSTOM_EVENT_DATA];
        assert!(validate_custom_event(&max_name, &max_rel, true));
        assert!(validate_custom_event(&max_name, &max_unrel, false));
        assert!(!validate_custom_event("", b"x", true));
        assert!(!validate_custom_event("", b"x", false));
        assert!(!validate_custom_event("a\0b", b"", true));
        assert!(!validate_custom_event(
            &"a".repeat(MAX_CUSTOM_EVENT_NAME + 1),
            b"",
            true
        ));
        assert!(!validate_custom_event(
            "ok",
            &vec![0u8; MAX_UNRELIABLE_CUSTOM_EVENT_DATA + 1],
            false
        ));
        assert!(!validate_custom_event(
            "ok",
            &vec![0u8; MAX_CUSTOM_EVENT_DATA + 1],
            true
        ));

        let mut bad_name = vec![FRAME_SERVER_EVENT, (MAX_CUSTOM_EVENT_NAME + 1) as u8];
        bad_name.extend_from_slice(&[b'n'; MAX_CUSTOM_EVENT_NAME + 1]);
        assert_eq!(SfuEvent::decode(&bad_name), Err(ProtoError::LimitExceeded));

        let mut bad_data = vec![FRAME_CLIENT_EVENT, 2, b'o', b'k'];
        bad_data.extend_from_slice(&vec![1u8; MAX_CUSTOM_EVENT_DATA + 1]);
        assert_eq!(
            SfuRequest::decode(&bad_data),
            Err(ProtoError::LimitExceeded)
        );

        // Empty name is rejected strictly on the wire too.
        assert_eq!(
            SfuEvent::decode(&[FRAME_SERVER_EVENT, 0x00]),
            Err(ProtoError::LimitExceeded)
        );
    }

    #[test]
    fn adversarial_custom_event_session_update_and_call_state() {
        let wrap_typed = |ft: u8, body: &[u8]| {
            let mut out = Vec::with_capacity(body.len() + 1);
            out.push(ft);
            out.extend_from_slice(body);
            out
        };
        let wrap_env = |field: u32, body: &[u8]| {
            let mut out = Vec::with_capacity(body.len() + 16);
            put_tag(field, WT_BYTES, &mut out);
            put_varint(body.len() as u64, &mut out);
            out.extend_from_slice(body);
            out
        };

        // 1. CustomEvent exact boundary matrix (raw [type][u8 name_len][name][data]).
        for (name, data_len, rel_ok, unrel_ok, wire_res) in [
            ("", 0usize, false, false, false),
            ("a\0b", 0, false, false, false),
            ("n", 1100, true, true, true),
            ("n", 1101, true, false, true),
            ("n", 4096, true, false, true),
            ("n", MAX_CUSTOM_EVENT_DATA, true, false, true),
            ("n", MAX_CUSTOM_EVENT_DATA + 1, false, false, false),
            (&"a".repeat(64), 0, true, true, true),
            (&"a".repeat(64), MAX_CUSTOM_EVENT_DATA, true, false, true),
            (&"a".repeat(65), 0, false, false, false),
        ] {
            let data = vec![0x5a; data_len];
            assert_eq!(validate_custom_event(name, &data, true), rel_ok);
            assert_eq!(validate_custom_event(name, &data, false), unrel_ok);
            let mut raw = Vec::with_capacity(2 + name.len() + data.len());
            raw.push(FRAME_SERVER_EVENT);
            raw.push(name.len() as u8);
            raw.extend_from_slice(name.as_bytes());
            raw.extend_from_slice(&data);
            let dec = SfuEvent::decode(&raw);
            if wire_res {
                assert_eq!(
                    dec,
                    Ok(Some(SfuEvent::CustomEvent(CustomEvent {
                        name: name.into(),
                        data,
                    })))
                );
            } else {
                assert_eq!(dec, Err(ProtoError::LimitExceeded));
            }
        }

        // Invalid UTF-8 in CustomEvent.name (both SfuEvent and SfuRequest).
        let bad_ce_utf8 = [FRAME_SERVER_EVENT, 2, 0xc3, 0x28];
        assert_eq!(
            SfuEvent::decode(&bad_ce_utf8),
            Err(ProtoError::LimitExceeded)
        );
        let bad_ce_req = [FRAME_CLIENT_EVENT, 2, 0xc3, 0x28];
        assert_eq!(
            SfuRequest::decode(&bad_ce_req),
            Err(ProtoError::LimitExceeded)
        );

        // 1b. WireFragmentAssembler negative & boundary checks.
        let mut asm = WireFragmentAssembler::new(MAX_UNI_STREAM_MESSAGE_BYTES, FRAME_SERVER_EVENT);
        // msg_id == 0 rejected
        assert!(asm
            .push(&[0, 0, 0, 0, 0, FRAGMENT_FLAG_MORE, FRAME_SERVER_EVENT])
            .is_err());
        // more == 0 on chunk 0 rejected
        assert!(asm.push(&[0, 0, 0, 1, 0, 0, FRAME_SERVER_EVENT]).is_err());
        // nested 0x30 rejected
        assert!(asm
            .push(&[0, 0, 0, 2, 0, FRAGMENT_FLAG_MORE, FRAME_FRAGMENT])
            .is_err());
        // wrong inner type rejected
        assert!(asm
            .push(&[0, 0, 0, 3, 0, FRAGMENT_FLAG_MORE, FRAME_CLIENT_EVENT])
            .is_err());
        // > 4 KiB slice rejected
        let mut big_slice = vec![0, 0, 0, 4, 0, FRAGMENT_FLAG_MORE, FRAME_SERVER_EVENT];
        big_slice.resize(FRAGMENT_HEADER_BYTES + MAX_TUNNEL_FRAGMENT_PAYLOAD + 1, 0);
        assert!(asm.push(&big_slice).is_err());
        // Max 4 concurrent inflight; 5th rejected.
        for id in 1u32..=MAX_INFLIGHT_FRAGMENTS as u32 {
            let mut ch = vec![0, 0, 0, id as u8, 0, FRAGMENT_FLAG_MORE, FRAME_SERVER_EVENT];
            ch.resize(FRAGMENT_HEADER_BYTES + 8, 1);
            assert_eq!(asm.push(&ch), Ok(None));
        }
        assert!(asm
            .push(&[0, 0, 0, 99, 0, FRAGMENT_FLAG_MORE, FRAME_SERVER_EVENT, 1])
            .is_err());
        asm.reset();
        // Max 65 chunks (256 KiB + 66 B) round-trip succeeds; 66th chunk rejected.
        let max_name = "k".repeat(MAX_CUSTOM_EVENT_NAME);
        let max_data = vec![0xab; MAX_CUSTOM_EVENT_DATA];
        let mut max_raw = Vec::new();
        encode_custom_event_into(FRAME_SERVER_EVENT, &max_name, &max_data, &mut max_raw).unwrap();
        let chunks: Vec<_> = max_raw.chunks(MAX_TUNNEL_FRAGMENT_PAYLOAD).collect();
        assert_eq!(chunks.len(), MAX_WIRE_FRAGMENTS);
        let mut frag = Vec::new();
        let mut reassembled = None;
        for (i, ch) in chunks.iter().enumerate() {
            encode_fragment_into(42, i as u8, i + 1 < chunks.len(), ch, &mut frag);
            if let Some(full) = asm.push(&frag[1..]).unwrap() {
                reassembled = Some(full);
            }
        }
        assert_eq!(reassembled.as_deref(), Some(max_raw.as_slice()));
        // > 512 KiB inflight bytes across 3 streams rejected.
        for id in [10u32, 11, 12] {
            let mut ch = vec![0, 0, 0, id as u8, 0, FRAGMENT_FLAG_MORE, FRAME_SERVER_EVENT];
            ch.resize(FRAGMENT_HEADER_BYTES + MAX_TUNNEL_FRAGMENT_PAYLOAD, 0x11);
            assert_eq!(asm.push(&ch), Ok(None));
            for idx in 1u8..44 {
                let mut nxt = vec![0, 0, 0, id as u8, idx, FRAGMENT_FLAG_MORE];
                nxt.resize(FRAGMENT_HEADER_BYTES + MAX_TUNNEL_FRAGMENT_PAYLOAD, 0x11);
                let r = asm.push(&nxt);
                if id == 12 && r.is_err() {
                    break;
                }
                assert!(id != 12 || idx < 43);
            }
        }
        asm.reset();

        // 2. SessionUpdate caps, and unknown wire types.
        let mut su1 = Vec::new();
        SessionUpdate {
            grants: Some(CallGrants {
                can_publish_audio: true,
                ..Default::default()
            }),
            remote_mutes: vec![RemoteMute {
                track_id: 1,
                reason: TrackUnpublishReason::UserMuted,
            }],
            resume_token: b"tok-1".to_vec(),
            resume_ttl_seconds: 30,
            ..Default::default()
        }
        .encode_into(&mut su1);
        let Some(SfuEvent::SessionUpdate(su)) =
            SfuEvent::decode(&wrap_typed(FRAME_SESSION_UPDATE, &su1)).unwrap()
        else {
            panic!("expected SessionUpdate");
        };
        assert!(su.grants.unwrap().can_publish_audio);
        assert_eq!(su.remote_mutes.len(), 1);
        assert_eq!(su.resume_token, b"tok-1");
        assert_eq!(su.resume_ttl_seconds, 30);

        // SessionUpdate remote_mutes cap boundary.
        let mut mute_bomb = Vec::new();
        for _ in 0..=MAX_REMOTE_MUTES_PER_FRAME {
            put_tag(3, WT_BYTES, &mut mute_bomb);
            mute_bomb.push(0);
        }
        assert_eq!(
            SfuEvent::decode(&wrap_typed(FRAME_SESSION_UPDATE, &mute_bomb)),
            Err(ProtoError::LimitExceeded)
        );

        // SessionUpdate publish_options cap boundary.
        let mut po_list = Vec::new();
        for _ in 0..=MAX_PUBLISH_OPTIONS_PER_FRAME {
            put_tag(1, WT_BYTES, &mut po_list);
            po_list.push(0);
        }
        let su_po = wrap_env(2, &po_list);
        assert_eq!(
            SfuEvent::decode(&wrap_typed(FRAME_SESSION_UPDATE, &su_po)),
            Err(ProtoError::LimitExceeded)
        );

        // 3. CallState pre-budget oversized string rejection.
        let mut cs1 = Vec::new();
        CallState {
            epoch: 3,
            version: 1,
            is_snapshot: true,
            removed_participant_ids: vec![5],
            pins: Some(PinList::default()),
            ..Default::default()
        }
        .encode_into(&mut cs1);
        let Some(SfuEvent::CallState(cs)) =
            SfuEvent::decode(&wrap_typed(FRAME_CALL_STATE, &cs1)).unwrap()
        else {
            panic!("expected CallState");
        };
        assert_eq!((cs.epoch, cs.version, cs.is_snapshot), (3, 1, true));
        assert_eq!(cs.removed_participant_ids, vec![5]);
        assert_eq!(cs.pins, Some(PinList::default()));

        // Oversized string exceeding MAX_DECODED_BYTES_PER_FRAME fails before String allocation.
        let mut huge_str_field = Vec::with_capacity(MAX_DECODED_BYTES_PER_FRAME + 32);
        put_tag(1, WT_BYTES, &mut huge_str_field);
        put_varint(
            (MAX_DECODED_BYTES_PER_FRAME + 1) as u64,
            &mut huge_str_field,
        );
        huge_str_field.resize(huge_str_field.len() + MAX_DECODED_BYTES_PER_FRAME + 1, b'x');
        assert_eq!(
            SfuEvent::decode(&wrap_typed(FRAME_MIGRATE, &huge_str_field)),
            Err(ProtoError::LimitExceeded)
        );

        // 4. Seeded xorshift fuzz targeting CustomEvent, SessionUpdate, CallState, deep groups & unknown wire types.
        let mut state: u64 = 0x51a7_c0de_1234_5678;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut scratch = Vec::with_capacity(256);
        for i in 0..4_000usize {
            scratch.clear();
            let env_field = match i % 3 {
                0 => 6u32, // CustomEvent
                1 => 3u32, // SessionUpdate
                _ => 2u32, // CallState
            };
            let mut body = Vec::new();
            let n = (next() as usize % 8) + 1;
            for _ in 0..n {
                let f = match next() % 6 {
                    0 => 1,
                    1 => 2,
                    2 => 3,
                    3 => 9,
                    4 => 10,
                    _ => 99 + (next() as u32 % 8),
                };
                let wt = (next() & 0x07) as u8;
                put_tag(f, wt, &mut body);
                match wt {
                    WT_VARINT => put_varint(next(), &mut body),
                    WT_FIXED64 => body.extend_from_slice(&next().to_le_bytes()),
                    WT_BYTES => {
                        let len = (next() as usize) % 90;
                        put_varint(len as u64, &mut body);
                        for _ in 0..len {
                            body.push(next() as u8);
                        }
                    }
                    WT_FIXED32 => body.extend_from_slice(&(next() as u32).to_le_bytes()),
                    _ => {}
                }
            }
            scratch.extend_from_slice(&wrap_env(env_field, &body));
            if i % 5 == 0 {
                // Repeat envelope to exercise merge path.
                scratch.extend_from_slice(&wrap_env(env_field, &body));
            }
            let _ = SfuEvent::decode(&scratch);
            let _ = SfuRequest::decode(&scratch);
        }
    }

    #[test]
    fn attach_active_tracks_presence_roundtrip() {
        for tracks in [None, Some(Vec::new()), Some(vec![sample_track()])] {
            let att = SfuRequest::Attach(Attach {
                generation: 7,
                active_tracks: tracks.clone(),
                ..Default::default()
            });
            let mut raw = Vec::new();
            att.encode_frame_into(&mut raw).unwrap();
            let decoded = SfuRequest::decode(&raw).unwrap().unwrap();
            assert!(matches!(decoded, SfuRequest::Attach(a) if a.active_tracks == tracks));
        }
    }

    #[test]
    fn publish_option_accepts_sign_extended_negative_enum_values() {
        let mut ab = Vec::new();
        put_tag(1, WT_VARINT, &mut ab);
        put_varint((-1i32) as i64 as u64, &mut ab);
        put_u32_field(2, 48_000, &mut ab);

        let mut raw = Vec::new();
        put_tag(10, WT_BYTES, &mut raw);
        put_varint(ab.len() as u64, &mut raw);
        raw.extend_from_slice(&ab);
        put_tag(11, WT_VARINT, &mut raw);
        put_varint((-2i32) as i64 as u64, &mut raw);

        let mut budget = MAX_DECODED_BYTES_PER_FRAME;
        let opt = PublishOption::decode_at(&raw, 0, &mut budget).unwrap();
        assert_eq!(opt.audio_bitrates, [0; 3]);
        assert_eq!(opt.degradation_preference, (-2i32) as u32);

        let mut encoded = Vec::new();
        opt.encode_into(&mut encoded);
        let mut budget2 = MAX_DECODED_BYTES_PER_FRAME;
        let round = PublishOption::decode_at(&encoded, 0, &mut budget2).unwrap();
        assert_eq!(round.degradation_preference, (-2i32) as u32);
    }

    #[test]
    fn custom_event_rejects_name_len_over_u8_max() {
        let name = "a".repeat(256);
        let req = SfuRequest::CustomEvent(CustomEvent {
            name: name.clone(),
            data: b"ok".to_vec(),
        });
        let mut raw = Vec::new();
        req.encode_into(&mut raw);
        assert!(raw.is_empty());
        assert!(matches!(
            req.encode_frame_into(&mut raw),
            Err(SignalError::Invalid(_))
        ));

        let ev = SfuEvent::CustomEvent(CustomEvent {
            name,
            data: b"ok".to_vec(),
        });
        ev.encode_into(&mut raw);
        assert!(raw.is_empty());
        assert!(matches!(
            ev.encode_frame_into(&mut raw),
            Err(SignalError::Invalid(_))
        ));
    }
}
