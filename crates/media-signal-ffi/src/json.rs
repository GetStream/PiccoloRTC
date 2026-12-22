//! Minimal `#![no_std]` compact JSON writer and strict RFC 8259 config parser (no `serde`).

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt::Write;

use media_signal::policy::AttachedInfo;
use media_signal::proto::{
    CloseCode, CodecId, CustomEvent, LiveState, SessionUpdate, Track, TrackType,
    TrackUnpublishReason,
};
use media_signal::state::{CallSnapshot, ParticipantView, StateDelta};
use media_signal::unpack_participant_state;

// -----------------------------------------------------------------------------
// Compact JSON Writer
// -----------------------------------------------------------------------------

pub struct JsonWriter {
    buf: String,
    need_comma: bool,
}

impl JsonWriter {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: String::with_capacity(cap),
            need_comma: false,
        }
    }

    pub fn finish(self) -> String {
        self.buf
    }

    fn comma(&mut self) {
        if self.need_comma {
            self.buf.push(',');
        }
        self.need_comma = true;
    }

    pub fn begin_obj(&mut self) {
        self.comma();
        self.buf.push('{');
        self.need_comma = false;
    }

    pub fn end_obj(&mut self) {
        self.buf.push('}');
        self.need_comma = true;
    }

    pub fn begin_arr(&mut self) {
        self.comma();
        self.buf.push('[');
        self.need_comma = false;
    }

    pub fn end_arr(&mut self) {
        self.buf.push(']');
        self.need_comma = true;
    }

    pub fn key(&mut self, k: &str) {
        self.comma();
        self.write_str_raw(k);
        self.buf.push(':');
        self.need_comma = false;
    }

    pub fn str_val(&mut self, v: &str) {
        self.comma();
        self.write_str_raw(v);
        self.need_comma = true;
    }

    pub fn u32_val(&mut self, v: u32) {
        self.comma();
        let _ = write!(&mut self.buf, "{v}");
        self.need_comma = true;
    }

    pub fn bool_val(&mut self, v: bool) {
        self.comma();
        self.buf.push_str(if v { "true" } else { "false" });
        self.need_comma = true;
    }

    pub fn kv_str(&mut self, k: &str, v: &str) {
        self.key(k);
        self.str_val(v);
    }

    pub fn kv_u32(&mut self, k: &str, v: u32) {
        self.key(k);
        self.u32_val(v);
    }

    pub fn kv_bool(&mut self, k: &str, v: bool) {
        self.key(k);
        self.bool_val(v);
    }

    pub fn kv_u32_slice(&mut self, k: &str, vals: &[u32]) {
        self.key(k);
        self.begin_arr();
        for &v in vals {
            self.u32_val(v);
        }
        self.end_arr();
    }

    pub fn kv_str_slice(&mut self, k: &str, vals: &[String]) {
        self.key(k);
        self.begin_arr();
        for v in vals {
            self.str_val(v);
        }
        self.end_arr();
    }

    pub fn kv_base64(&mut self, k: &str, input: &[u8]) {
        const TBL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        self.key(k);
        self.comma();
        self.buf.reserve(input.len().div_ceil(3) * 4 + 2);
        self.buf.push('"');
        for chunk in input.chunks(3) {
            let b0 = chunk[0] as usize;
            let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
            let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
            self.buf.push(TBL[b0 >> 2] as char);
            self.buf.push(TBL[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
            if chunk.len() > 1 {
                self.buf.push(TBL[((b1 & 0x0f) << 2) | (b2 >> 6)] as char);
            } else {
                self.buf.push('=');
            }
            if chunk.len() > 2 {
                self.buf.push(TBL[b2 & 0x3f] as char);
            } else {
                self.buf.push('=');
            }
        }
        self.buf.push('"');
        self.need_comma = true;
    }

    fn write_str_raw(&mut self, s: &str) {
        self.buf.push('"');
        for ch in s.chars() {
            match ch {
                '"' => self.buf.push_str("\\\""),
                '\\' => self.buf.push_str("\\\\"),
                '\n' => self.buf.push_str("\\n"),
                '\r' => self.buf.push_str("\\r"),
                '\t' => self.buf.push_str("\\t"),
                '\u{08}' => self.buf.push_str("\\b"),
                '\u{0c}' => self.buf.push_str("\\f"),
                c if (c as u32) < 0x20 => {
                    let _ = write!(&mut self.buf, "\\u{:04x}", c as u32);
                }
                c => self.buf.push(c),
            }
        }
        self.buf.push('"');
    }
}

pub fn close_code_str(code: CloseCode) -> &'static str {
    match code {
        CloseCode::Unspecified => "unspecified",
        CloseCode::Leave => "leave",
        CloseCode::Replaced => "replaced",
        CloseCode::Kicked => "kicked",
        CloseCode::CallEnded => "call_ended",
        CloseCode::Drain => "drain",
        CloseCode::ResumeExpired => "resume_expired",
        CloseCode::Unauthorized => "unauthorized",
        CloseCode::Forbidden => "forbidden",
        CloseCode::CallFull => "call_full",
        CloseCode::E2eeRequired => "e2ee_required",
        CloseCode::StaleGeneration => "stale_generation",
        CloseCode::Invalid => "invalid",
        CloseCode::Unavailable => "unavailable",
        CloseCode::Unknown(_) => "unknown",
    }
}

pub fn track_type_u32(t: TrackType) -> u32 {
    t.to_u32()
}

pub fn codec_id_u32(c: CodecId) -> u32 {
    c.to_u32()
}

pub fn unpublish_reason_u32(r: TrackUnpublishReason) -> u32 {
    r.to_u32()
}

pub fn format_state_changed(from: &str, to: &str) -> String {
    let mut w = JsonWriter::with_capacity(80);
    w.begin_obj();
    w.kv_str("type", "state_changed");
    w.kv_str("from", from);
    w.kv_str("to", to);
    w.end_obj();
    w.finish()
}

pub fn format_attached(att: &AttachedInfo) -> String {
    let mut w = JsonWriter::with_capacity(256 + att.url.len());
    w.begin_obj();
    w.kv_str("type", "attached");
    w.kv_str("session_id", &att.session_id);
    w.kv_u32("self_participant_id", att.self_participant_id);
    w.kv_u32("epoch", att.epoch);
    w.kv_u32("state_version", att.state_version);
    w.kv_u32("started_at_unix", att.started_at_unix);
    w.kv_bool("e2ee_enabled", att.e2ee_enabled);
    w.kv_u32("generation", att.generation);
    w.kv_str("url", &att.url);
    w.kv_str("transport", att.transport);
    w.kv_bool("media_capable", att.media_capable);
    w.kv_bool("has_session_update", att.session_update.is_some());
    w.end_obj();
    w.finish()
}

pub fn format_closed(code: CloseCode) -> String {
    let mut w = JsonWriter::with_capacity(80);
    w.begin_obj();
    w.kv_str("type", "closed");
    w.kv_u32("code", code.to_u32());
    w.kv_str("reason", close_code_str(code));
    w.end_obj();
    w.finish()
}

pub fn format_error(code: &str, message: &str) -> String {
    let mut w = JsonWriter::with_capacity(80 + code.len() + message.len());
    w.begin_obj();
    w.kv_str("type", "error");
    w.kv_str("code", code);
    w.kv_str("message", message);
    w.end_obj();
    w.finish()
}

pub fn format_custom_event(ev: &CustomEvent) -> String {
    let mut w = JsonWriter::with_capacity(64 + ev.name.len() + ev.data.len().div_ceil(3) * 4);
    w.begin_obj();
    w.kv_str("type", "custom_event");
    w.kv_str("name", &ev.name);
    w.kv_base64("data_b64", &ev.data);
    w.end_obj();
    w.finish()
}

pub fn format_live_state(ls: &LiveState) -> String {
    let mut w = JsonWriter::with_capacity(128 + ls.participant_states.len() * 48);
    w.begin_obj();
    w.kv_str("type", "live_state");
    w.kv_u32("seq", ls.seq);
    w.kv_u32("dominant_speaker_id", ls.dominant_speaker_id);
    w.key("participants");
    w.begin_arr();
    for &raw in &ls.participant_states {
        let (pid, quality, speaking, level) = unpack_participant_state(raw);
        w.begin_obj();
        w.kv_u32("participant_id", pid);
        w.kv_u32("conn_quality", u32::from(quality));
        w.kv_bool("is_speaking", speaking);
        w.kv_u32("audio_level", u32::from(level));
        w.end_obj();
    }
    w.end_arr();
    w.end_obj();
    w.finish()
}

pub fn format_session_update(dir: &SessionUpdate) -> String {
    let mut w = JsonWriter::with_capacity(256);
    w.begin_obj();
    w.kv_str("type", "session_update");
    if let Some(g) = &dir.grants {
        w.key("grants");
        w.begin_obj();
        w.kv_bool("can_publish_audio", g.can_publish_audio);
        w.kv_bool("can_publish_video", g.can_publish_video);
        w.kv_bool("can_screenshare", g.can_screenshare);
        w.end_obj();
    }
    if let Some(opts) = &dir.publish_options {
        w.key("publish_options");
        w.begin_arr();
        for o in &opts.publish_options {
            w.begin_obj();
            w.kv_u32("track_id", o.track_id);
            w.kv_u32("track_type", track_type_u32(o.track_type));
            w.kv_u32("codec", codec_id_u32(o.codec));
            w.kv_u32("max_bitrate_bps", o.max_bitrate_bps);
            w.kv_u32("max_width", o.max_width);
            w.kv_u32("max_height", o.max_height);
            w.kv_u32("max_fps", o.max_fps);
            w.kv_bool("paused", o.paused);
            w.kv_str_slice("active_rids", &o.active_rids);
            w.end_obj();
        }
        w.end_arr();
    }
    if !dir.remote_mutes.is_empty() {
        w.key("remote_mutes");
        w.begin_arr();
        for m in &dir.remote_mutes {
            w.begin_obj();
            w.kv_u32("track_id", m.track_id);
            w.kv_u32("reason", unpublish_reason_u32(m.reason));
            w.end_obj();
        }
        w.end_arr();
    }
    if let Some(it) = &dir.inbound_tracks {
        w.key("inbound_tracks");
        w.begin_obj();
        w.kv_bool("is_snapshot", it.is_snapshot);
        w.key("tracks");
        w.begin_arr();
        for tr in &it.tracks {
            w.begin_obj();
            w.kv_u32("receiver_id", tr.receiver_id);
            w.kv_u32("participant_id", tr.participant_id);
            w.kv_u32("track_id", tr.track_id);
            w.kv_bool("paused", tr.paused);
            w.kv_u32("ssrc", tr.ssrc);
            w.kv_u32("rtx_ssrc", tr.rtx_ssrc);
            w.end_obj();
        }
        w.end_arr();
        w.kv_u32_slice("removed_receiver_ids", &it.removed_receiver_ids);
        w.end_obj();
    }
    // Never log or expose raw resume_token contents in event JSON.
    w.kv_bool("resume_token_rotated", !dir.resume_token.is_empty());
    w.kv_u32("resume_ttl_seconds", dir.resume_ttl_seconds);
    w.end_obj();
    w.finish()
}

pub fn format_snapshot(snap: &CallSnapshot, event_type: &str) -> String {
    let mut w = JsonWriter::with_capacity(128 + snap.participants.len() * 128);
    w.begin_obj();
    w.kv_str("type", event_type);
    w.kv_u32("epoch", snap.epoch);
    w.kv_u32("version", snap.version);
    w.kv_bool("truncated", snap.truncated);
    w.kv_u32("total", snap.total);
    w.kv_u32("anonymous", snap.anonymous);
    w.kv_u32_slice("pins", &snap.pins);
    w.key("participants");
    w.begin_arr();
    for p in &snap.participants {
        write_participant(&mut w, p);
    }
    w.end_arr();
    w.end_obj();
    w.finish()
}

pub fn format_state_delta(d: &StateDelta) -> String {
    let mut w = JsonWriter::with_capacity(128 + d.upserted.len() * 128);
    w.begin_obj();
    w.kv_str(
        "type",
        if d.is_snapshot {
            "state_snapshot"
        } else {
            "state_delta"
        },
    );
    w.kv_u32("epoch", d.epoch);
    w.kv_u32("version", d.version);
    w.kv_bool("is_snapshot", d.is_snapshot);
    w.kv_bool("truncated", d.truncated);
    w.kv_u32("total", d.total);
    w.kv_u32("anonymous", d.anonymous);
    w.kv_bool("pins_changed", d.pins_changed);
    if d.pins_changed || d.is_snapshot {
        w.kv_u32_slice("pins", &d.pins);
    }
    w.key(if d.is_snapshot {
        "participants"
    } else {
        "upserted"
    });
    w.begin_arr();
    for p in &d.upserted {
        write_participant(&mut w, p);
    }
    w.end_arr();
    w.kv_u32_slice("removed", &d.removed);
    w.end_obj();
    w.finish()
}

fn write_participant(w: &mut JsonWriter, p: &ParticipantView) {
    w.begin_obj();
    w.kv_u32("participant_id", p.participant_id);
    w.kv_bool("backstage", p.backstage);
    w.kv_str("user_id", &p.user_id);
    w.kv_str("session_id", &p.session_id);
    if let Some(tracks) = &p.tracks {
        w.key("tracks");
        w.begin_arr();
        for t in tracks {
            write_track(w, t);
        }
        w.end_arr();
    }
    if let Some(md) = &p.metadata {
        w.key("metadata");
        w.begin_obj();
        w.kv_str("name", &md.name);
        w.kv_str("image", &md.image);
        w.kv_str_slice("roles", &md.roles);
        w.kv_u32("joined_at_offset_seconds", md.joined_at_offset_seconds);
        if !md.custom.is_empty() {
            if let Ok(custom) = core::str::from_utf8(&md.custom) {
                w.kv_str("custom", custom);
            } else {
                w.kv_base64("custom_b64", &md.custom);
            }
        }
        w.end_obj();
    }
    w.end_obj();
}

fn write_track(w: &mut JsonWriter, t: &Track) {
    w.begin_obj();
    w.kv_u32("track_id", t.track_id);
    w.kv_u32("track_type", track_type_u32(t.track_type));
    w.kv_bool("muted", t.muted);
    w.kv_bool("paused", t.paused);
    w.key("encodings");
    w.begin_arr();
    for e in &t.encodings {
        w.begin_obj();
        w.kv_u32("codec", codec_id_u32(e.codec));
        w.kv_u32("payload_type", e.payload_type);
        w.kv_u32("rtx_payload_type", e.rtx_payload_type);
        w.kv_u32("red_payload_type", e.red_payload_type);
        w.kv_u32("clock_rate", e.clock_rate);
        w.kv_u32("channels", e.channels);
        w.kv_bool("dtx", e.dtx);
        if !e.fmtp.is_empty() {
            w.kv_str("fmtp", &e.fmtp);
        }
        w.end_obj();
    }
    w.end_arr();
    w.key("layers");
    w.begin_arr();
    for l in &t.layers {
        w.begin_obj();
        w.kv_u32("ssrc", l.ssrc);
        w.kv_u32("rtx_ssrc", l.rtx_ssrc);
        if !l.rid.is_empty() {
            w.kv_str("rid", &l.rid);
        }
        w.kv_u32("width", l.width);
        w.kv_u32("height", l.height);
        w.kv_u32("fps", l.fps);
        w.kv_u32("max_bitrate_bps", l.max_bitrate_bps);
        w.kv_bool("inactive", l.inactive);
        w.end_obj();
    }
    w.end_arr();
    w.end_obj();
}

// -----------------------------------------------------------------------------
// Strict RFC 8259 JSON Config Parser
// -----------------------------------------------------------------------------

/// Parsed configuration from strict JSON (`qa_signal_new_json`).
#[derive(Debug, Clone)]
pub struct ParsedConfigJson {
    pub transport_mode: u32,
    pub include_metadata: bool,
    pub e2ee: bool,
    pub allow_cross_host_migrate: bool,
    pub has_token_provider: bool,
    pub wants_state_snapshots: bool,
    pub wants_state_deltas: bool,
    pub reconnect_backoff_ms: u32,
    pub max_backoff_ms: u32,
    pub max_retries: u32,
    pub attach_timeout_ms: u32,
    pub token_timeout_ms: u32,
    pub codecs: Vec<u32>,
}

impl Default for ParsedConfigJson {
    fn default() -> Self {
        Self {
            transport_mode: 0,
            include_metadata: false,
            e2ee: false,
            allow_cross_host_migrate: false,
            has_token_provider: true,
            wants_state_snapshots: true,
            wants_state_deltas: false,
            reconnect_backoff_ms: 0,
            max_backoff_ms: 0,
            max_retries: 0,
            attach_timeout_ms: 0,
            token_timeout_ms: 0,
            codecs: Vec::new(),
        }
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<u8> {
        let b = self.bytes.get(self.pos).copied()?;
        self.pos += 1;
        Some(b)
    }

    fn expect_byte(&mut self, expected: u8) -> Result<(), &'static str> {
        self.skip_ws();
        match self.next() {
            Some(b) if b == expected => Ok(()),
            _ => Err("unexpected token"),
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, &'static str> {
        let mut val: u16 = 0;
        for _ in 0..4 {
            let b = self.next().ok_or("truncated unicode escape")?;
            let digit = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err("invalid hex digit"),
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    }

    fn parse_string(&mut self, max_len: usize) -> Result<String, &'static str> {
        self.skip_ws();
        if self.next() != Some(b'"') {
            return Err("expected string");
        }
        let mut out = String::new();
        while let Some(b) = self.next() {
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    let esc = self.next().ok_or("truncated escape")?;
                    let ch = match esc {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{08}',
                        b'f' => '\u{0c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let code = self.parse_hex4()?;
                            if (0xd800..=0xdbff).contains(&code) {
                                if self.next() != Some(b'\\') || self.next() != Some(b'u') {
                                    return Err("missing low surrogate");
                                }
                                let low = self.parse_hex4()?;
                                if !(0xdc00..=0xdfff).contains(&low) {
                                    return Err("invalid low surrogate");
                                }
                                let cp = 0x10000
                                    + (((code as u32 - 0xd800) << 10) | (low as u32 - 0xdc00));
                                char::from_u32(cp).ok_or("invalid code point")?
                            } else if (0xdc00..=0xdfff).contains(&code) {
                                return Err("unpaired low surrogate");
                            } else {
                                char::from_u32(code as u32).ok_or("invalid code point")?
                            }
                        }
                        _ => return Err("invalid escape"),
                    };
                    if out.len() + ch.len_utf8() > max_len {
                        return Err("string too long");
                    }
                    out.push(ch);
                }
                0x00..=0x1f => return Err("unescaped control character"),
                b if b < 0x80 => {
                    if out.len() >= max_len {
                        return Err("string too long");
                    }
                    out.push(b as char);
                }
                b => {
                    let width = if b & 0xe0 == 0xc0 {
                        2
                    } else if b & 0xf0 == 0xe0 {
                        3
                    } else if b & 0xf8 == 0xf0 {
                        4
                    } else {
                        return Err("invalid utf-8");
                    };
                    if out.len() + width > max_len {
                        return Err("string too long");
                    }
                    let start = self.pos - 1;
                    let end = start + width;
                    let slice = self.bytes.get(start..end).ok_or("truncated utf-8")?;
                    let s = core::str::from_utf8(slice).map_err(|_| "invalid utf-8")?;
                    out.push_str(s);
                    self.pos = end;
                }
            }
        }
        Err("unterminated string")
    }

    fn parse_bool(&mut self) -> Result<bool, &'static str> {
        self.skip_ws();
        if self.bytes[self.pos..].starts_with(b"true") {
            self.pos += 4;
            Ok(true)
        } else if self.bytes[self.pos..].starts_with(b"false") {
            self.pos += 5;
            Ok(false)
        } else {
            Err("expected boolean")
        }
    }

    fn parse_u32(&mut self) -> Result<u32, &'static str> {
        self.skip_ws();
        let start = self.pos;
        let first = self.peek().ok_or("expected integer")?;
        if first == b'-' {
            return Err("negative integer not allowed");
        }
        if !first.is_ascii_digit() {
            return Err("expected integer");
        }
        if first == b'0' {
            self.pos += 1;
            if let Some(next) = self.peek() {
                if next.is_ascii_digit() || matches!(next, b'.' | b'e' | b'E') {
                    return Err("invalid integer format");
                }
            }
            return Ok(0);
        }
        let mut val: u32 = 0;
        while let Some(b) = self.peek() {
            if !b.is_ascii_digit() {
                if matches!(b, b'.' | b'e' | b'E') {
                    return Err("fractional or exponent number not allowed");
                }
                break;
            }
            self.pos += 1;
            val = val
                .checked_mul(10)
                .and_then(|v| v.checked_add((b - b'0') as u32))
                .ok_or("integer overflow")?;
        }
        if self.pos == start {
            return Err("expected integer");
        }
        Ok(val)
    }

    fn parse_u32_array(&mut self, max_len: usize) -> Result<Vec<u32>, &'static str> {
        self.expect_byte(b'[')?;
        self.skip_ws();
        let mut out = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(out);
        }
        loop {
            if out.len() >= max_len {
                return Err("array too long");
            }
            out.push(self.parse_u32()?);
            self.skip_ws();
            match self.next() {
                Some(b',') => continue,
                Some(b']') => return Ok(out),
                _ => return Err("expected ',' or ']'"),
            }
        }
    }
}

/// Strictly parse a JSON object into [`ParsedConfigJson`].
/// Rejects: trailing garbage, duplicate keys, unknown fields, wrong types,
/// negative/fractional/overflow integers, invalid UTF-8, oversized keys, and `e2ee: true`.
pub fn parse_config_json(src: &str) -> Result<ParsedConfigJson, &'static str> {
    const MAX_KEY_LEN: usize = 64;
    let mut p = JsonParser::new(src);
    let mut cfg = ParsedConfigJson::default();
    let mut seen_mask: u16 = 0;

    p.expect_byte(b'{')?;
    p.skip_ws();
    if p.peek() == Some(b'}') {
        p.pos += 1;
        p.skip_ws();
        if p.pos != p.bytes.len() {
            return Err("trailing characters");
        }
        return Ok(cfg);
    }

    loop {
        let key = p.parse_string(MAX_KEY_LEN)?;
        let bit = match key.as_str() {
            "transport_mode" => 1u16 << 0,
            "include_metadata" => 1u16 << 1,
            "e2ee" => 1u16 << 2,
            "allow_cross_host_migrate" => 1u16 << 3,
            "has_token_provider" => 1u16 << 4,
            "wants_state_snapshots" => 1u16 << 5,
            "wants_state_deltas" => 1u16 << 6,
            "reconnect_backoff_ms" => 1u16 << 7,
            "max_backoff_ms" => 1u16 << 8,
            "max_retries" => 1u16 << 9,
            "attach_timeout_ms" => 1u16 << 10,
            "token_timeout_ms" => 1u16 << 11,
            "codecs" => 1u16 << 12,
            _ => return Err("unknown field"),
        };
        if seen_mask & bit != 0 {
            return Err("duplicate key");
        }
        seen_mask |= bit;
        p.expect_byte(b':')?;
        match key.as_str() {
            "transport_mode" => {
                let v = p.parse_u32()?;
                if v > 3 {
                    return Err("invalid transport_mode");
                }
                cfg.transport_mode = v;
            }
            "include_metadata" => cfg.include_metadata = p.parse_bool()?,
            "e2ee" => {
                let v = p.parse_bool()?;
                if v {
                    return Err("e2ee is not supported");
                }
                cfg.e2ee = false;
            }
            "allow_cross_host_migrate" => cfg.allow_cross_host_migrate = p.parse_bool()?,
            "has_token_provider" => cfg.has_token_provider = p.parse_bool()?,
            "wants_state_snapshots" => cfg.wants_state_snapshots = p.parse_bool()?,
            "wants_state_deltas" => cfg.wants_state_deltas = p.parse_bool()?,
            "reconnect_backoff_ms" => cfg.reconnect_backoff_ms = p.parse_u32()?,
            "max_backoff_ms" => cfg.max_backoff_ms = p.parse_u32()?,
            "max_retries" => cfg.max_retries = p.parse_u32()?,
            "attach_timeout_ms" => cfg.attach_timeout_ms = p.parse_u32()?,
            "token_timeout_ms" => cfg.token_timeout_ms = p.parse_u32()?,
            "codecs" => cfg.codecs = p.parse_u32_array(32)?,
            _ => unreachable!(),
        }
        p.skip_ws();
        match p.next() {
            Some(b',') => continue,
            Some(b'}') => break,
            _ => return Err("expected ',' or '}'"),
        }
    }
    p.skip_ws();
    if p.pos != p.bytes.len() {
        return Err("trailing characters");
    }
    Ok(cfg)
}
