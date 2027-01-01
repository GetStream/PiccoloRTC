//! Minimal `#![no_std]` compact JSON writer (no `serde`).

use alloc::string::String;

use crate::policy::AttachedInfo;
use crate::proto::{CloseCode, SessionUpdate, Track};
use crate::state::{CallSnapshot, ParticipantView, StateDelta};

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
    }

    pub fn u32_val(&mut self, mut v: u32) {
        self.comma();
        let mut tmp = [0u8; 10];
        let mut i = tmp.len();
        loop {
            i -= 1;
            tmp[i] = b'0' + (v % 10) as u8;
            v /= 10;
            if v == 0 {
                break;
            }
        }
        // SAFETY: `tmp[i..]` contains only ASCII digits `b'0'..=b'9'`.
        let digits = unsafe { core::str::from_utf8_unchecked(&tmp[i..]) };
        self.buf.push_str(digits);
    }

    pub fn u64_val(&mut self, mut v: u64) {
        self.comma();
        let mut tmp = [0u8; 20];
        let mut i = tmp.len();
        loop {
            i -= 1;
            tmp[i] = b'0' + (v % 10) as u8;
            v /= 10;
            if v == 0 {
                break;
            }
        }
        // SAFETY: `tmp[i..]` contains only ASCII digits `b'0'..=b'9'`.
        let digits = unsafe { core::str::from_utf8_unchecked(&tmp[i..]) };
        self.buf.push_str(digits);
    }

    pub fn kv_u64(&mut self, k: &str, v: u64) {
        self.key(k);
        self.u64_val(v);
    }

    pub fn bool_val(&mut self, v: bool) {
        self.comma();
        self.buf.push_str(if v { "true" } else { "false" });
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
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    let v = c as u32;
                    let esc = [
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[((v >> 4) & 0xf) as usize],
                        HEX[(v & 0xf) as usize],
                    ];
                    // SAFETY: `esc` contains only ASCII bytes.
                    let escape = unsafe { core::str::from_utf8_unchecked(&esc) };
                    self.buf.push_str(escape);
                }
                c => self.buf.push(c),
            }
        }
        self.buf.push('"');
    }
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
    format_attached_inner(att, false)
}

pub fn format_attached_full(att: &AttachedInfo) -> String {
    format_attached_inner(att, true)
}

fn format_attached_inner(att: &AttachedInfo, embed_session_update: bool) -> String {
    let mut w = JsonWriter::with_capacity(256 + att.url.len());
    w.begin_obj();
    w.kv_str("type", "attached");
    w.kv_str("session_id", &att.session_id);
    w.kv_u32("self_participant_id", att.self_participant_id);
    w.kv_u32("epoch", att.epoch);
    w.kv_u32("started_at_unix", att.started_at_unix);
    w.kv_bool("e2ee_enabled", att.e2ee_enabled);
    w.kv_u32("generation", att.generation);
    w.kv_str("url", &att.url);
    w.kv_str("transport", att.transport);
    w.kv_bool("media_capable", att.media_capable);
    w.kv_bool("has_session_update", att.session_update.is_some());
    if let Some(su) = att.session_update.as_ref() {
        if let Some(grants) = su.grants.as_ref() {
            w.kv_bool("can_publish_audio", grants.can_publish_audio);
        }
        if embed_session_update {
            w.key("session_update");
            w.begin_obj();
            write_session_update_fields(&mut w, su);
            w.end_obj();
        }
    }
    w.end_obj();
    w.finish()
}

pub fn format_closed(code: CloseCode) -> String {
    let mut w = JsonWriter::with_capacity(80);
    w.begin_obj();
    w.kv_str("type", "closed");
    w.kv_u32("code", code.to_u32());
    w.kv_str("reason", code.as_str());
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

pub fn format_session_update(dir: &SessionUpdate) -> String {
    let mut w = JsonWriter::with_capacity(256);
    w.begin_obj();
    w.kv_str("type", "session_update");
    write_session_update_fields(&mut w, dir);
    w.end_obj();
    w.finish()
}

#[inline(never)]
fn write_session_update_fields(w: &mut JsonWriter, dir: &SessionUpdate) {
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
            w.kv_u32("track_type", o.track_type.to_u32());
            w.kv_u32("codec", o.codec.to_u32());
            w.kv_u32("max_bitrate_bps", o.max_bitrate_bps);
            w.kv_u32("max_width", o.max_width);
            w.kv_u32("max_height", o.max_height);
            w.kv_u32("max_fps", o.max_fps);
            w.kv_bool("paused", o.paused);
            if !o.layers.is_empty() {
                w.key("layers");
                w.begin_arr();
                for l in &o.layers {
                    w.begin_obj();
                    w.kv_str("rid", &l.rid);
                    w.kv_bool("active", l.active);
                    w.kv_u32("max_bitrate_bps", l.max_bitrate_bps);
                    if l.scale_resolution_down_by_bits != 0 {
                        w.kv_u32(
                            "scale_resolution_down_by_bits",
                            l.scale_resolution_down_by_bits,
                        );
                    }
                    if !l.scalability_mode.is_empty() {
                        w.kv_str("scalability_mode", &l.scalability_mode);
                    }
                    w.end_obj();
                }
                w.end_arr();
            }
            if o.audio_bitrates.iter().any(|&b| b != 0) {
                w.key("audio_bitrates");
                w.begin_arr();
                for (profile, &bps) in o.audio_bitrates.iter().enumerate() {
                    if bps != 0 {
                        w.begin_obj();
                        w.kv_u32("profile", profile as u32);
                        w.kv_u32("max_bitrate_bps", bps);
                        w.end_obj();
                    }
                }
                w.end_arr();
            }
            if o.degradation_preference != 0 {
                w.kv_u32("degradation_preference", o.degradation_preference);
            }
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
            w.kv_u32("reason", m.reason.to_u32());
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
    w.kv_u32("track_type", t.track_type.to_u32());
    w.kv_bool("muted", t.muted);
    w.kv_bool("paused", t.paused);
    w.key("encodings");
    w.begin_arr();
    for e in &t.encodings {
        w.begin_obj();
        w.kv_u32("codec", e.codec.to_u32());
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
