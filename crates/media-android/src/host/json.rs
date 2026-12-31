//! JSON serialization/parsing helpers, default track specs, and strict TLS root loading.
use super::*;

pub(super) fn default_audio_track(
    ssrc: u32,
    rtx_ssrc: u32,
    red: bool,
    rtx: bool,
    dtx: bool,
    muted: bool,
) -> Track {
    let use_rtx = rtx && rtx_ssrc != 0 && rtx_ssrc != ssrc;
    Track {
        track_id: 1,
        track_type: TrackType::Audio,
        muted,
        paused: false,
        encodings: vec![Encoding {
            codec: CodecId::Opus,
            payload_type: OPUS_PT as u32,
            rtx_payload_type: if use_rtx { RTX_PAYLOAD_TYPE as u32 } else { 0 },
            red_payload_type: if red { RED_PAYLOAD_TYPE as u32 } else { 0 },
            clock_rate: SAMPLE_RATE,
            channels: 1,
            dtx,
            fmtp: OPUS_FMTP.to_string(),
        }],
        layers: vec![Layer {
            ssrc,
            rtx_ssrc: if use_rtx { rtx_ssrc } else { 0 },
            rid: String::new(),
            width: 0,
            height: 0,
            fps: 0,
            max_bitrate_bps: 0,
            inactive: false,
        }],
    }
}

/// Minimal RFC 4648 base64 encoder with `=` padding (no extra crate dependency).
pub(super) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = chunk.get(1).copied().unwrap_or(0) as usize;
        let b2 = chunk.get(2).copied().unwrap_or(0) as usize;
        out.push(TABLE[b0 >> 2] as char);
        out.push(TABLE[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((b1 & 0x0f) << 2) | (b2 >> 6)] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[b2 & 0x3f] as char
        } else {
            '='
        });
    }
    out
}

/// Load valid individual PEM certificates from a directory (e.g. Android Conscrypt/system CA dirs).
/// Skips unreadable or non-PEM files and stops accumulating at `MAX_CA_DIR_BYTES`.
pub(super) fn load_pem_from_dir(dir: &Path, out: &mut Vec<u8>) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut loaded = 0usize;
    for entry in entries.flatten() {
        if out.len() >= MAX_CA_DIR_BYTES {
            break;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_CA_FILE_BYTES {
            continue;
        }
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        if roots_from_pem(&bytes).is_ok() {
            if out.len().saturating_add(bytes.len()).saturating_add(1) > MAX_CA_DIR_BYTES {
                break;
            }
            out.extend_from_slice(&bytes);
            if !bytes.ends_with(b"\n") {
                out.push(b'\n');
            }
            loaded += 1;
        }
    }
    loaded
}

pub(super) fn default_connector(ca_pem: &[u8]) -> anyhow::Result<Arc<dyn Connector>> {
    let roots = if !ca_pem.is_empty() {
        roots_from_pem(ca_pem)?
    } else {
        let mut found = None;
        for path in [
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/ssl/cert.pem",
            "/etc/pki/tls/certs/ca-bundle.crt",
        ] {
            if let Ok(pem) = std::fs::read(path) {
                if let Ok(r) = roots_from_pem(&pem) {
                    found = Some(r);
                    break;
                }
            }
        }
        if found.is_none() {
            let mut combined = Vec::new();
            for dir in ANDROID_CA_DIRS {
                if load_pem_from_dir(Path::new(dir), &mut combined) > 0 {
                    // Prefer the updatable Conscrypt APEX store when populated.
                    break;
                }
            }
            if !combined.is_empty() {
                found = roots_from_pem(&combined).ok();
            }
        }
        found
            .ok_or_else(|| anyhow::anyhow!("ca_pem is required: no system CA certificates found"))?
    };
    Ok(Arc::new(DefaultConnector::new(roots)))
}

// -----------------------------------------------------------------------------
// Strict JSON parsing & serialization helpers
// -----------------------------------------------------------------------------

pub(super) fn track_type_str(tt: TrackType) -> &'static str {
    match tt {
        TrackType::Unspecified => "unspecified",
        TrackType::Audio => "audio",
        TrackType::Video => "video",
        TrackType::ScreenShare => "screen_share",
        TrackType::ScreenShareAudio => "screen_share_audio",
        TrackType::Unknown(_) => "unknown",
    }
}

pub(super) fn parse_track_type(v: Option<&JsonVal>) -> anyhow::Result<TrackType> {
    let Some(v) = v else {
        return Ok(TrackType::Unspecified);
    };
    if let Some(n) = v.as_u64() {
        let id = u32::try_from(n).map_err(|_| anyhow::anyhow!("track_type overflows u32: {n}"))?;
        return Ok(TrackType::from_u32(id));
    }
    let Some(s) = v.as_str() else {
        anyhow::bail!("track_type must be string or non-negative integer");
    };
    match s.to_ascii_lowercase().as_str() {
        "" | "unspecified" => Ok(TrackType::Unspecified),
        "audio" => Ok(TrackType::Audio),
        "video" => Ok(TrackType::Video),
        "screen_share" | "screenshare" => Ok(TrackType::ScreenShare),
        "screen_share_audio" | "screenshareaudio" => Ok(TrackType::ScreenShareAudio),
        other => anyhow::bail!("unknown track_type: {other}"),
    }
}

pub(super) fn codec_id_str(c: CodecId) -> &'static str {
    match c {
        CodecId::Unspecified => "unspecified",
        CodecId::Opus => "opus",
        CodecId::Vp8 => "vp8",
        CodecId::H264 => "h264",
        CodecId::Vp9 => "vp9",
        CodecId::Av1 => "av1",
        CodecId::Pcmu => "pcmu",
        CodecId::Pcma => "pcma",
        CodecId::Unknown(_) => "unknown",
    }
}

pub(super) fn parse_codec_id(v: Option<&JsonVal>) -> anyhow::Result<CodecId> {
    let Some(v) = v else {
        return Ok(CodecId::Unspecified);
    };
    if let Some(n) = v.as_u64() {
        let id = u32::try_from(n).map_err(|_| anyhow::anyhow!("codec overflows u32: {n}"))?;
        return Ok(CodecId::from_u32(id));
    }
    let Some(s) = v.as_str() else {
        anyhow::bail!("codec must be string or non-negative integer");
    };
    match s.to_ascii_lowercase().as_str() {
        "" | "unspecified" => Ok(CodecId::Unspecified),
        "opus" => Ok(CodecId::Opus),
        "vp8" => Ok(CodecId::Vp8),
        "h264" => Ok(CodecId::H264),
        "vp9" => Ok(CodecId::Vp9),
        "av1" => Ok(CodecId::Av1),
        "pcmu" => Ok(CodecId::Pcmu),
        "pcma" => Ok(CodecId::Pcma),
        other => anyhow::bail!("unknown codec: {other}"),
    }
}

fn write_grants(o: &mut mini_json::JsonObject<'_>, g: &CallGrants) {
    o.field_bool("can_publish_audio", g.can_publish_audio);
    o.field_bool("can_publish_video", g.can_publish_video);
    o.field_bool("can_screenshare", g.can_screenshare);
}

fn write_publish_option(o: &mut mini_json::JsonObject<'_>, opt: &PublishOption) {
    o.field_str("track_type", track_type_str(opt.track_type));
    o.field_str("codec", codec_id_str(opt.codec));
    o.field_u32("max_bitrate_bps", opt.max_bitrate_bps);
    o.field_u32("max_width", opt.max_width);
    o.field_u32("max_height", opt.max_height);
    o.field_u32("max_fps", opt.max_fps);
    o.field_bool("paused", opt.paused);
    o.field_with("layers", |w| {
        w.write_array(|arr| {
            for l in &opt.layers {
                arr.push_object(|lo| {
                    lo.field_str("rid", &l.rid);
                    lo.field_bool("active", l.active);
                    lo.field_u32("max_bitrate_bps", l.max_bitrate_bps);
                });
            }
        });
    });
    o.field_u32("degradation_preference", opt.degradation_preference);
    o.field_u32("track_id", opt.track_id);
}

fn write_remote_mute(o: &mut mini_json::JsonObject<'_>, m: &RemoteMute) {
    o.field_u32("track_id", m.track_id);
    o.field_u32("reason", m.reason.to_u32());
}

fn write_inbound_tracks(o: &mut mini_json::JsonObject<'_>, it: &InboundTracks) {
    o.field_bool("is_snapshot", it.is_snapshot);
    o.field_with("tracks", |w| {
        w.write_array(|arr| {
            for t in &it.tracks {
                arr.push_object(|to| {
                    to.field_u32("receiver_id", t.receiver_id);
                    to.field_u32("participant_id", t.participant_id);
                    to.field_u32("track_id", t.track_id);
                    to.field_bool("paused", t.paused);
                    to.field_u32("ssrc", t.ssrc);
                    to.field_u32("rtx_ssrc", t.rtx_ssrc);
                });
            }
        });
    });
    o.field_u32_array("removed_receiver_ids", &it.removed_receiver_ids);
}

pub(super) fn write_session_update_fields(o: &mut mini_json::JsonObject<'_>, d: &SessionUpdate) {
    o.field_opt("grants", d.grants.as_ref(), |w, g| {
        w.write_object(|go| write_grants(go, g));
    });
    o.field_opt("publish_options", d.publish_options.as_ref(), |w, l| {
        w.write_array(|arr| {
            for opt in &l.publish_options {
                arr.push_object(|oo| write_publish_option(oo, opt));
            }
        });
    });
    o.field_with("remote_mutes", |w| {
        w.write_array(|arr| {
            for m in &d.remote_mutes {
                arr.push_object(|mo| write_remote_mute(mo, m));
            }
        });
    });
    o.field_opt("inbound_tracks", d.inbound_tracks.as_ref(), |w, it| {
        w.write_object(|io| write_inbound_tracks(io, it));
    });
    // Never expose raw resume_token bytes in event JSON.
    o.field_bool("has_resume_token", !d.resume_token.is_empty());
    o.field_u32("resume_ttl_seconds", d.resume_ttl_seconds);
}

fn write_track(o: &mut mini_json::JsonObject<'_>, t: &Track) {
    o.field_u32("track_id", t.track_id);
    o.field_str("track_type", track_type_str(t.track_type));
    o.field_bool("muted", t.muted);
    o.field_bool("paused", t.paused);
    o.field_with("encodings", |w| {
        w.write_array(|arr| {
            for e in &t.encodings {
                arr.push_object(|eo| {
                    eo.field_str("codec", codec_id_str(e.codec));
                    eo.field_u32("payload_type", e.payload_type);
                    eo.field_u32("rtx_payload_type", e.rtx_payload_type);
                    eo.field_u32("red_payload_type", e.red_payload_type);
                    eo.field_u32("clock_rate", e.clock_rate);
                    eo.field_u32("channels", e.channels);
                    eo.field_bool("dtx", e.dtx);
                    eo.field_str("fmtp", &e.fmtp);
                });
            }
        });
    });
    o.field_with("layers", |w| {
        w.write_array(|arr| {
            for l in &t.layers {
                arr.push_object(|lo| {
                    lo.field_u32("ssrc", l.ssrc);
                    lo.field_u32("rtx_ssrc", l.rtx_ssrc);
                    lo.field_str("rid", &l.rid);
                    lo.field_u32("width", l.width);
                    lo.field_u32("height", l.height);
                    lo.field_u32("fps", l.fps);
                    lo.field_u32("max_bitrate_bps", l.max_bitrate_bps);
                    lo.field_bool("inactive", l.inactive);
                });
            }
        });
    });
}

pub(super) fn write_participant(o: &mut mini_json::JsonObject<'_>, p: &ParticipantView) {
    o.field_u32("participant_id", p.participant_id);
    o.field_bool("backstage", p.backstage);
    o.field_str("user_id", &p.user_id);
    o.field_str("session_id", &p.session_id);
    o.field_opt("tracks", p.tracks.as_ref(), |w, tl| {
        w.write_array(|arr| {
            for t in tl {
                arr.push_object(|to| write_track(to, t));
            }
        });
    });
    o.field_opt("metadata", p.metadata.as_ref(), |w, m| {
        let custom_b64 = base64_encode(&m.custom);
        w.write_object(|mo| {
            mo.field_str("name", &m.name);
            mo.field_str("image", &m.image);
            mo.field_str_array("roles", &m.roles);
            mo.field_str("custom_b64", &custom_b64);
            mo.field_u32("joined_at_offset_seconds", m.joined_at_offset_seconds);
        });
    });
}

pub(super) fn snapshot_to_json(s: &CallSnapshot, media_capable: bool) -> String {
    JsonWriter::object_string(|o| {
        o.field_u32("epoch", s.epoch);
        o.field_u32("version", s.version);
        o.field_bool("truncated", s.truncated);
        o.field_u32("total", s.total);
        o.field_u32("anonymous", s.anonymous);
        o.field_u32_array("pins", &s.pins);
        o.field_bool("media_capable", media_capable);
        o.field_with("participants", |w| {
            w.write_array(|arr| {
                for p in &s.participants {
                    arr.push_object(|po| write_participant(po, p));
                }
            });
        });
    })
}

pub(super) fn reject_unknown_keys(
    obj: &JsonObj,
    allowed: &[&str],
    ctx: &str,
) -> anyhow::Result<()> {
    for key in obj.keys() {
        if !allowed.contains(&key) {
            anyhow::bail!("unknown field '{key}' in {ctx}");
        }
    }
    Ok(())
}

pub(super) fn strict_u32(obj: &JsonObj, key: &str) -> anyhow::Result<u32> {
    let Some(v) = obj.get(key) else {
        return Ok(0);
    };
    let Some(n) = v.as_u64() else {
        anyhow::bail!("field '{key}' must be a non-negative integer");
    };
    u32::try_from(n).map_err(|_| anyhow::anyhow!("field '{key}' overflows u32: {n}"))
}

pub(super) fn strict_bool(obj: &JsonObj, key: &str) -> anyhow::Result<bool> {
    let Some(v) = obj.get(key) else {
        return Ok(false);
    };
    v.as_bool()
        .ok_or_else(|| anyhow::anyhow!("field '{key}' must be a boolean"))
}

pub(super) fn strict_str(obj: &JsonObj, key: &str) -> anyhow::Result<String> {
    let Some(v) = obj.get(key) else {
        return Ok(String::new());
    };
    v.as_str()
        .map(String::from)
        .ok_or_else(|| anyhow::anyhow!("field '{key}' must be a string"))
}

pub(super) fn strict_array<'a>(
    obj: &'a JsonObj,
    key: &str,
) -> anyhow::Result<Option<&'a [JsonVal]>> {
    let Some(v) = obj.get(key) else {
        return Ok(None);
    };
    v.as_array()
        .map(Some)
        .ok_or_else(|| anyhow::anyhow!("field '{key}' must be an array"))
}

pub(super) fn parse_tracks_json(tracks_json: &str) -> anyhow::Result<Vec<Track>> {
    const TRACK_KEYS: &[&str] = &[
        "track_id",
        "track_type",
        "muted",
        "paused",
        "encodings",
        "layers",
    ];
    const ENC_KEYS: &[&str] = &[
        "codec",
        "payload_type",
        "rtx_payload_type",
        "red_payload_type",
        "clock_rate",
        "channels",
        "dtx",
        "fmtp",
    ];
    const LAYER_KEYS: &[&str] = &[
        "ssrc",
        "rtx_ssrc",
        "rid",
        "width",
        "height",
        "fps",
        "max_bitrate_bps",
        "inactive",
    ];

    let val = mini_json::parse_value(tracks_json)?;
    let arr = val
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("tracks JSON must be an array"))?;
    let mut tracks = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("track entry must be an object"))?;
        reject_unknown_keys(obj, TRACK_KEYS, "track")?;
        let mut encodings = Vec::new();
        if let Some(es) = strict_array(obj, "encodings")? {
            for e in es {
                let eo = e
                    .as_object()
                    .ok_or_else(|| anyhow::anyhow!("encoding entry must be an object"))?;
                reject_unknown_keys(eo, ENC_KEYS, "encoding")?;
                encodings.push(Encoding {
                    codec: parse_codec_id(eo.get("codec"))?,
                    payload_type: strict_u32(eo, "payload_type")?,
                    rtx_payload_type: strict_u32(eo, "rtx_payload_type")?,
                    red_payload_type: strict_u32(eo, "red_payload_type")?,
                    clock_rate: strict_u32(eo, "clock_rate")?,
                    channels: strict_u32(eo, "channels")?,
                    dtx: strict_bool(eo, "dtx")?,
                    fmtp: strict_str(eo, "fmtp")?,
                });
            }
        }
        let mut layers = Vec::new();
        if let Some(ls) = strict_array(obj, "layers")? {
            for l in ls {
                let lo = l
                    .as_object()
                    .ok_or_else(|| anyhow::anyhow!("layer entry must be an object"))?;
                reject_unknown_keys(lo, LAYER_KEYS, "layer")?;
                layers.push(Layer {
                    ssrc: strict_u32(lo, "ssrc")?,
                    rtx_ssrc: strict_u32(lo, "rtx_ssrc")?,
                    rid: strict_str(lo, "rid")?,
                    width: strict_u32(lo, "width")?,
                    height: strict_u32(lo, "height")?,
                    fps: strict_u32(lo, "fps")?,
                    max_bitrate_bps: strict_u32(lo, "max_bitrate_bps")?,
                    inactive: strict_bool(lo, "inactive")?,
                });
            }
        }
        tracks.push(Track {
            track_id: strict_u32(obj, "track_id")?,
            track_type: parse_track_type(obj.get("track_type"))?,
            muted: strict_bool(obj, "muted")?,
            paused: strict_bool(obj, "paused")?,
            encodings,
            layers,
        });
    }
    Ok(tracks)
}

pub(super) fn parse_subscriptions_json(subs_json: &str) -> anyhow::Result<Vec<TrackSubscription>> {
    const SUB_KEYS: &[&str] = &[
        "participant_id",
        "track_id",
        "rid",
        "width",
        "height",
        "max_fps",
        "session_id",
        "track_type",
    ];
    let val = mini_json::parse_value(subs_json)?;
    let arr = val
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("subscriptions JSON must be an array"))?;
    let mut subs = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("subscription entry must be an object"))?;
        reject_unknown_keys(obj, SUB_KEYS, "subscription")?;
        subs.push(TrackSubscription {
            participant_id: strict_u32(obj, "participant_id")?,
            track_id: strict_u32(obj, "track_id")?,
            rid: strict_str(obj, "rid")?,
            width: strict_u32(obj, "width")?,
            height: strict_u32(obj, "height")?,
            max_fps: strict_u32(obj, "max_fps")?,
            session_id: strict_str(obj, "session_id")?,
            track_type: parse_track_type(obj.get("track_type"))?,
        });
    }
    Ok(subs)
}
