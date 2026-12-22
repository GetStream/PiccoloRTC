//! Media control messages (kind 1 JSON). Field names follow WIRE.md §6.

use std::prelude::rust_2021::*;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Envelope {
    pub v: u32,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default)]
    pub body: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct Capabilities {
    #[serde(default)]
    pub codecs: Vec<String>,
    #[serde(default)]
    pub dred_profiles: Vec<String>,
    #[serde(default)]
    pub e2ee_profiles: Vec<String>,
    /// Opt-in RTCP feedback (WIRE.md §7), e.g. `"nack"`; omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rtcp_fb: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TrackInfo {
    pub track_id: u32,
    pub participant_id: String,
    pub device_id: String,
    pub source_epoch: u32,
    pub ssrc: u32,
    pub payload_type: u8,
    pub codec: String,
    #[serde(default)]
    pub dred_profile: Option<String>,
}

/// Negotiated RFC 8285 extension mapping. `mutable` extensions are hop-local and not
/// covered by SFrame metadata.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RtpExtensionMap {
    pub id: u8,
    pub uri: String,
    pub mutable: bool,
}

/// QUIC DATAGRAM flow identifiers for this attachment (QUIC only).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Flows {
    pub rtp: u64,
    pub rtcp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QualityReport {
    pub interval_ms: u32,
    pub received_ms: u32,
    pub late: u32,
    pub duplicate: u32,
    pub dred_ms: u32,
    pub plc_ms: u32,
    pub jitter_target_ms: u32,
    pub jitter_current_ms: u32,
    pub underruns: u32,
}

/// Typed media control messages.
#[derive(Debug, Clone, PartialEq)]
pub enum Control {
    Hello {
        media_session_id: String,
        grant: String,
        attempt_id: String,
        endpoint_generation: u64,
        transport: String,
        capabilities: Capabilities,
        publish: bool,
    },
    Prepared {
        attachment_id: String,
        max_audio_message: u32,
        liveness_interval_ms: u32,
        flows: Option<Flows>,
    },
    Activate {
        attachment_id: String,
        attachment_generation: u64,
    },
    Ready {
        attachment_id: String,
        attachment_generation: u64,
        source_epoch: u32,
        track: Option<TrackInfo>,
        max_audio_message: u32,
        liveness_interval_ms: u32,
    },
    TrackConfig(TrackConfig),
    TrackConfigAck {
        track_id: u32,
        source_epoch: u32,
    },
    PublicationReady {
        track_id: u32,
        source_epoch: u32,
    },
    Ping {
        nonce: String,
    },
    Pong {
        nonce: String,
    },
    SetTarget {
        max_bitrate_bps: u32,
        dred: bool,
    },
    QualityReport(QualityReport),
    AuthExpiring {
        expires_at: String,
    },
    Replaced {
        attachment_generation: u64,
    },
    Error {
        code: String,
        message: String,
        retryable: bool,
    },
    Close {
        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TrackConfig {
    pub state: String,
    pub track_id: u32,
    pub source_epoch: u32,
    pub ssrc: u32,
    pub payload_type: u8,
    #[serde(default)]
    pub rtp_extensions: Vec<RtpExtensionMap>,
    pub rtcp_cname: String,
    pub participant_id: String,
    pub device_id: String,
    pub codec: String,
    pub sample_rate: u32,
    pub channels: u32,
    pub frame_ms: u32,
    pub dtx: bool,
    #[serde(default)]
    pub dred_profile: Option<String>,
    pub e2ee_profile: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported version {0}")]
    Version(u32),
    #[error("unsupported message {0}")]
    Unsupported(String),
    #[error("invalid field {0}")]
    Field(&'static str),
}

fn u64_str(v: &Value, k: &'static str) -> Result<u64, ControlError> {
    v.get(k)
        .and_then(Value::as_str)
        .and_then(|s| s.parse().ok())
        .ok_or(ControlError::Field(k))
}
fn s(v: &Value, k: &'static str) -> Result<String, ControlError> {
    v.get(k)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ControlError::Field(k))
}
fn u32f(v: &Value, k: &'static str) -> Result<u32, ControlError> {
    v.get(k)
        .and_then(Value::as_u64)
        .and_then(|x| u32::try_from(x).ok())
        .ok_or(ControlError::Field(k))
}
fn b(v: &Value, k: &'static str) -> Result<bool, ControlError> {
    v.get(k)
        .and_then(Value::as_bool)
        .ok_or(ControlError::Field(k))
}

impl Control {
    pub fn type_name(&self) -> &'static str {
        match self {
            Control::Hello { .. } => "MEDIA_HELLO",
            Control::Prepared { .. } => "MEDIA_PREPARED",
            Control::Activate { .. } => "MEDIA_ACTIVATE",
            Control::Ready { .. } => "MEDIA_READY",
            Control::TrackConfig(_) => "TRACK_CONFIG",
            Control::TrackConfigAck { .. } => "TRACK_CONFIG_ACK",
            Control::PublicationReady { .. } => "PUBLICATION_READY",
            Control::Ping { .. } => "PING",
            Control::Pong { .. } => "PONG",
            Control::SetTarget { .. } => "SET_TARGET",
            Control::QualityReport(_) => "QUALITY_REPORT",
            Control::AuthExpiring { .. } => "AUTH_EXPIRING",
            Control::Replaced { .. } => "REPLACED",
            Control::Error { .. } => "ERROR",
            Control::Close { .. } => "CLOSE",
        }
    }

    pub fn to_envelope(&self, request_id: Option<String>) -> Envelope {
        use serde_json::json;
        let body = match self {
            Control::Hello {
                media_session_id,
                grant,
                attempt_id,
                endpoint_generation,
                transport,
                capabilities,
                publish,
            } => json!({
                "media_session_id": media_session_id, "grant": grant, "attempt_id": attempt_id,
                "endpoint_generation": endpoint_generation.to_string(), "transport": transport,
                "capabilities": capabilities, "publish": publish }),
            Control::Prepared {
                attachment_id,
                max_audio_message,
                liveness_interval_ms,
                flows,
            } => {
                let mut v = json!({
                    "attachment_id": attachment_id, "max_audio_message": max_audio_message, "liveness_interval_ms": liveness_interval_ms });
                if let Some(f) = flows {
                    v["flows"] = json!(f);
                }
                v
            }
            Control::Activate {
                attachment_id,
                attachment_generation,
            } => json!({
                "attachment_id": attachment_id, "attachment_generation": attachment_generation.to_string() }),
            Control::Ready {
                attachment_id,
                attachment_generation,
                source_epoch,
                track,
                max_audio_message,
                liveness_interval_ms,
            } => json!({
                "attachment_id": attachment_id, "attachment_generation": attachment_generation.to_string(),
                "source_epoch": source_epoch, "track": track, "max_audio_message": max_audio_message,
                "liveness_interval_ms": liveness_interval_ms }),
            Control::TrackConfig(tc) => serde_json::to_value(tc).expect("serializable"),
            Control::TrackConfigAck {
                track_id,
                source_epoch,
            }
            | Control::PublicationReady {
                track_id,
                source_epoch,
            } => json!({"track_id": track_id, "source_epoch": source_epoch}),
            Control::Ping { nonce } | Control::Pong { nonce } => json!({"nonce": nonce}),
            Control::SetTarget {
                max_bitrate_bps,
                dred,
            } => json!({"max_bitrate_bps": max_bitrate_bps, "dred": dred}),
            Control::QualityReport(q) => serde_json::to_value(q).expect("serializable"),
            Control::AuthExpiring { expires_at } => json!({"expires_at": expires_at}),
            Control::Replaced {
                attachment_generation,
            } => json!({"attachment_generation": attachment_generation.to_string()}),
            Control::Error {
                code,
                message,
                retryable,
            } => json!({"code": code, "message": message, "retryable": retryable}),
            Control::Close { reason } => json!({"reason": reason}),
        };
        Envelope {
            v: 1,
            kind: self.type_name().to_owned(),
            request_id,
            body,
        }
    }

    pub fn to_json(&self, request_id: Option<String>) -> Vec<u8> {
        serde_json::to_vec(&self.to_envelope(request_id)).expect("serializable")
    }

    pub fn from_json(bytes: &[u8]) -> Result<(Self, Option<String>), ControlError> {
        let env: Envelope = serde_json::from_slice(bytes)?;
        Self::from_envelope(env)
    }

    pub fn from_envelope(env: Envelope) -> Result<(Self, Option<String>), ControlError> {
        if env.v != 1 {
            return Err(ControlError::Version(env.v));
        }
        let v = &env.body;
        let c = match env.kind.as_str() {
            "MEDIA_HELLO" => Control::Hello {
                media_session_id: s(v, "media_session_id")?,
                grant: s(v, "grant")?,
                attempt_id: s(v, "attempt_id")?,
                endpoint_generation: u64_str(v, "endpoint_generation")?,
                transport: s(v, "transport")?,
                capabilities: serde_json::from_value(
                    v.get("capabilities").cloned().unwrap_or_default(),
                )
                .map_err(|_| ControlError::Field("capabilities"))?,
                publish: b(v, "publish")?,
            },
            "MEDIA_PREPARED" => Control::Prepared {
                attachment_id: s(v, "attachment_id")?,
                max_audio_message: u32f(v, "max_audio_message")?,
                liveness_interval_ms: u32f(v, "liveness_interval_ms")?,
                flows: match v.get("flows") {
                    None | Some(Value::Null) => None,
                    Some(f) => Some(
                        serde_json::from_value(f.clone())
                            .map_err(|_| ControlError::Field("flows"))?,
                    ),
                },
            },
            "MEDIA_ACTIVATE" => Control::Activate {
                attachment_id: s(v, "attachment_id")?,
                attachment_generation: u64_str(v, "attachment_generation")?,
            },
            "MEDIA_READY" => Control::Ready {
                attachment_id: s(v, "attachment_id")?,
                attachment_generation: u64_str(v, "attachment_generation")?,
                source_epoch: u32f(v, "source_epoch")?,
                track: match v.get("track") {
                    None | Some(Value::Null) => None,
                    Some(t) => Some(
                        serde_json::from_value(t.clone())
                            .map_err(|_| ControlError::Field("track"))?,
                    ),
                },
                max_audio_message: u32f(v, "max_audio_message")?,
                liveness_interval_ms: u32f(v, "liveness_interval_ms")?,
            },
            "TRACK_CONFIG" => Control::TrackConfig(serde_json::from_value(v.clone())?),
            "TRACK_CONFIG_ACK" => Control::TrackConfigAck {
                track_id: u32f(v, "track_id")?,
                source_epoch: u32f(v, "source_epoch")?,
            },
            "PUBLICATION_READY" => Control::PublicationReady {
                track_id: u32f(v, "track_id")?,
                source_epoch: u32f(v, "source_epoch")?,
            },
            "PING" => Control::Ping {
                nonce: s(v, "nonce")?,
            },
            "PONG" => Control::Pong {
                nonce: s(v, "nonce")?,
            },
            "SET_TARGET" => Control::SetTarget {
                max_bitrate_bps: u32f(v, "max_bitrate_bps")?,
                dred: b(v, "dred")?,
            },
            "QUALITY_REPORT" => Control::QualityReport(serde_json::from_value(v.clone())?),
            "AUTH_EXPIRING" => Control::AuthExpiring {
                expires_at: s(v, "expires_at")?,
            },
            "REPLACED" => Control::Replaced {
                attachment_generation: u64_str(v, "attachment_generation")?,
            },
            "ERROR" => Control::Error {
                code: s(v, "code")?,
                message: s(v, "message").unwrap_or_default(),
                retryable: b(v, "retryable").unwrap_or(false),
            },
            "CLOSE" => Control::Close {
                reason: s(v, "reason").unwrap_or_default(),
            },
            other => return Err(ControlError::Unsupported(other.to_owned())),
        };
        Ok((c, env.request_id))
    }
}
