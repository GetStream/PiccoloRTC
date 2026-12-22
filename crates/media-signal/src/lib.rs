//! Signal v2 (`stream.video.sfu.signal.v2`) call signaling protocol.
//!
//! Channel contract:
//! - One reliable, ordered channel (`ReliableReader` / `ReliableWriter`) for all
//!   call state and control messages: `Attach`, `Attached`, `CallState`, `Publish`,
//!   `Subscribe`, `SessionUpdate`, `Migrate`, and `Close`.
//! - One optional unreliable, drop-oldest channel (`FLOW_EPHEMERAL`, QUIC flow 3)
//!   for ephemeral ticks where newer frames supersede older ones (such as
//!   `LiveState`), falling back to the reliable channel on TCP/WSS.
//!
//! Packet framing, RTCP, and `QST1` stats (`FLOW_STATS`) stay in the transport
//! layer (`QuicMediaConn` / `media-protocol`). The core crate builds `#![no_std]`
//! with `alloc` (`--no-default-features`).

#![no_std]
extern crate alloc;
#[cfg(any(test, feature = "transport"))]
extern crate std;

use alloc::string::String;

#[cfg(feature = "transport")]
pub mod client;
pub mod engine;
pub mod fsm;
pub mod policy;
pub mod proto;
pub mod state;
#[cfg(feature = "transport")]
pub mod transport;
pub mod wire;

pub use engine::{
    EngineCommand, EngineConfig, EngineEvent, InboundDatagram, LinkRole, SignalEngine,
    TransportKind, TransportMode,
};
pub use fsm::{
    is_valid_migrate_url, parse_connector_target, valid_client_transition, ClientState,
    ParsedTarget,
};
pub use media_protocol::framing::{AudioHealthStats, TrackRxStats};
pub use policy::{
    same_host, validate_publish_tracks, validate_subscriptions, AttachedInfo, SubscriptionTracker,
};
pub use proto::{
    validate_custom_event, Attach, AttachMode, Attached, CallGrants, CallState, ClientDetails,
    Close, CloseCode, CodecId, CustomEvent, Encoding, GoAwayReason, InboundTrack, InboundTracks,
    Join, Layer, LiveState, Migrate, Participant, ParticipantCount, ParticipantMetadata, PinList,
    ProtoError, Publish, PublishOption, PublishOptionList, RemoteMute, Resume, SessionUpdate,
    SfuEvent, SfuRequest, Subscribe, Track, TrackList, TrackSubscription, TrackType,
    TrackUnpublishReason, MAX_CUSTOM_EVENT_DATA, MAX_CUSTOM_EVENT_NAME,
    MAX_UNRELIABLE_CUSTOM_EVENT_DATA,
};
pub use state::{
    validate_attached, ApplyOutcome, ApplyResult, CallSnapshot, CallStateStore, ParticipantView,
    ResolvedMediaRoute, StateDelta, TrackRoute, MAX_PENDING_BYTES, MAX_PENDING_CHUNKS,
    MAX_TRACKED_PARTICIPANTS,
};
pub use wire::{
    decode_flow, decode_uvarint, encode_flow_into, encode_uvarint, write_varint_frame_into,
    VarintFrameReader, MAX_READER_BUF,
};

#[cfg(feature = "transport")]
pub use client::{Client, ClientConfig, Listener, TokenProvider};
#[cfg(feature = "transport")]
pub use transport::{
    dial_quic, dial_tcp, dial_ws, BoxFuture, Connector, DefaultConnector, EphemeralReceiver,
    EphemeralSender, MediaSink, QuicMediaConn, ReliableLink, ReliableReader, ReliableWriter,
    TunnelMediaConn,
};

/// ALPN identifying Signal v2 on QUIC and TLS/TCP connections.
pub const ALPN: &[u8] = b"stream-sfu-v2";
/// Default binary WebSocket fallback path.
pub const WS_PATH: &str = "/signal/v2";
/// Maximum serialized `SfuRequest` or `SfuEvent` frame size in bytes.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024;
/// Default `CallState` snapshot/delta chunk cap in bytes.
pub const MAX_CHUNK_BYTES: usize = 4 * 1024;
/// Maximum `participant_id` encodable in `LiveState.participant_states` (24 bits).
pub const MAX_PARTICIPANT_ID: u32 = (1 << 24) - 1;
/// Maximum media payload size (excluding the 1-byte flow ID) tunneled over TCP or WSS.
pub const MAX_TUNNEL_MEDIA_FRAME: usize = 1400;

/// QUIC datagram flow IDs.
pub const FLOW_RTP: u64 = 0;
pub const FLOW_RTCP: u64 = 1;
pub const FLOW_STATS: u64 = media_protocol::FLOW_STATS;
pub const FLOW_EPHEMERAL: u64 = 3;

/// Errors returned by Signal v2 framing, codec, and transport operations.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SignalError {
    #[error("signalv2: invalid request: {0}")]
    Invalid(&'static str),
    #[error("signalv2: proto decode error: {0}")]
    Proto(#[from] ProtoError),
    #[error("signalv2: wire error: {0}")]
    Wire(#[from] media_protocol::WireError),
    #[error("signalv2: invalid frame length {0}")]
    InvalidFrameLength(usize),
    #[error("signalv2: invalid varint")]
    InvalidVarint,
    #[error("signalv2: unexpected eof")]
    Eof,
    #[error("signalv2: unauthorized")]
    Unauthorized,
    #[error("signalv2: unavailable: {0}")]
    Unavailable(String),
    #[error("signalv2: closed with {0:?}")]
    Closed(CloseCode),
    #[error("signalv2: client closed")]
    ClientClosed,
    #[error("signalv2: transport error: {0}")]
    Transport(String),
    #[error("signalv2: tls error: {0}")]
    Tls(String),
    #[error("signalv2: timeout")]
    Timeout,
}

/// Reconnect policy derived solely from `CloseCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseAction {
    Terminal,
    RetryBackoff,
    RefreshToken,
}

/// Derive client reconnect behavior solely from `code`.
/// Unknown future codes default to `CloseAction::Terminal`.
pub fn action_for_close_code(code: CloseCode) -> CloseAction {
    match code {
        CloseCode::Drain | CloseCode::CallFull | CloseCode::Unavailable => {
            CloseAction::RetryBackoff
        }
        CloseCode::ResumeExpired | CloseCode::Unauthorized => CloseAction::RefreshToken,
        _ => CloseAction::Terminal,
    }
}

/// Pack one active participant into `LiveState.participant_states`.
/// Layout: `(participant_id << 8) | (conn_quality_2b << 6) | (is_speaking << 5) | audio_level_5b`.
#[inline]
pub fn pack_participant_state(
    participant_id: u32,
    conn_quality: u8,
    is_speaking: bool,
    audio_level: u8,
) -> u32 {
    let q = (conn_quality & 0x03) as u32;
    let s = u32::from(is_speaking);
    let lvl = (audio_level & 0x1f) as u32;
    ((participant_id & MAX_PARTICIPANT_ID) << 8) | (q << 6) | (s << 5) | lvl
}

/// Unpack one `LiveState.participant_states` entry into
/// `(participant_id, conn_quality, is_speaking, audio_level)`.
#[inline]
pub fn unpack_participant_state(entry: u32) -> (u32, u8, bool, u8) {
    (
        entry >> 8,
        ((entry >> 6) & 0x03) as u8,
        ((entry >> 5) & 1) != 0,
        (entry & 0x1f) as u8,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_unpack_participant_state_roundtrip() {
        let p = pack_participant_state(12_345, 3, true, 27);
        assert_eq!(unpack_participant_state(p), (12_345, 3, true, 27));
        let max = pack_participant_state(MAX_PARTICIPANT_ID, 2, false, 31);
        assert_eq!(
            unpack_participant_state(max),
            (MAX_PARTICIPANT_ID, 2, false, 31)
        );
        let masked = pack_participant_state(MAX_PARTICIPANT_ID + 5, 7, true, 99);
        assert_eq!(unpack_participant_state(masked), (4, 3, true, 3));
    }

    #[test]
    fn flow_ids_match_spec() {
        assert_eq!(FLOW_RTP, 0);
        assert_eq!(FLOW_RTCP, 1);
        assert_eq!(FLOW_STATS, 2);
        assert_eq!(FLOW_EPHEMERAL, 3);
        assert_eq!(ALPN, b"stream-sfu-v2");
        assert_eq!(WS_PATH, "/signal/v2");
    }
}
