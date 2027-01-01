//! Signal v2 (`stream.video.sfu.signal.v2`) call signaling protocol.
//!
//! Channel contract:
//! - One reliable, ordered channel (`ReliableReader` / `ReliableWriter`) for all
//!   call state and control messages: `Attach`, `Attached`, `CallState`, `Publish`,
//!   `Subscribe`, `SessionUpdate`, `Migrate`, and `Close`.
//! - One optional unreliable, drop-oldest channel (`FLOW_EPHEMERAL`, QUIC flow 3)
//!   for ephemeral messages where newer frames supersede older ones (unreliable
//!   `CustomEvent`), falling back to the reliable channel on TCP/WSS.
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
pub mod connectivity;
pub mod engine;
pub mod fsm;
#[cfg(feature = "json")]
pub mod json;
pub mod policy;
pub mod proto;
pub mod state;
#[cfg(feature = "transport")]
pub mod transport;
pub mod wire;

pub use connectivity::{NetworkMonitor, PathChange};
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
    decode_custom_event, encode_custom_event_into, encode_custom_event_payload_into,
    validate_custom_event, Attach, AttachMode, Attached, CallGrants, CallState, ClientDetails,
    Close, CloseCode, CodecId, CustomEvent, Encoding, GoAwayReason, InboundTrack, InboundTracks,
    Join, Layer, Migrate, Participant, ParticipantCount, ParticipantMetadata, PinList, ProtoError,
    Publish, PublishOption, PublishOptionList, RemoteMute, Resume, SessionUpdate, SfuEvent,
    SfuRequest, Subscribe, Track, TrackList, TrackSubscription, TrackType, TrackUnpublishReason,
    WireFragmentAssembler, FRAGMENT_FLAG_MORE, FRAGMENT_HEADER_BYTES, FRAME_ATTACH, FRAME_ATTACHED,
    FRAME_CALL_STATE, FRAME_CLIENT_CLOSE, FRAME_CLIENT_EVENT, FRAME_EPHEMERAL, FRAME_FRAGMENT,
    FRAME_MIGRATE, FRAME_PUBLISH, FRAME_RTCP, FRAME_RTP, FRAME_SERVER_CLOSE, FRAME_SERVER_EVENT,
    FRAME_SESSION_UPDATE, FRAME_STATS, FRAME_SUBSCRIBE, MAX_CUSTOM_EVENT_DATA,
    MAX_CUSTOM_EVENT_NAME, MAX_CUSTOM_EVENT_SINGLE_DATA, MAX_INCOMING_UNI_STREAMS,
    MAX_INFLIGHT_FRAGMENTS, MAX_INFLIGHT_FRAGMENT_BYTES, MAX_TUNNEL_FRAGMENT_PAYLOAD,
    MAX_UNI_STREAM_MESSAGE_BYTES, MAX_UNRELIABLE_CUSTOM_EVENT_DATA, MAX_WIRE_FRAGMENTS,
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
/// Maximum media payload size (excluding the 1-byte flow ID) tunneled over TCP or WSS.
pub const MAX_TUNNEL_MEDIA_FRAME: usize = 1400;

/// QUIC datagram flow IDs.
pub const FLOW_RTP: u64 = 0;
pub const FLOW_RTCP: u64 = 1;
pub const FLOW_STATS: u64 = media_protocol::FLOW_STATS;
pub const FLOW_EPHEMERAL: u64 = 3;

/// Errors returned by Signal v2 framing, codec, and transport operations.
#[derive(Debug, PartialEq, Eq)]
pub enum SignalError {
    Invalid(&'static str),
    Proto(ProtoError),
    Wire(media_protocol::WireError),
    InvalidFrameLength(usize),
    InvalidVarint,
    Eof,
    Unauthorized,
    Unavailable(String),
    Closed(CloseCode),
    ClientClosed,
    Transport(String),
    Tls(String),
    Timeout,
}

impl core::fmt::Display for SignalError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Invalid(msg) => write!(f, "invalid request: {msg}"),
            Self::Proto(e) => write!(f, "proto decode error: {e}"),
            Self::Wire(e) => write!(f, "wire error: {e}"),
            Self::InvalidFrameLength(n) => write!(f, "invalid frame length {n}"),
            Self::InvalidVarint => f.write_str("invalid varint"),
            Self::Eof => f.write_str("unexpected eof"),
            Self::Unauthorized => f.write_str("unauthorized"),
            Self::Unavailable(msg) => write!(f, "unavailable: {msg}"),
            Self::Closed(_) => f.write_str("closed"),
            Self::ClientClosed => f.write_str("client closed"),
            Self::Transport(msg) => write!(f, "transport error: {msg}"),
            Self::Tls(msg) => write!(f, "tls error: {msg}"),
            Self::Timeout => f.write_str("timeout"),
        }
    }
}

impl core::error::Error for SignalError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Proto(e) => Some(e),
            Self::Wire(e) => Some(e),
            _ => None,
        }
    }
}

impl From<ProtoError> for SignalError {
    fn from(e: ProtoError) -> Self {
        Self::Proto(e)
    }
}

impl From<media_protocol::WireError> for SignalError {
    fn from(e: media_protocol::WireError) -> Self {
        Self::Wire(e)
    }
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

#[cfg(test)]
mod tests {
    use super::*;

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
