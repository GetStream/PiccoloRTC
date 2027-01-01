//! Sans-IO `#![no_std]` Signal v2 client state machine engine.
//!
//! Single authoritative protocol engine for non-Tokio hosts (iOS / C FFI / WASM).
//! Shares [`crate::policy::SubscriptionTracker`], [`crate::policy::validate_publish_tracks`],
//! [`crate::policy::validate_subscriptions`], [`crate::state::CallStateStore`], and
//! [`crate::wire::VarintFrameReader`] with the async Tokio [`crate::client::Client`].
//!
//! All state transitions are driven synchronously by caller-supplied monotonic `now_ms`
//! timestamps; side effects are returned via [`EngineCommand`] and [`EngineEvent`] queues.

use alloc::collections::VecDeque;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;

use media_protocol::framing::{
    decode_stats_report, encode_stats_report, AudioHealthStats, TrackRxStats,
};

use crate::connectivity::{
    jitter_backoff_ms, FlapGuard, NetworkMonitor, PathChange, LINK_GRACE_MS, OFFLINE_PROBE_MS,
    REDIAL_DEBOUNCE_MS,
};
use crate::fsm::{
    is_valid_migrate_url, parse_connector_target, valid_client_transition, ClientState,
};
use crate::policy::{
    same_host, validate_publish_tracks, validate_subscriptions, AttachedInfo, SubscriptionTracker,
};
use crate::proto::{
    decode_custom_event, encode_custom_event_into, encode_custom_event_payload_into,
    encode_fragment_into, validate_custom_event, AttachMode, Attached, CallState, Close, CloseCode,
    CodecId, CustomEvent, InboundTrack, Join, Resume, SessionUpdate, SfuEvent, SfuRequest, Track,
    TrackSubscription, WireFragmentAssembler, FRAME_CLIENT_EVENT, FRAME_FRAGMENT,
    FRAME_SERVER_EVENT, MAX_CUSTOM_EVENT_SINGLE_DATA, MAX_TUNNEL_FRAGMENT_PAYLOAD,
    MAX_UNI_STREAM_MESSAGE_BYTES,
};
use crate::state::{
    estimate_call_state_bytes, validate_attached, ApplyOutcome, CallSnapshot, CallStateStore,
    ResolvedMediaRoute, RouteSnapshot, StateDelta, TrackRoute, MAX_PENDING_BYTES,
    MAX_PENDING_CHUNKS,
};
use crate::wire::{
    decode_flow, encode_flow_into, encode_uvarint, uvarint_len, write_varint_frame_into,
    VarintFrameReader,
};
use crate::{
    action_for_close_code, CloseAction, SignalError, FLOW_EPHEMERAL, FLOW_RTCP, FLOW_RTP,
    FLOW_STATS, MAX_MESSAGE_BYTES, MAX_TUNNEL_MEDIA_FRAME, WS_PATH,
};

const DEFAULT_ATTACH_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_TOKEN_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_MIGRATE_DEADLINE_MS: u64 = 10_000;
const MAX_MIGRATE_DEADLINE_MS: u64 = 30_000;
const MIGRATE_RETRY_BASE_MS: u64 = 150;
const MIGRATE_RETRY_MAX_MS: u64 = 1_200;
const DEFAULT_RECONNECT_BACKOFF_MS: u64 = 100;
const DEFAULT_MAX_BACKOFF_MS: u64 = 5_000;
const MAX_QUEUED_EVENTS: usize = 1024;
const MAX_QUEUED_COMMANDS: usize = 1024;
const MAX_INBOUND_TUNNELED: usize = 256;
const MAX_HANDOVER_OVERLAP_MS: u64 = 500;
const MIN_HANDOVER_OVERLAP_MS: u64 = 40;
const HANDOVER_OVERLAP_NEW_RTP: u8 = 3;
const HANDOVER_UPLINK_BICAST: u8 = 8;

/// Transport selection mode for [`SignalEngine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransportMode {
    #[default]
    Auto,
    Quic,
    Tcp,
    Ws,
}

/// Concrete underlying transport type for a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Quic,
    Tcp,
    Ws,
}

impl TransportKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quic => "quic",
            Self::Tcp => "tcp",
            Self::Ws => "ws",
        }
    }

    pub const fn media_capable(self) -> bool {
        matches!(self, Self::Quic | Self::Tcp | Self::Ws)
    }

    pub const fn uses_datagrams(self) -> bool {
        matches!(self, Self::Quic)
    }
}

struct PreconnectLink {
    id: u32,
    transport: TransportKind,
    fallback: Vec<TransportKind>,
    url: String,
    dialed_at_ms: u64,
    connected: bool,
    expires_at_ms: u64,
}

/// Role of a link in the active/handover lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkRole {
    Primary,
    Candidate,
}

/// Configuration for [`SignalEngine`].
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub url: String,
    pub call_cid: String,
    pub unified_session_id: String,
    pub transport_mode: TransportMode,
    pub include_metadata: bool,
    pub e2ee: bool,
    pub allow_cross_host_migrate: bool,
    pub has_token_provider: bool,
    pub wants_state_snapshots: bool,
    pub wants_state_deltas: bool,
    pub reconnect_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub max_retries: u32,
    pub attach_timeout_ms: u64,
    pub token_timeout_ms: u64,
    /// Optional bounded overlap window (ms, clamped `<= 500`) keeping the old
    /// media-capable link alive during same-session Resume handover. `0` disables.
    pub handover_overlap_ms: u64,
    /// Optional PRNG seed for equal jitter on reconnect/handover backoff (`0` = deterministic).
    pub jitter_seed: u64,
    pub codecs: Vec<CodecId>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            call_cid: String::new(),
            unified_session_id: String::new(),
            transport_mode: TransportMode::Auto,
            include_metadata: false,
            e2ee: false,
            allow_cross_host_migrate: false,
            has_token_provider: true,
            wants_state_snapshots: true,
            wants_state_deltas: false,
            reconnect_backoff_ms: DEFAULT_RECONNECT_BACKOFF_MS,
            max_backoff_ms: DEFAULT_MAX_BACKOFF_MS,
            max_retries: 0,
            attach_timeout_ms: DEFAULT_ATTACH_TIMEOUT_MS,
            token_timeout_ms: DEFAULT_TOKEN_TIMEOUT_MS,
            handover_overlap_ms: 0,
            jitter_seed: 0,
            codecs: Vec::new(),
        }
    }
}

/// Side-effect commands emitted by [`SignalEngine`] for the platform host to execute.
#[derive(Debug, Clone)]
pub enum EngineCommand {
    Dial {
        link_id: u32,
        transport: TransportKind,
        url: String,
    },
    SendStream {
        link_id: u32,
        transport: TransportKind,
        bytes: Vec<u8>,
    },
    SendUniStream {
        link_id: u32,
        bytes: Vec<u8>,
    },
    SendDatagram {
        link_id: u32,
        bytes: Vec<u8>,
    },
    CloseLink {
        link_id: u32,
    },
    RequestToken {
        req_id: u64,
        link_id: u32,
        reason: &'static str,
    },
}

impl EngineCommand {
    fn link_id(&self) -> u32 {
        match *self {
            Self::Dial { link_id, .. }
            | Self::SendStream { link_id, .. }
            | Self::SendUniStream { link_id, .. }
            | Self::SendDatagram { link_id, .. }
            | Self::CloseLink { link_id }
            | Self::RequestToken { link_id, .. } => link_id,
        }
    }

    /// Returns `true` when this command carries droppable media traffic that
    /// may be shed under queue pressure without breaking lifecycle state.
    pub fn is_droppable(&self) -> bool {
        match self {
            Self::SendDatagram { .. } => true,
            Self::SendStream {
                transport, bytes, ..
            } => match transport {
                TransportKind::Quic => false,
                TransportKind::Ws => bytes.first().is_some_and(|&b| b < 0x08),
                TransportKind::Tcp => {
                    let mut i = 0usize;
                    while i < bytes.len() && (bytes[i] & 0x80) != 0 && i < 9 {
                        i += 1;
                    }
                    bytes.get(i + 1).is_some_and(|&b| b < 0x08)
                }
            },
            Self::Dial { .. }
            | Self::SendUniStream { .. }
            | Self::CloseLink { .. }
            | Self::RequestToken { .. } => false,
        }
    }
}

/// Zero-copy classified inbound QUIC datagram returned by [`SignalEngine::classify_datagram`].
///
/// For RTP and RTCP, `payload` borrows directly from the caller's datagram buffer with zero
/// heap allocations and zero payload copies.
#[derive(Debug, Clone)]
pub enum InboundDatagram<'a> {
    Rtp {
        link_id: u32,
        generation: u32,
        ssrc: u32,
        payload_type: u8,
        route: Option<ResolvedMediaRoute>,
        payload: &'a [u8],
    },
    Rtcp {
        link_id: u32,
        generation: u32,
        payload: &'a [u8],
    },
    Stats {
        link_id: u32,
        seq: u64,
        is_final: bool,
        tracks: Vec<TrackRxStats>,
        health: AudioHealthStats,
    },
    CustomEvent {
        link_id: u32,
        event: CustomEvent,
    },
}

/// Protocol and lifecycle events emitted by [`SignalEngine`] for the application.
#[derive(Debug, Clone)]
pub enum EngineEvent {
    Attached(AttachedInfo),
    CallState {
        snapshot: Option<CallSnapshot>,
        delta: Option<StateDelta>,
    },
    SessionUpdate(SessionUpdate),
    CustomEvent(CustomEvent),
    ConnectionState {
        from: ClientState,
        to: ClientState,
    },
    Closed(CloseCode),
    Error {
        code: &'static str,
        message: String,
    },
}

struct Link {
    id: u32,
    role: LinkRole,
    transport: TransportKind,
    fallback_transports: Vec<TransportKind>,
    url: String,
    connected: bool,
    attached: bool,
    is_fresh_join: bool,
    gen: u32,
    attach_deadline_ms: u64,
    transport_deadline_ms: u64,
    dialed_at_ms: u64,
    /// A network change hit this dial while it was too young to restart: redial then.
    redial_at_ms: Option<u64>,
    /// Set while the path under this link is down; the link is lost at this time if silent.
    unviable_until_ms: Option<u64>,
    rx_since_unviable: bool,
    attach_tracks_rev: u64,
    /// The `Attach` on this link declared tracks, so RTP may follow it before `Attached`.
    attach_sent_tracks: bool,
    attach_subs_rev: u64,
    attach_sent_subs: bool,
    reader: VarintFrameReader,
    rx_buf: Vec<u8>,
    staged_call_state: Vec<CallState>,
    staged_bytes: usize,
    staged_overflow: bool,
    on_entrypoint: bool,
    allow_fresh_on_unauth: bool,
    attach_token: Vec<u8>,
    custom_msg_id: u32,
    frag_assembler: WireFragmentAssembler,
}

impl Link {
    #[allow(clippy::too_many_arguments)]
    fn new(
        id: u32,
        role: LinkRole,
        transport: TransportKind,
        fallback_transports: Vec<TransportKind>,
        url: String,
        on_entrypoint: bool,
        allow_fresh_on_unauth: bool,
        deadline_ms: u64,
        now_ms: u64,
        attach_token: Vec<u8>,
    ) -> Self {
        let transport_deadline_ms = if fallback_transports.is_empty() {
            deadline_ms
        } else {
            let remaining = deadline_ms.saturating_sub(now_ms);
            let step = (remaining / 2).clamp(250, 2_000).min(remaining);
            now_ms.saturating_add(step)
        };
        Self {
            id,
            role,
            transport,
            fallback_transports,
            url,
            connected: false,
            attached: false,
            is_fresh_join: false,
            gen: 0,
            attach_deadline_ms: deadline_ms,
            transport_deadline_ms,
            dialed_at_ms: now_ms,
            redial_at_ms: None,
            unviable_until_ms: None,
            rx_since_unviable: false,
            attach_tracks_rev: 0,
            attach_sent_tracks: false,
            attach_subs_rev: 0,
            attach_sent_subs: false,
            reader: VarintFrameReader::new(),
            rx_buf: Vec::new(),
            staged_call_state: Vec::new(),
            staged_bytes: 0,
            staged_overflow: false,
            on_entrypoint,
            allow_fresh_on_unauth,
            attach_token,
            custom_msg_id: 0,
            frag_assembler: WireFragmentAssembler::new(
                MAX_UNI_STREAM_MESSAGE_BYTES,
                FRAME_SERVER_EVENT,
            ),
        }
    }

    fn set_viable(&mut self, viable: bool, now_ms: u64) {
        if viable {
            self.unviable_until_ms = None;
        } else if self.unviable_until_ms.is_none() {
            self.unviable_until_ms = Some(now_ms.saturating_add(LINK_GRACE_MS));
            self.rx_since_unviable = false;
        }
    }

    fn can_send_rtp(&self) -> bool {
        (self.attached || self.attach_sent_tracks) && self.transport.media_capable()
    }

    fn can_fall_back(&self, now_ms: u64) -> bool {
        !self.connected && !self.fallback_transports.is_empty() && now_ms < self.attach_deadline_ms
    }

    /// Earliest time [`SignalEngine::poll_timers`] has to look at this link.
    fn next_deadline_ms(&self) -> Option<u64> {
        let dial = (!self.attached).then(|| {
            let dl = if self.connected {
                self.attach_deadline_ms
            } else {
                self.transport_deadline_ms.min(self.attach_deadline_ms)
            };
            self.redial_at_ms.map_or(dl, |at| at.min(dl))
        });
        [dial, self.unviable_until_ms].into_iter().flatten().min()
    }

    fn stage_call_state(&mut self, cs: CallState) {
        if self.staged_overflow {
            return;
        }
        let est = estimate_call_state_bytes(&cs);
        if self.staged_call_state.len() >= MAX_PENDING_CHUNKS
            || self.staged_bytes.saturating_add(est) > MAX_PENDING_BYTES
        {
            self.staged_call_state.clear();
            self.staged_bytes = 0;
            self.staged_overflow = true;
            return;
        }
        self.staged_bytes = self.staged_bytes.saturating_add(est);
        self.staged_call_state.push(cs);
    }
}

struct HandoverState {
    target: String,
    /// Started by a server `Migrate`, whose deadline a network change must not extend.
    from_server: bool,
    /// Resume token for the target; empty once it is refused, which calls for a fresh join.
    tok: Vec<u8>,
    allow_fresh_on_unauth: bool,
    deadline_ms: u64,
    retry_delay_ms: u64,
    next_retry_ms: u64,
    waiting_token: bool,
    /// Why the source link went away, if it did.
    source_lost_code: CloseCode,
    terminal_code: Option<CloseCode>,
}

struct HandoverSeed {
    target: String,
    tok: Vec<u8>,
    allow_fresh_on_unauth: bool,
}

struct ReconnectState {
    primary_url: String,
    primary_allow_fresh_on_unauth: bool,
    primary_resume_tok: Vec<u8>,
    entrypoint_resume_tok: Vec<u8>,
    primary_failures: usize,
    try_entrypoint: bool,
    need_fresh: bool,
    backoff_ms: u64,
    next_attempt_ms: u64,
    attempts: u32,
    waiting_token: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenWaiter {
    InitialJoin,
    Handover,
    Reconnect,
}

#[derive(Debug, Clone, Copy)]
struct PendingToken {
    req_id: u64,
    waiter: TokenWaiter,
    deadline_ms: u64,
}

struct DrainingLink {
    link: Link,
    deadline_ms: u64,
    min_retire_ms: u64,
    new_rtp_seen: u8,
    bicast_left: u8,
    routes: RouteSnapshot,
}

impl DrainingLink {
    /// The end of the overlap: sooner once enough media arrived on the new link.
    fn retire_at_ms(&self) -> u64 {
        if self.new_rtp_seen >= HANDOVER_OVERLAP_NEW_RTP {
            self.min_retire_ms.min(self.deadline_ms)
        } else {
            self.deadline_ms
        }
    }
}

/// Sans-IO Signal v2 client engine.
pub struct SignalEngine {
    cfg: EngineConfig,
    state: ClientState,
    store: CallStateStore,
    snapshot_rev: u64,
    gen: u32,
    next_link_id: u32,
    next_token_req_id: u64,
    active_url: String,
    resume_token: Vec<u8>,
    initial_token: Option<Vec<u8>>,
    primary: Option<Link>,
    candidate: Option<Link>,
    preconnect: Option<PreconnectLink>,
    draining: Option<DrainingLink>,
    handover: Option<HandoverState>,
    reconnect: Option<ReconnectState>,
    pending_token: Option<PendingToken>,
    net: NetworkMonitor,
    flaps: FlapGuard,
    jitter_seed: u64,
    /// The join token, kept only without a token provider: it is the one credential a retry
    /// or a fresh join can use.
    static_token: Vec<u8>,
    tracks: Vec<Track>,
    tracks_rev: u64,
    sub_tracker: SubscriptionTracker,
    last_stats_seq: Option<u64>,
    closed_emitted: bool,
    inbound_tunneled: VecDeque<(u32, Vec<u8>)>,
    commands: VecDeque<EngineCommand>,
    events: VecDeque<EngineEvent>,
}

impl SignalEngine {
    /// Construct a new engine in [`ClientState::Idle`]. Rejects invalid target URLs
    /// and fail-closes unsupported `e2ee: true`.
    pub fn new(mut cfg: EngineConfig) -> Result<Self, SignalError> {
        if cfg.e2ee {
            return Err(SignalError::Invalid("e2ee is not supported"));
        }
        parse_connector_target(&cfg.url, WS_PATH)?;
        if cfg.reconnect_backoff_ms == 0 {
            cfg.reconnect_backoff_ms = DEFAULT_RECONNECT_BACKOFF_MS;
        }
        if cfg.max_backoff_ms == 0 {
            cfg.max_backoff_ms = DEFAULT_MAX_BACKOFF_MS;
        }
        if cfg.attach_timeout_ms == 0 {
            cfg.attach_timeout_ms = DEFAULT_ATTACH_TIMEOUT_MS;
        }
        if cfg.token_timeout_ms == 0 {
            cfg.token_timeout_ms = DEFAULT_TOKEN_TIMEOUT_MS;
        }
        let active_url = cfg.url.clone();
        let jitter_seed = cfg.jitter_seed;
        Ok(Self {
            cfg,
            state: ClientState::Idle,
            store: CallStateStore::new(),
            snapshot_rev: 0,
            gen: 0,
            next_link_id: 0,
            next_token_req_id: 0,
            active_url,
            resume_token: Vec::new(),
            initial_token: None,
            primary: None,
            candidate: None,
            preconnect: None,
            draining: None,
            handover: None,
            reconnect: None,
            pending_token: None,
            net: NetworkMonitor::new(),
            flaps: FlapGuard::default(),
            jitter_seed,
            static_token: Vec::new(),
            tracks: Vec::new(),
            tracks_rev: 0,
            sub_tracker: SubscriptionTracker::new(),
            last_stats_seq: None,
            closed_emitted: false,
            inbound_tunneled: VecDeque::new(),
            commands: VecDeque::new(),
            events: VecDeque::new(),
        })
    }

    pub fn state(&self) -> ClientState {
        self.state
    }

    /// Committed attachment generation of the active link (0 before attach).
    pub fn generation(&self) -> u32 {
        self.primary
            .as_ref()
            .filter(|p| p.attached)
            .map_or(0, |p| p.gen)
    }

    pub fn active_url(&self) -> &str {
        &self.active_url
    }

    pub fn active_transport(&self) -> Option<TransportKind> {
        self.primary.as_ref().map(|l| l.transport)
    }

    /// Return the primary `link_id` that accepts RTP, without allocating: it is attached, or
    /// its `Attach` declared tracks and `Attached` is still on its way.
    pub fn active_media_link_id(&self) -> Option<u32> {
        self.primary
            .as_ref()
            .filter(|p| p.can_send_rtp())
            .map(|p| p.id)
    }

    pub fn media_capable(&self) -> bool {
        self.active_media_link_id().is_some()
    }

    pub fn snapshot(&self) -> CallSnapshot {
        self.store.snapshot()
    }

    pub fn snapshot_rev(&self) -> u64 {
        self.snapshot_rev
    }

    pub fn resolve_ssrc(&self, ssrc: u32) -> Option<TrackRoute> {
        self.store
            .resolve_ssrc(ssrc)
            .or_else(|| self.draining.as_ref()?.routes.resolve_ssrc(ssrc))
    }

    pub fn resolve_ssrc_media(&self, ssrc: u32, payload_type: u8) -> Option<ResolvedMediaRoute> {
        self.store
            .resolve_ssrc_media(ssrc, payload_type)
            .or_else(|| {
                self.draining
                    .as_ref()?
                    .routes
                    .resolve_ssrc_media(ssrc, payload_type)
            })
    }

    pub fn inbound_track(&self, receiver_id: u32) -> Option<InboundTrack> {
        self.store.inbound_track(receiver_id)
    }

    pub fn inbound_tracks(&self) -> Vec<InboundTrack> {
        self.store.inbound_tracks()
    }

    pub fn drain_commands(&mut self) -> Vec<EngineCommand> {
        self.commands.drain(..).collect()
    }

    pub fn drain_events(&mut self) -> Vec<EngineEvent> {
        self.events.drain(..).collect()
    }

    /// Zero-allocation draining iterator over queued [`EngineCommand`] entries.
    pub fn drain_commands_iter(
        &mut self,
    ) -> alloc::collections::vec_deque::Drain<'_, EngineCommand> {
        self.commands.drain(..)
    }

    /// Zero-allocation draining iterator over queued [`EngineEvent`] entries.
    pub fn drain_events_iter(&mut self) -> alloc::collections::vec_deque::Drain<'_, EngineEvent> {
        self.events.drain(..)
    }

    /// Peek the byte length of the next queued inbound tunneled media frame without popping it.
    pub fn peek_tunneled_datagram_len(&self) -> Option<usize> {
        self.inbound_tunneled.front().map(|(_, pkt)| pkt.len())
    }

    /// Pop one queued inbound tunneled media frame (`FLOW_RTP`, `FLOW_RTCP`, or `FLOW_STATS`)
    /// received over TCP or WSS, ready to pass straight into [`Self::classify_datagram`].
    pub fn pop_tunneled_datagram(&mut self) -> Option<(u32, Vec<u8>)> {
        self.inbound_tunneled.pop_front()
    }

    /// Zero-allocation encoding of an outbound RTP packet (`FLOW_RTP`) into `dst`.
    /// Returns the active primary `link_id` on success.
    pub fn encode_rtp_into(&self, pkt: &[u8], dst: &mut Vec<u8>) -> Option<u32> {
        self.encode_flow_into(FLOW_RTP, pkt, dst)
    }

    /// Zero-allocation encoding of an outbound RTCP packet (`FLOW_RTCP`) into `dst`.
    /// Returns the active primary `link_id` on success.
    pub fn encode_rtcp_into(&self, pkt: &[u8], dst: &mut Vec<u8>) -> Option<u32> {
        self.encode_flow_into(FLOW_RTCP, pkt, dst)
    }

    /// Encode an outbound `QST1` stats report (`FLOW_STATS`) into caller-owned `dst`.
    /// Returns the active primary `link_id` on success.
    pub fn encode_stats_into(
        &self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
        dst: &mut Vec<u8>,
    ) -> Result<u32, SignalError> {
        let Some(p) = &self.primary else {
            return Err(SignalError::Unavailable("not attached".into()));
        };
        if !p.attached || !p.transport.media_capable() {
            return Err(SignalError::Unavailable("not media-capable".into()));
        }
        dst.clear();
        dst.push(FLOW_STATS as u8);
        encode_stats_report(seq, is_final, tracks, health, dst)?;
        Ok(p.id)
    }

    fn encode_flow_into(&self, flow: u64, payload: &[u8], dst: &mut Vec<u8>) -> Option<u32> {
        let p = self.primary.as_ref()?;
        let ready = p.attached || flow == FLOW_RTP;
        if !ready || !p.can_send_rtp() || payload.is_empty() {
            return None;
        }
        if !p.transport.uses_datagrams()
            && (flow > FLOW_STATS
                || (matches!(flow, FLOW_RTP | FLOW_RTCP) && payload.len() > MAX_TUNNEL_MEDIA_FRAME))
        {
            return None;
        }
        encode_flow_into(flow, payload, dst).ok()?;
        Some(p.id)
    }

    /// Earliest active timer deadline in milliseconds, or `None` when idle/closed.
    pub fn next_deadline_ms(&self) -> Option<u64> {
        if self.state == ClientState::Closed {
            return None;
        }
        let mut min_dl: Option<u64> = None;
        let mut consider = |dl: u64| {
            min_dl = Some(match min_dl {
                Some(cur) => cur.min(dl),
                None => dl,
            });
        };
        for l in [&self.primary, &self.candidate].into_iter().flatten() {
            if let Some(dl) = l.next_deadline_ms() {
                consider(dl);
            }
        }
        if let Some(h) = &self.handover {
            consider(h.deadline_ms);
            if self.candidate.is_none() && !h.waiting_token {
                consider(h.next_retry_ms);
            }
        }
        if let Some(r) = &self.reconnect {
            if self.primary.is_none() && !r.waiting_token {
                consider(r.next_attempt_ms);
            }
        }
        if let Some(pt) = self.pending_token {
            consider(pt.deadline_ms);
        }
        if let Some(d) = &self.draining {
            consider(d.retire_at_ms());
        }
        if let Some(p) = &self.preconnect {
            consider(p.expires_at_ms);
        }
        min_dl
    }

    fn close_preconnect(&mut self) {
        if let Some(p) = self.preconnect.take() {
            self.push_cmd(EngineCommand::CloseLink { link_id: p.id });
        }
    }

    /// Warm a transport connection while [`ClientState::Idle`] so a subsequent
    /// [`Self::join`] sends `Attach` immediately without waiting for handshake RTT.
    pub fn preconnect(&mut self, url: Option<String>, now_ms: u64) -> Result<(), SignalError> {
        if self.state == ClientState::Closed {
            return Err(SignalError::ClientClosed);
        }
        if self.state != ClientState::Idle {
            return Ok(());
        }
        let target = url.unwrap_or_else(|| self.cfg.url.clone());
        parse_connector_target(&target, WS_PATH)?;
        if let Some(p) = &self.preconnect {
            if p.url == target && now_ms < p.expires_at_ms {
                return Ok(());
            }
        }
        self.close_preconnect();
        let (first, rest) = self.transport_chain(&target);
        let id = self.alloc_link_id();
        self.preconnect = Some(PreconnectLink {
            id,
            transport: first,
            fallback: rest,
            url: target.clone(),
            dialed_at_ms: now_ms,
            connected: false,
            expires_at_ms: now_ms.saturating_add(self.cfg.attach_timeout_ms),
        });
        self.push_cmd(EngineCommand::Dial {
            link_id: id,
            transport: first,
            url: Self::dial_url_for(&target, first),
        });
        Ok(())
    }

    /// Update join target metadata and jitter seed while [`ClientState::Idle`].
    pub fn set_join_target(
        &mut self,
        url: String,
        call_cid: String,
        unified_session_id: String,
        jitter_seed: u64,
    ) -> Result<(), SignalError> {
        if self.state != ClientState::Idle {
            return Err(SignalError::Invalid("client not idle"));
        }
        parse_connector_target(&url, WS_PATH)?;
        if self.preconnect.as_ref().is_some_and(|p| p.url != url) {
            self.close_preconnect();
        }
        self.active_url = url.clone();
        self.cfg.url = url;
        self.cfg.call_cid = call_cid;
        self.cfg.unified_session_id = unified_session_id;
        self.jitter_seed = jitter_seed;
        Ok(())
    }

    /// Begin initial connection from [`ClientState::Idle`].
    pub fn join(&mut self, initial_token: Option<Vec<u8>>, now_ms: u64) -> Result<(), SignalError> {
        if self.state != ClientState::Idle {
            return Err(SignalError::Invalid("client not idle"));
        }
        self.initial_token = initial_token.filter(|t| !t.is_empty());
        self.transition(ClientState::Connecting);
        if let Some(tok) = self.initial_token.take() {
            if !self.cfg.has_token_provider {
                self.static_token = tok.clone();
            }
            let url = self.cfg.url.clone();
            self.start_primary_link(url, true, true, true, tok, now_ms);
        } else if !self.cfg.has_token_provider {
            self.force_close(CloseCode::Unauthorized);
            return Err(SignalError::Unauthorized);
        } else {
            self.request_token(TokenWaiter::InitialJoin, 0, "initial_join", now_ms);
        }
        Ok(())
    }

    /// Supply a token matching the outstanding `req_id`. Stale or unknown IDs are ignored.
    pub fn supply_token(&mut self, req_id: u64, jwt: Vec<u8>, now_ms: u64) -> bool {
        if self.state == ClientState::Closed {
            return false;
        }
        let Some(pt) = self.pending_token else {
            return false;
        };
        if pt.req_id != req_id {
            return false;
        }
        self.pending_token = None;
        if now_ms >= pt.deadline_ms {
            self.handle_token_failure(pt.waiter, now_ms);
            return false;
        }
        if jwt.is_empty() {
            self.handle_token_failure(pt.waiter, now_ms);
            return false;
        }
        match pt.waiter {
            TokenWaiter::InitialJoin => {
                let url = self.cfg.url.clone();
                self.start_primary_link(url, true, true, true, jwt, now_ms);
            }
            TokenWaiter::Handover => {
                let Some(h) = self.handover.as_mut() else {
                    return false;
                };
                h.waiting_token = false;
                if now_ms >= h.deadline_ms {
                    self.abort_handover(now_ms);
                    return false;
                }
                let url = h.target.clone();
                let allow_fresh = h.allow_fresh_on_unauth;
                let deadline_ms = h.deadline_ms;
                self.start_candidate_link(url, allow_fresh, true, jwt, deadline_ms, now_ms);
            }
            TokenWaiter::Reconnect => {
                let Some(r) = self.reconnect.as_mut() else {
                    return false;
                };
                r.waiting_token = false;
                let (url, on_entry, allow_fresh) = if r.try_entrypoint {
                    (self.cfg.url.clone(), true, true)
                } else {
                    (
                        r.primary_url.clone(),
                        r.primary_url == self.cfg.url,
                        r.primary_allow_fresh_on_unauth,
                    )
                };
                self.start_primary_link(url, on_entry, allow_fresh, true, jwt, now_ms);
            }
        }
        true
    }

    /// Report token fetch failure for `req_id`. Stale or unknown IDs are ignored.
    pub fn fail_token(&mut self, req_id: u64, now_ms: u64) -> bool {
        if self.state == ClientState::Closed {
            return false;
        }
        let Some(pt) = self.pending_token else {
            return false;
        };
        if pt.req_id != req_id {
            return false;
        }
        self.pending_token = None;
        self.handle_token_failure(pt.waiter, now_ms);
        true
    }

    /// Declaratively replace published tracks using shared `#![no_std]` validation.
    pub fn publish(&mut self, tracks: Vec<Track>) -> Result<(), SignalError> {
        if self.state == ClientState::Closed {
            return Err(SignalError::ClientClosed);
        }
        validate_publish_tracks(
            &tracks,
            &self.cfg.call_cid,
            &self.cfg.unified_session_id,
            &self.cfg.codecs,
        )?;
        self.tracks = tracks;
        self.tracks_rev += 1;
        if let Some(link_id) = self.attached_primary_id() {
            let mut frame = Vec::with_capacity(256);
            SfuRequest::encode_publish_frame_into(&self.tracks, &mut frame)?;
            if let Some(transport) = self.primary.as_ref().map(|p| p.transport) {
                self.send_payload_on(link_id, transport, &frame);
            }
        }
        Ok(())
    }

    /// Declaratively replace desired subscriptions using shared [`SubscriptionTracker`].
    pub fn subscribe(&mut self, subscriptions: Vec<TrackSubscription>) -> Result<(), SignalError> {
        if self.state == ClientState::Closed {
            return Err(SignalError::ClientClosed);
        }
        validate_subscriptions(&subscriptions)?;
        let defer = self.sub_tracker.set_desired(subscriptions, &self.store);
        if defer {
            return Ok(());
        }
        if let Some(link_id) = self.attached_primary_id() {
            if self.sub_tracker.is_pending_remap() {
                return Ok(());
            }
            let cur_epoch = self.store.epoch();
            let sub_epoch = self.sub_tracker.subs_epoch();
            if sub_epoch != 0 && cur_epoch != sub_epoch {
                return Ok(());
            }
            let wire = self.sub_tracker.wire_subs().to_vec();
            let mut frame = Vec::with_capacity(256);
            SfuRequest::encode_subscribe_frame_into(&wire, &mut frame)?;
            if let Some(transport) = self.primary.as_ref().map(|p| p.transport) {
                self.send_payload_on(link_id, transport, &frame);
                self.sub_tracker.note_subscribe_sent(&wire);
            }
        }
        Ok(())
    }

    /// The network under the connection changed, or may have (app foregrounded, better path).
    ///
    /// Attached: make-before-break handover on the current `active_url`. Anything in flight
    /// was dialed on the old path, so it is redialed, and a pending backoff is cut short.
    pub fn network_changed(&mut self, now_ms: u64) {
        self.flaps.on_network_changed();
        match self.state {
            ClientState::Idle => self.close_preconnect(),
            ClientState::Closed => {}
            ClientState::Attached => {
                let target = self.active_url.clone();
                let tok = self.resume_token.clone();
                self.begin_handover(target, tok, 0, now_ms, false);
            }
            ClientState::Handover => {
                if let Some(h) = self.handover.as_mut() {
                    if !h.from_server {
                        h.deadline_ms = now_ms.saturating_add(DEFAULT_MIGRATE_DEADLINE_MS);
                    }
                    h.retry_delay_ms = MIGRATE_RETRY_BASE_MS;
                    h.next_retry_ms = now_ms;
                    if self.candidate.is_none() && !h.waiting_token {
                        self.launch_handover_attempt(now_ms);
                        return;
                    }
                }
                self.redial(LinkRole::Candidate, now_ms);
            }
            ClientState::Connecting | ClientState::Reconnecting => {
                if self.state == ClientState::Connecting {
                    self.close_preconnect();
                }
                if let Some(r) = self.reconnect.as_mut() {
                    r.backoff_ms = self.cfg.reconnect_backoff_ms;
                    r.next_attempt_ms = now_ms;
                    if self.primary.is_none() && !r.waiting_token {
                        self.launch_reconnect_attempt(now_ms);
                        return;
                    }
                }
                self.redial(LinkRole::Primary, now_ms);
            }
        }
    }

    /// Report the OS's current default network. Call on every OS path callback, in any state;
    /// repeats are free. See [`NetworkMonitor::update`] for the arguments.
    pub fn network_path(
        &mut self,
        online: bool,
        network: &str,
        addresses: Option<&str>,
        now_ms: u64,
    ) {
        if self.state == ClientState::Closed {
            return;
        }
        match self.net.update(online, network, addresses) {
            PathChange::Unchanged => {}
            PathChange::Offline => {
                self.close_preconnect();
                if let Some(p) = self.primary.as_mut().filter(|p| p.attached) {
                    p.set_viable(false, now_ms);
                }
                if let Some(r) = self.reconnect.as_mut() {
                    r.next_attempt_ms = now_ms.saturating_add(OFFLINE_PROBE_MS);
                }
            }
            PathChange::Changed => {
                if let Some(p) = self.primary.as_mut() {
                    p.set_viable(true, now_ms);
                }
                self.network_changed(now_ms);
            }
        }
    }

    /// Report whether the OS can currently move data on `link_id` (connection waiting for a
    /// path, or its interface went away). A link that stays unviable and silent for
    /// [`LINK_GRACE_MS`] is closed and recovered.
    pub fn on_link_viability(&mut self, link_id: u32, viable: bool, now_ms: u64) {
        if let Some(l) = self.link_mut(link_id) {
            l.set_viable(viable, now_ms);
        }
    }

    /// Restart the un-attached dial in `role`, now or once it is [`REDIAL_DEBOUNCE_MS`] old.
    fn redial(&mut self, role: LinkRole, now_ms: u64) {
        let slot = match role {
            LinkRole::Primary => &mut self.primary,
            LinkRole::Candidate => &mut self.candidate,
        };
        let Some(l) = slot.as_mut().filter(|l| !l.attached) else {
            return;
        };
        let at = l.dialed_at_ms.saturating_add(REDIAL_DEBOUNCE_MS);
        if now_ms < at {
            l.redial_at_ms = Some(at);
            return;
        }
        let url = l.url.clone();
        let (entry, allow, fresh) = (l.on_entrypoint, l.allow_fresh_on_unauth, l.is_fresh_join);
        let tok = l.attach_token.clone();
        match role {
            LinkRole::Primary => self.start_primary_link(url, entry, allow, fresh, tok, now_ms),
            LinkRole::Candidate => {
                let dl = self
                    .handover
                    .as_ref()
                    .map_or(l.attach_deadline_ms, |h| h.deadline_ms);
                self.start_candidate_link(url, allow, fresh, tok, dl, now_ms);
            }
        }
    }

    /// Send an RTP packet on `FLOW_RTP` (0) over the active link.
    pub fn send_rtp(&mut self, pkt: &[u8]) -> bool {
        self.send_flow(FLOW_RTP, pkt)
    }

    /// Send a compound RTCP packet on `FLOW_RTCP` (1) over the active link.
    pub fn send_rtcp(&mut self, pkt: &[u8]) -> bool {
        self.send_flow(FLOW_RTCP, pkt)
    }

    /// Encode and send a `QST1` stats report on `FLOW_STATS` (2) over the active link.
    pub fn send_stats(
        &mut self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) -> Result<(), SignalError> {
        let Some(p) = &self.primary else {
            return Err(SignalError::Unavailable("not attached".into()));
        };
        if !p.attached || !p.transport.media_capable() {
            return Err(SignalError::Unavailable("not media-capable".into()));
        }
        let (link_id, transport) = (p.id, p.transport);
        let mut raw = Vec::with_capacity(256);
        raw.push(FLOW_STATS as u8);
        encode_stats_report(seq, is_final, tracks, health, &mut raw)?;
        self.emit_media_frame(link_id, transport, raw);
        Ok(())
    }

    /// Send a `CustomEvent` reliably (Stream 0 `<= 4 KiB`, QUIC uni-stream or TCP/WSS `0x30`
    /// fragments `> 4 KiB..=256 KiB`) or unreliably on `FLOW_EPHEMERAL` (`<= 1100 B`).
    pub fn send_event(
        &mut self,
        name: &str,
        data: &[u8],
        reliable: bool,
    ) -> Result<(), SignalError> {
        if self.state == ClientState::Closed {
            return Err(SignalError::ClientClosed);
        }
        if !validate_custom_event(name, data, reliable) {
            return Err(SignalError::Invalid("invalid custom event"));
        }
        let Some((link_id, transport)) = self
            .primary
            .as_ref()
            .filter(|p| p.attached)
            .map(|p| (p.id, p.transport))
        else {
            return Err(SignalError::Unavailable("not attached".into()));
        };
        if !reliable {
            let mut frame = Vec::with_capacity(2 + name.len() + data.len());
            encode_custom_event_payload_into(name, data, false, &mut frame)?;
            frame.insert(0, FLOW_EPHEMERAL as u8);
            self.emit_media_frame(link_id, transport, frame);
            return Ok(());
        }
        let mut raw = Vec::with_capacity(2 + name.len() + data.len());
        encode_custom_event_into(FRAME_CLIENT_EVENT, name, data, &mut raw)?;
        let need_cmds =
            if data.len() <= MAX_CUSTOM_EVENT_SINGLE_DATA || transport == TransportKind::Quic {
                1
            } else {
                raw.len().div_ceil(MAX_TUNNEL_FRAGMENT_PAYLOAD)
            };
        let free = MAX_QUEUED_COMMANDS.saturating_sub(self.commands.len());
        let droppable = self.commands.iter().filter(|c| c.is_droppable()).count();
        if free + droppable < need_cmds {
            return Err(SignalError::Unavailable("command queue full".into()));
        }
        if data.len() <= MAX_CUSTOM_EVENT_SINGLE_DATA {
            self.send_payload_on(link_id, transport, &raw);
        } else if transport == TransportKind::Quic {
            self.push_cmd(EngineCommand::SendUniStream {
                link_id,
                bytes: raw,
            });
        } else {
            let chunks = raw.chunks(MAX_TUNNEL_FRAGMENT_PAYLOAD);
            let total = chunks.len();
            let msg_id = {
                let Some(p) = self.primary.as_mut() else {
                    return Err(SignalError::Unavailable("not attached".into()));
                };
                p.custom_msg_id = p.custom_msg_id.wrapping_add(1).max(1);
                p.custom_msg_id
            };
            let mut frag = Vec::with_capacity(MAX_TUNNEL_FRAGMENT_PAYLOAD + 7);
            for (idx, slice) in chunks.enumerate() {
                encode_fragment_into(msg_id, idx as u8, idx + 1 < total, slice, &mut frag);
                self.send_payload_on(link_id, transport, &frag);
            }
        }
        Ok(())
    }

    /// Notify the engine that the native socket for `link_id` finished connecting.
    pub fn on_link_connected(&mut self, link_id: u32, now_ms: u64) {
        if self.state == ClientState::Closed {
            return;
        }
        if let Some(p) = self.preconnect.as_mut().filter(|p| p.id == link_id) {
            if now_ms >= p.expires_at_ms {
                self.close_preconnect();
            } else if !p.connected {
                p.connected = true;
                p.expires_at_ms = now_ms.saturating_add(crate::policy::PRECONNECT_TTL_MS);
            }
            return;
        }
        // Check absolute attempt and handover deadlines before sending Attach.
        let expired = match self.link_ref(link_id) {
            None => return,
            Some(l) if l.attached || l.connected => return,
            Some(l) => {
                now_ms >= l.attach_deadline_ms
                    || (l.role == LinkRole::Candidate
                        && self
                            .handover
                            .as_ref()
                            .is_none_or(|h| now_ms >= h.deadline_ms))
            }
        };
        if expired {
            self.push_cmd(EngineCommand::CloseLink { link_id });
            self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
            return;
        }
        let Some((role, is_fresh, tok, url, transport, tracks, tracks_rev)) =
            self.prepare_attach(link_id)
        else {
            return;
        };
        let resume_epoch = if is_fresh { 0 } else { self.store.epoch() };
        let (attach_sub, attach_subs_rev) = self.sub_tracker.build_attach_subscribe(resume_epoch);
        let mode = if is_fresh {
            AttachMode::Join(Join {
                token: tok,
                call_cid: self.cfg.call_cid.clone(),
                unified_session_id: self.cfg.unified_session_id.clone(),
                client_details: None,
            })
        } else {
            let (epoch, state_version) = if !self.store.has_snapshot() || self.store.needs_resync()
            {
                (0, 0)
            } else {
                (self.store.epoch(), self.store.version())
            };
            AttachMode::Resume(Resume {
                token: tok,
                epoch,
                state_version,
            })
        };

        self.gen = self.gen.wrapping_add(1).max(1);
        let gen = self.gen;
        let active_tracks = if tracks_rev > 0 || !tracks.is_empty() {
            Some(tracks.as_slice())
        } else {
            None
        };
        let mut frame = Vec::with_capacity(256);
        let mut sent_subs = attach_sub.is_some();
        let mut enc = SfuRequest::encode_attach_frame_into(
            Some(&mode),
            gen,
            self.cfg.include_metadata,
            self.cfg.e2ee,
            &self.cfg.codecs,
            active_tracks,
            attach_sub.as_ref(),
            &mut frame,
        );
        // Size guard: omit Attach.subscribe if adding it exceeds MAX_MESSAGE_BYTES so
        // post-snapshot reconciliation sends Subscribe separately.
        if matches!(enc, Err(SignalError::InvalidFrameLength(_))) && attach_sub.is_some() {
            sent_subs = false;
            frame.clear();
            enc = SfuRequest::encode_attach_frame_into(
                Some(&mode),
                gen,
                self.cfg.include_metadata,
                self.cfg.e2ee,
                &self.cfg.codecs,
                active_tracks,
                None,
                &mut frame,
            );
        }
        if let Err(e) = enc {
            self.push_event(EngineEvent::Error {
                code: "attach_encode_failed",
                message: e.to_string(),
            });
            self.push_cmd(EngineCommand::CloseLink { link_id });
            self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
            return;
        }
        let link = match role {
            LinkRole::Primary => self.primary.as_mut(),
            LinkRole::Candidate => self.candidate.as_mut(),
        };
        if let Some(l) = link {
            l.connected = true;
            l.gen = gen;
            l.attach_tracks_rev = tracks_rev;
            l.attach_sent_tracks = !tracks.is_empty();
            l.attach_subs_rev = attach_subs_rev;
            l.attach_sent_subs = sent_subs;
            l.url = url;
        }
        self.send_payload_on(link_id, transport, &frame);
    }

    /// Feed one FIN-terminated raw `[type][payload]` frame received on an inbound QUIC
    /// unidirectional stream. Only `FRAME_SERVER_EVENT` (`0x25`) on the active attached
    /// primary link is accepted; malformed uni-frames are dropped without closing the call.
    pub fn on_link_uni_frame(&mut self, link_id: u32, frame: &[u8], _now_ms: u64) {
        if self.state == ClientState::Closed
            || frame.is_empty()
            || frame.len() > MAX_UNI_STREAM_MESSAGE_BYTES
        {
            return;
        }
        let Some(p) = self
            .primary
            .as_mut()
            .filter(|p| p.id == link_id && p.attached)
        else {
            return;
        };
        p.rx_since_unviable = true;
        if frame[0] != FRAME_SERVER_EVENT {
            return;
        }
        if let Ok(ev) = decode_custom_event(&frame[1..], true) {
            self.push_event(EngineEvent::CustomEvent(ev));
        }
    }

    fn is_attached_media_link(&self, link_id: u32) -> bool {
        self.primary
            .as_ref()
            .is_some_and(|p| p.id == link_id && p.attached && !p.transport.uses_datagrams())
            || self
                .draining
                .as_ref()
                .is_some_and(|d| d.link.id == link_id && !d.link.transport.uses_datagrams())
    }

    /// Feed one complete unframed `[type][payload]` message (or tunneled media
    /// frame on TCP/WSS when `payload[0] < 0x08`) received on a message-framed
    /// transport (e.g. binary WebSocket).
    pub fn on_link_message(&mut self, link_id: u32, payload: &[u8], now_ms: u64) {
        if self.state == ClientState::Closed || payload.is_empty() {
            return;
        }
        if payload.len() > MAX_MESSAGE_BYTES {
            self.push_event(EngineEvent::Error {
                code: "stream_decode_failed",
                message: SignalError::InvalidFrameLength(payload.len()).to_string(),
            });
            self.push_cmd(EngineCommand::CloseLink { link_id });
            if self.attached_primary_id() == Some(link_id) {
                self.store.mark_resync_needed();
            }
            self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
            return;
        }
        let is_attached_media = self.is_attached_media_link(link_id);
        let step = {
            let link = if self.primary.as_ref().is_some_and(|l| l.id == link_id) {
                self.primary.as_mut()
            } else if self.candidate.as_ref().is_some_and(|l| l.id == link_id) {
                self.candidate.as_mut()
            } else if self.draining.as_ref().is_some_and(|d| d.link.id == link_id) {
                self.draining.as_mut().map(|d| &mut d.link)
            } else {
                None
            };
            let Some(link) = link else {
                return;
            };
            link.rx_since_unviable = true;
            decode_link_frame(
                link.transport.uses_datagrams(),
                is_attached_media,
                &mut link.frag_assembler,
                &mut self.inbound_tunneled,
                link_id,
                payload,
            )
        };
        match step {
            Ok(Some(ev)) => self.handle_sfu_event(link_id, ev, now_ms),
            Ok(None) => {}
            Err((code, e)) => {
                self.push_event(EngineEvent::Error {
                    code,
                    message: e.to_string(),
                });
                self.push_cmd(EngineCommand::CloseLink { link_id });
                if self.attached_primary_id() == Some(link_id) {
                    self.store.mark_resync_needed();
                }
                self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
            }
        }
    }

    /// Feed reliable ordered bytes received on `link_id`.
    /// Decodes protobuf events directly out of the link's reusable `rx_buf` without
    /// cloning raw frame bytes. Tunneled media frames (`frame[0] < 0x08`) on TCP/WSS
    /// links are queued for [`Self::pop_tunneled_datagram`].
    pub fn on_link_stream_bytes(&mut self, link_id: u32, bytes: &[u8], now_ms: u64) {
        if self.state == ClientState::Closed || bytes.is_empty() {
            return;
        }
        if let Err(e) = {
            let Some(link) = self.link_mut(link_id) else {
                return;
            };
            link.rx_since_unviable = true;
            link.reader.try_push(bytes)
        } {
            self.push_event(EngineEvent::Error {
                code: "stream_decode_failed",
                message: e.to_string(),
            });
            self.push_cmd(EngineCommand::CloseLink { link_id });
            if self.attached_primary_id() == Some(link_id) {
                self.store.mark_resync_needed();
            }
            self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
            return;
        }
        // Process frames one by one so a later decode error never discards earlier valid events.
        loop {
            let is_attached_media = self.is_attached_media_link(link_id);
            let step = {
                // Not `link_mut`: this must leave `self.inbound_tunneled` free to borrow.
                let link = if self.primary.as_ref().is_some_and(|l| l.id == link_id) {
                    self.primary.as_mut()
                } else if self.candidate.as_ref().is_some_and(|l| l.id == link_id) {
                    self.candidate.as_mut()
                } else if self.draining.as_ref().is_some_and(|d| d.link.id == link_id) {
                    self.draining.as_mut().map(|d| &mut d.link)
                } else {
                    None
                };
                let Some(link) = link else {
                    return;
                };
                match link.reader.next_frame_into(&mut link.rx_buf) {
                    Ok(true) => decode_link_frame(
                        link.transport.uses_datagrams(),
                        is_attached_media,
                        &mut link.frag_assembler,
                        &mut self.inbound_tunneled,
                        link_id,
                        &link.rx_buf,
                    ),
                    Ok(false) => break,
                    Err(e) => Err(("stream_decode_failed", e)),
                }
            };
            match step {
                Ok(Some(ev)) => {
                    self.handle_sfu_event(link_id, ev, now_ms);
                    if self.state == ClientState::Closed || self.link_ref(link_id).is_none() {
                        break;
                    }
                }
                Ok(None) => {}
                Err((code, e)) => {
                    self.push_event(EngineEvent::Error {
                        code,
                        message: e.to_string(),
                    });
                    self.push_cmd(EngineCommand::CloseLink { link_id });
                    if self.attached_primary_id() == Some(link_id) {
                        self.store.mark_resync_needed();
                    }
                    self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
                    break;
                }
            }
        }
    }

    /// Zero-copy classification of one inbound QUIC datagram (Flows 0..3) on `link_id`.
    ///
    /// For RTP and RTCP packets, the returned slice borrows directly from `dg` with zero
    /// heap allocations and zero payload copies. For `FLOW_EPHEMERAL` (`CustomEvent`), validates
    /// bounds and emits [`EngineEvent::CustomEvent`] before returning it.
    pub fn classify_datagram<'a>(
        &mut self,
        link_id: u32,
        dg: &'a [u8],
    ) -> Option<InboundDatagram<'a>> {
        let (is_primary, uses_datagrams, gen) = if let Some(p) = self
            .primary
            .as_mut()
            .filter(|p| p.id == link_id && p.attached && p.transport.media_capable())
        {
            p.rx_since_unviable = true;
            (true, p.transport.uses_datagrams(), p.gen)
        } else {
            let d = self.draining.as_ref().filter(|d| {
                d.link.id == link_id && d.link.attached && d.link.transport.media_capable()
            })?;
            (false, d.link.transport.uses_datagrams(), d.link.gen)
        };
        let (flow, payload) = decode_flow(dg).ok()?;
        match flow {
            FLOW_RTP => {
                if payload.len() < 12 || (payload[0] >> 6) != 2 {
                    return None;
                }
                if !uses_datagrams && payload.len() > MAX_TUNNEL_MEDIA_FRAME {
                    return None;
                }
                let pt = payload[1] & 0x7f;
                let ssrc = u32::from_be_bytes([payload[8], payload[9], payload[10], payload[11]]);
                let route = if is_primary {
                    self.store.resolve_ssrc_media(ssrc, pt)
                } else {
                    self.draining
                        .as_ref()
                        .and_then(|d| d.routes.resolve_ssrc_media(ssrc, pt))
                };
                if is_primary {
                    if let Some(d) = self.draining.as_mut() {
                        d.new_rtp_seen = d.new_rtp_seen.saturating_add(1);
                    }
                }
                Some(InboundDatagram::Rtp {
                    link_id,
                    generation: gen,
                    ssrc,
                    payload_type: pt,
                    route,
                    payload,
                })
            }
            FLOW_RTCP if is_primary => {
                if payload.len() < 8 || (payload[0] >> 6) != 2 {
                    return None;
                }
                Some(InboundDatagram::Rtcp {
                    link_id,
                    generation: gen,
                    payload,
                })
            }
            FLOW_STATS if is_primary => {
                let (seq, is_final, tracks, health) = decode_stats_report(payload).ok()?;
                if self.last_stats_seq.is_some_and(|last| seq <= last) {
                    return None;
                }
                self.last_stats_seq = Some(seq);
                Some(InboundDatagram::Stats {
                    link_id,
                    seq,
                    is_final,
                    tracks,
                    health,
                })
            }
            FLOW_EPHEMERAL if is_primary => match decode_custom_event(payload, false) {
                Ok(ev) => {
                    self.push_event(EngineEvent::CustomEvent(ev.clone()));
                    Some(InboundDatagram::CustomEvent { link_id, event: ev })
                }
                Err(_) => None,
            },
            _ => None,
        }
    }

    /// Notify the engine that `link_id` failed or closed cleanly.
    pub fn on_link_failed(&mut self, link_id: u32, code: CloseCode, now_ms: u64) {
        self.handle_link_failure(link_id, code, false, now_ms);
    }

    /// Advance transport fallback, attach timeout, handover retry, reconnect backoff,
    /// and token request deadlines.
    pub fn poll_timers(&mut self, now_ms: u64) {
        if self.state == ClientState::Closed {
            return;
        }
        if let Some(pt) = self.pending_token {
            if now_ms >= pt.deadline_ms {
                self.pending_token = None;
                self.handle_token_failure(pt.waiter, now_ms);
            }
        }
        self.poll_link(LinkRole::Primary, now_ms);
        self.poll_link(LinkRole::Candidate, now_ms);
        if let Some(dl) = self.handover.as_ref().map(|h| h.deadline_ms) {
            if now_ms >= dl {
                self.abort_handover(now_ms);
            } else if self.candidate.is_none() {
                let should_retry = self
                    .handover
                    .as_ref()
                    .is_some_and(|h| !h.waiting_token && now_ms >= h.next_retry_ms);
                if should_retry {
                    self.launch_handover_attempt(now_ms);
                }
            }
        }
        if self.primary.is_none() {
            let should_reconnect = self
                .reconnect
                .as_ref()
                .is_some_and(|r| !r.waiting_token && now_ms >= r.next_attempt_ms);
            if should_reconnect {
                self.launch_reconnect_attempt(now_ms);
            }
        }
        if self
            .draining
            .as_ref()
            .is_some_and(|d| now_ms >= d.retire_at_ms())
        {
            self.retire_draining(true);
        }
        if self
            .preconnect
            .as_ref()
            .is_some_and(|p| now_ms >= p.expires_at_ms)
        {
            self.close_preconnect();
        }
    }

    fn poll_link(&mut self, role: LinkRole, now_ms: u64) {
        let slot = match role {
            LinkRole::Primary => &mut self.primary,
            LinkRole::Candidate => &mut self.candidate,
        };
        let Some(l) = slot.as_mut() else {
            return;
        };
        if !l.attached && l.redial_at_ms.is_some_and(|at| now_ms >= at) {
            self.redial(role, now_ms);
            return;
        }
        let dial_expired = !l.attached
            && (now_ms >= l.attach_deadline_ms
                || (!l.connected
                    && !l.fallback_transports.is_empty()
                    && now_ms >= l.transport_deadline_ms));
        let silent = l.unviable_until_ms.is_some_and(|dl| now_ms >= dl) && {
            // Traffic proves the report wrong: keep the link and check again later.
            let alive = l.attached && l.rx_since_unviable;
            if alive {
                l.rx_since_unviable = false;
                l.unviable_until_ms = Some(now_ms.saturating_add(LINK_GRACE_MS));
            }
            !alive
        };
        if dial_expired || silent {
            let link_id = l.id;
            self.push_cmd(EngineCommand::CloseLink { link_id });
            self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
        }
    }

    fn send_close_on(&mut self, link: &Link, code: CloseCode) {
        if !link.attached {
            return;
        }
        let mut frame = Vec::with_capacity(16);
        if SfuRequest::Close(Close { code })
            .encode_frame_into(&mut frame)
            .is_ok()
        {
            self.send_payload_on(link.id, link.transport, &frame);
        }
    }

    fn retire_draining(&mut self, send_close: bool) {
        let Some(d) = self.draining.take() else {
            return;
        };
        if send_close {
            self.send_close_on(&d.link, CloseCode::Replaced);
        }
        self.clear_tunneled_for(d.link.id);
        self.push_cmd(EngineCommand::CloseLink { link_id: d.link.id });
    }

    /// Gracefully leave the call and close all active links.
    pub fn leave(&mut self, _reason: Option<&str>) {
        if self.state == ClientState::Closed {
            return;
        }
        if let Some(p) = self.primary.take() {
            self.send_close_on(&p, CloseCode::Leave);
            self.push_cmd(EngineCommand::CloseLink { link_id: p.id });
        }
        self.finish_close(CloseCode::Leave);
    }

    /// Force-close immediately without sending `Close(LEAVE)`.
    pub fn force_close(&mut self, code: CloseCode) {
        if let Some(p) = self.primary.take() {
            self.push_cmd(EngineCommand::CloseLink { link_id: p.id });
        }
        self.finish_close(code);
    }

    // -------------------------------------------------------------------------
    // Internal event handling
    // -------------------------------------------------------------------------

    fn handle_sfu_event(&mut self, link_id: u32, ev: SfuEvent, now_ms: u64) {
        if self.draining.as_ref().is_some_and(|d| d.link.id == link_id) {
            if matches!(ev, SfuEvent::Close(_)) {
                self.retire_draining(false);
            }
            return;
        }
        let role = if self.primary.as_ref().is_some_and(|l| l.id == link_id) {
            LinkRole::Primary
        } else if self.candidate.as_ref().is_some_and(|l| l.id == link_id) {
            LinkRole::Candidate
        } else {
            return;
        };

        match ev {
            SfuEvent::Attached(att) => {
                // Ignore duplicate Attached frames on an already-attached link.
                if self.link_ref(link_id).is_some_and(|l| l.attached) {
                    return;
                }
                if self
                    .link_ref(link_id)
                    .is_some_and(|l| now_ms >= l.attach_deadline_ms)
                {
                    self.push_cmd(EngineCommand::CloseLink { link_id });
                    self.handle_link_failure(link_id, CloseCode::Unavailable, false, now_ms);
                    return;
                }
                if role == LinkRole::Candidate {
                    // Fence expired candidates so they can never win migration.
                    if self
                        .handover
                        .as_ref()
                        .is_none_or(|h| now_ms >= h.deadline_ms)
                    {
                        self.push_cmd(EngineCommand::CloseLink { link_id });
                        self.candidate = None;
                        return;
                    }
                }
                if att.e2ee_enabled && !self.cfg.e2ee {
                    self.push_event(EngineEvent::Error {
                        code: "e2ee_unsupported",
                        message: "server requires e2ee which this client does not support".into(),
                    });
                    self.push_cmd(EngineCommand::CloseLink { link_id });
                    self.handle_link_failure(link_id, CloseCode::E2eeRequired, true, now_ms);
                    return;
                }
                if let Err(e) = validate_attached(&att) {
                    self.push_event(EngineEvent::Error {
                        code: "invalid_attached",
                        message: e.to_string(),
                    });
                    self.push_cmd(EngineCommand::CloseLink { link_id });
                    self.handle_link_failure(link_id, CloseCode::Unavailable, true, now_ms);
                    return;
                }
                self.install_attached(role, link_id, att, now_ms);
            }
            SfuEvent::CallState(cs) => {
                let is_attached = self.link_ref(link_id).is_some_and(|l| l.attached);
                if !is_attached {
                    if let Some(l) = self.link_mut(link_id) {
                        l.stage_call_state(cs);
                    }
                    return;
                }
                if role != LinkRole::Primary {
                    return;
                }
                self.apply_committed_call_state(link_id, cs, now_ms);
            }
            SfuEvent::SessionUpdate(dir) => {
                if self.attached_primary_id() != Some(link_id) {
                    return;
                }
                self.apply_session_update(dir);
            }
            SfuEvent::CustomEvent(ev) => {
                if self.attached_primary_id() != Some(link_id)
                    || !validate_custom_event(&ev.name, &ev.data, true)
                {
                    return;
                }
                self.push_event(EngineEvent::CustomEvent(ev));
            }
            SfuEvent::Migrate(mig) => {
                if role != LinkRole::Primary {
                    return;
                }
                let target = if mig.url.is_empty() {
                    self.active_url.clone()
                } else {
                    mig.url
                };
                if !is_valid_migrate_url(&self.active_url, &target) {
                    self.push_event(EngineEvent::Error {
                        code: "invalid_migrate_url",
                        message: "rejected invalid or downgraded migrate url".into(),
                    });
                    return;
                }
                if !self.cfg.allow_cross_host_migrate && !same_host(&self.cfg.url, &target) {
                    self.push_event(EngineEvent::Error {
                        code: "migrate_host_denied",
                        message: "cross-host migrate denied by config".into(),
                    });
                    return;
                }
                self.begin_handover(target, mig.resume_token, mig.deadline_ms, now_ms, true);
            }
            SfuEvent::Close(close) => {
                self.push_cmd(EngineCommand::CloseLink { link_id });
                self.handle_link_failure(link_id, close.code, true, now_ms);
            }
        }
    }

    fn install_attached(&mut self, role: LinkRole, link_id: u32, att: Attached, now_ms: u64) {
        self.pending_token = None;
        let (mut link, old_primary) = match role {
            LinkRole::Candidate => (self.candidate.take().unwrap(), self.primary.take()),
            LinkRole::Primary => (self.primary.take().unwrap(), None),
        };
        let prev_epoch = self.store.epoch();
        let prev_session = self.store.session_id().to_string();
        self.retire_draining(true);
        if let Some(old) = old_primary {
            let same_session = !prev_session.is_empty() && prev_session == att.session_id;
            let overlap_ms = self.cfg.handover_overlap_ms.min(MAX_HANDOVER_OVERLAP_MS);
            if matches!(role, LinkRole::Candidate)
                && overlap_ms > 0
                && same_session
                && old.attached
                && old.transport.media_capable()
                && link.transport.media_capable()
            {
                let routes = self.store.snapshot_routes();
                self.draining = Some(DrainingLink {
                    link: old,
                    deadline_ms: now_ms.saturating_add(overlap_ms),
                    min_retire_ms: now_ms.saturating_add(MIN_HANDOVER_OVERLAP_MS.min(overlap_ms)),
                    new_rtp_seen: 0,
                    bicast_left: HANDOVER_UPLINK_BICAST,
                    routes,
                });
            } else {
                let retire_code = if same_session {
                    CloseCode::Replaced
                } else {
                    CloseCode::Leave
                };
                self.send_close_on(&old, retire_code);
                self.clear_tunneled_for(old.id);
                self.push_cmd(EngineCommand::CloseLink { link_id: old.id });
            }
        }
        link.attached = true;
        link.redial_at_ms = None;
        self.flaps.on_attached(now_ms);
        let gen = link.gen;
        let url = link.url.clone();
        let transport = link.transport;
        let media_capable = transport.media_capable();
        let attach_tracks_rev = link.attach_tracks_rev;
        let attach_subs_rev = link.attach_subs_rev;
        let attach_sent_subs = link.attach_sent_subs;
        let staged = core::mem::take(&mut link.staged_call_state);
        let staged_overflow = link.staged_overflow;
        link.staged_overflow = false;
        link.staged_bytes = 0;

        self.active_url = url.clone();
        self.resume_token = att.resume_token.clone();
        self.last_stats_seq = None;
        self.handover = None;
        self.reconnect = None;

        let session_update = att.session_update;
        self.store.apply_attached_session(
            &att.session_id,
            att.epoch,
            session_update
                .as_ref()
                .and_then(|d| d.inbound_tracks.as_ref()),
        );
        self.snapshot_rev = self.snapshot_rev.wrapping_add(1);
        let staged_invalid =
            staged_overflow || (att.epoch != 0 && staged.iter().any(|cs| cs.epoch != att.epoch));
        if staged_invalid {
            self.store.mark_resync_needed();
        }
        let epoch_changed_on_attach = prev_epoch != 0 && att.epoch != 0 && att.epoch != prev_epoch;
        let session_changed_on_attach = !prev_session.is_empty()
            && !att.session_id.is_empty()
            && prev_session != att.session_id;
        self.sub_tracker.note_attached(
            epoch_changed_on_attach,
            session_changed_on_attach,
            attach_sent_subs,
            attach_subs_rev,
        );
        self.sub_tracker.reset_link_sent();

        self.primary = Some(link);
        self.transition(ClientState::Attached);
        self.push_event(EngineEvent::Attached(AttachedInfo {
            session_id: att.session_id,
            self_participant_id: att.self_participant_id,
            epoch: att.epoch,
            started_at_unix: att.started_at_unix,
            e2ee_enabled: att.e2ee_enabled,
            generation: gen,
            url,
            transport: transport.as_str(),
            media_capable,
            session_update: session_update.clone(),
        }));
        if let Some(dir) = session_update {
            self.apply_session_update(dir);
        }

        if staged_invalid {
            self.trigger_resync(link_id, now_ms);
            return;
        }
        for cs in staged {
            self.apply_committed_call_state(link_id, cs, now_ms);
            if self.primary.as_ref().is_none_or(|p| p.id != link_id) {
                return;
            }
        }
        self.reconcile_after_attach(
            link_id,
            attach_tracks_rev,
            attach_subs_rev,
            attach_sent_subs,
        );
    }

    fn apply_committed_call_state(&mut self, link_id: u32, cs: CallState, now_ms: u64) {
        let (res, delta) = self.store.apply_with_delta(cs, self.cfg.wants_state_deltas);
        match res.outcome {
            ApplyOutcome::Incomplete => {}
            ApplyOutcome::ResyncNeeded => {
                self.trigger_resync(link_id, now_ms);
            }
            ApplyOutcome::Committed => {
                self.snapshot_rev = self.snapshot_rev.wrapping_add(1);
                let snap = self
                    .cfg
                    .wants_state_snapshots
                    .then(|| self.store.snapshot());
                if snap.is_some() || delta.is_some() {
                    self.push_event(EngineEvent::CallState {
                        snapshot: snap,
                        delta,
                    });
                }
                let new_epoch = self.store.epoch();
                if self
                    .sub_tracker
                    .remap_on_commit(&self.store, res.epoch_changed, new_epoch)
                    && self.sub_tracker.should_send_followup_subscribe(&self.store)
                {
                    let wire = self.sub_tracker.wire_subs().to_vec();
                    let mut frame = Vec::with_capacity(256);
                    if SfuRequest::encode_subscribe_frame_into(&wire, &mut frame).is_ok() {
                        if let Some(transport) = self
                            .primary
                            .as_ref()
                            .filter(|p| p.id == link_id)
                            .map(|p| p.transport)
                        {
                            self.send_payload_on(link_id, transport, &frame);
                            self.sub_tracker.note_subscribe_sent(&wire);
                        }
                    }
                }
            }
        }
    }

    fn reconcile_after_attach(
        &mut self,
        link_id: u32,
        attach_tracks_rev: u64,
        attach_subs_rev: u64,
        attach_sent_subs: bool,
    ) {
        let Some(transport) = self
            .primary
            .as_ref()
            .filter(|p| p.id == link_id)
            .map(|p| p.transport)
        else {
            return;
        };
        if self.tracks_rev > attach_tracks_rev {
            let mut frame = Vec::with_capacity(256);
            if SfuRequest::encode_publish_frame_into(&self.tracks, &mut frame).is_ok() {
                self.send_payload_on(link_id, transport, &frame);
            }
        }
        if self
            .sub_tracker
            .should_send_after_attach(&self.store, attach_sent_subs, attach_subs_rev)
        {
            let wire = self.sub_tracker.wire_subs().to_vec();
            let mut frame = Vec::with_capacity(256);
            if SfuRequest::encode_subscribe_frame_into(&wire, &mut frame).is_ok() {
                self.send_payload_on(link_id, transport, &frame);
                self.sub_tracker.note_subscribe_sent(&wire);
            }
        }
    }

    /// Authoritative path for both embedded `Attached.session_update` and subsequent
    /// `SfuEvent::SessionUpdate` frames: rotates `resume_token` when non-empty, updates
    /// inbound track bindings, and emits `EngineEvent::SessionUpdate`.
    fn apply_session_update(&mut self, dir: SessionUpdate) {
        if !dir.resume_token.is_empty() {
            self.resume_token = dir.resume_token.clone();
        }
        let epoch = self.store.epoch();
        let _ = self
            .store
            .apply_inbound_tracks(epoch, dir.inbound_tracks.as_ref());
        self.push_event(EngineEvent::SessionUpdate(dir));
    }

    /// Tear down the live link (and any competing handover) and reconnect with `Resume(0, 0)`.
    fn trigger_resync(&mut self, link_id: u32, now_ms: u64) {
        self.store.mark_resync_needed();
        if let Some(c) = self.candidate.take() {
            self.clear_tunneled_for(c.id);
            self.push_cmd(EngineCommand::CloseLink { link_id: c.id });
        }
        self.handover = None;
        if let Some(pt) = self.pending_token {
            if pt.waiter == TokenWaiter::Handover {
                self.pending_token = None;
            }
        }
        self.clear_tunneled_for(link_id);
        self.push_cmd(EngineCommand::CloseLink { link_id });
        if let Some(p) = self.primary.take() {
            if p.id != link_id {
                self.primary = Some(p);
                return;
            }
        }
        self.start_reconnect(CloseCode::Unavailable, None, now_ms);
    }

    // -------------------------------------------------------------------------
    // Handover & Reconnect FSM
    // -------------------------------------------------------------------------

    fn begin_handover(
        &mut self,
        target: String,
        resume_token: Vec<u8>,
        deadline_ms: u32,
        now_ms: u64,
        supersede: bool,
    ) {
        let allowed = match self.state {
            ClientState::Attached => true,
            ClientState::Handover => supersede,
            _ => false,
        };
        if !allowed {
            return;
        }
        if let Some(old_c) = self.candidate.take() {
            self.push_cmd(EngineCommand::CloseLink { link_id: old_c.id });
        }
        if let Some(pt) = self.pending_token {
            if pt.waiter == TokenWaiter::Handover {
                self.pending_token = None;
            }
        }
        let budget = if deadline_ms == 0 {
            DEFAULT_MIGRATE_DEADLINE_MS
        } else {
            (deadline_ms as u64).min(MAX_MIGRATE_DEADLINE_MS)
        };
        let allow_fresh = self.cfg.allow_cross_host_migrate || same_host(&self.cfg.url, &target);
        let tok = if resume_token.is_empty() {
            self.resume_token.clone()
        } else {
            resume_token
        };
        self.handover = Some(HandoverState {
            target,
            from_server: supersede,
            tok,
            allow_fresh_on_unauth: allow_fresh,
            deadline_ms: now_ms.saturating_add(budget),
            retry_delay_ms: MIGRATE_RETRY_BASE_MS,
            next_retry_ms: now_ms,
            waiting_token: false,
            source_lost_code: CloseCode::Unavailable,
            terminal_code: None,
        });
        self.transition(ClientState::Handover);
        self.launch_handover_attempt(now_ms);
    }

    fn launch_handover_attempt(&mut self, now_ms: u64) {
        let Some(h) = self.handover.as_mut() else {
            return;
        };
        if now_ms >= h.deadline_ms {
            self.abort_handover(now_ms);
            return;
        }
        if h.tok.is_empty() {
            if !self.cfg.has_token_provider {
                self.abort_handover(now_ms);
                return;
            }
            h.waiting_token = true;
            self.request_token(TokenWaiter::Handover, 0, "handover_join", now_ms);
            return;
        }
        let url = h.target.clone();
        let allow_fresh = h.allow_fresh_on_unauth;
        let tok = h.tok.clone();
        let dl = h.deadline_ms;
        self.start_candidate_link(url, allow_fresh, false, tok, dl, now_ms);
    }

    fn abort_handover(&mut self, now_ms: u64) {
        if let Some(c) = self.candidate.take() {
            self.push_cmd(EngineCommand::CloseLink { link_id: c.id });
        }
        if let Some(pt) = self.pending_token {
            if pt.waiter == TokenWaiter::Handover {
                self.pending_token = None;
            }
        }
        let Some(h) = self.handover.take() else {
            return;
        };
        if self.primary.is_none() {
            if let Some(term) = h.terminal_code {
                self.force_close(term);
                return;
            }
            let seed = HandoverSeed {
                target: h.target,
                tok: h.tok,
                allow_fresh_on_unauth: h.allow_fresh_on_unauth,
            };
            self.start_reconnect(h.source_lost_code, Some(seed), now_ms);
        } else {
            self.transition(ClientState::Attached);
        }
    }

    fn start_reconnect(&mut self, code: CloseCode, seed: Option<HandoverSeed>, now_ms: u64) {
        if self.state == ClientState::Closed {
            return;
        }
        if action_for_close_code(code) == CloseAction::Terminal {
            self.force_close(code);
            return;
        }
        let (primary_url, allow_fresh, mut primary_tok) = if let Some(s) = seed {
            (s.target, s.allow_fresh_on_unauth, s.tok)
        } else {
            let url = self.active_url.clone();
            let allow_fresh = self.cfg.allow_cross_host_migrate || same_host(&self.cfg.url, &url);
            (url, allow_fresh, self.resume_token.clone())
        };
        let need_fresh =
            primary_tok.is_empty() || action_for_close_code(code) == CloseAction::RefreshToken;
        let mut entry_tok = self.resume_token.clone();
        if need_fresh {
            primary_tok.clear();
            entry_tok.clear();
        }
        if !self.cfg.has_token_provider
            && (code == CloseCode::Unauthorized || (need_fresh && self.static_token.is_empty()))
        {
            self.force_close(CloseCode::Unauthorized);
            return;
        }
        let base = self.cfg.reconnect_backoff_ms;
        let delay = if self.net.is_offline() {
            OFFLINE_PROBE_MS
        } else {
            self.flaps.on_lost(now_ms, base, self.cfg.max_backoff_ms)
        };
        self.reconnect = Some(ReconnectState {
            primary_url,
            primary_allow_fresh_on_unauth: allow_fresh,
            primary_resume_tok: primary_tok,
            entrypoint_resume_tok: entry_tok,
            primary_failures: 0,
            try_entrypoint: false,
            need_fresh,
            backoff_ms: base,
            next_attempt_ms: now_ms.saturating_add(delay),
            attempts: 0,
            waiting_token: false,
        });
        self.transition(ClientState::Reconnecting);
        if delay == 0 {
            self.launch_reconnect_attempt(now_ms);
        }
    }

    /// Queue the next reconnect attempt after a failed one. Offline failures say nothing about
    /// the server, so they neither spend `max_retries` nor grow the backoff.
    fn schedule_reconnect(&mut self, now_ms: u64) {
        let Some(r) = self.reconnect.as_mut() else {
            return;
        };
        r.waiting_token = false;
        if self.net.is_offline() {
            r.attempts = r.attempts.saturating_sub(1);
            r.next_attempt_ms = now_ms.saturating_add(OFFLINE_PROBE_MS);
        } else {
            let pause = jitter_backoff_ms(r.backoff_ms, &mut self.jitter_seed);
            r.next_attempt_ms = now_ms.saturating_add(pause);
            r.backoff_ms = (r.backoff_ms.saturating_mul(2)).min(self.cfg.max_backoff_ms);
        }
    }

    fn launch_reconnect_attempt(&mut self, now_ms: u64) {
        let Some(r) = self.reconnect.as_mut() else {
            return;
        };
        if self.cfg.max_retries > 0 && r.attempts >= self.cfg.max_retries {
            self.force_close(CloseCode::Unavailable);
            return;
        }
        r.attempts += 1;
        let (url, on_entry, allow_fresh, tok) = if r.try_entrypoint {
            (
                self.cfg.url.clone(),
                true,
                true,
                r.entrypoint_resume_tok.clone(),
            )
        } else {
            (
                r.primary_url.clone(),
                r.primary_url == self.cfg.url,
                r.primary_allow_fresh_on_unauth,
                r.primary_resume_tok.clone(),
            )
        };
        let use_fresh = r.need_fresh || tok.is_empty();
        if use_fresh {
            if !self.cfg.has_token_provider {
                if self.static_token.is_empty() {
                    self.force_close(CloseCode::Unauthorized);
                    return;
                }
                let tok = self.static_token.clone();
                self.start_primary_link(url, on_entry, allow_fresh, true, tok, now_ms);
                return;
            }
            r.waiting_token = true;
            self.request_token(TokenWaiter::Reconnect, 0, "reconnect_join", now_ms);
            return;
        }
        self.start_primary_link(url, on_entry, allow_fresh, false, tok, now_ms);
    }

    fn handle_link_failure(
        &mut self,
        link_id: u32,
        code: CloseCode,
        from_server: bool,
        now_ms: u64,
    ) {
        if self.state == ClientState::Closed {
            return;
        }
        if self.draining.as_ref().is_some_and(|d| d.link.id == link_id) {
            self.retire_draining(false);
            return;
        }
        if self.preconnect.as_ref().is_some_and(|p| p.id == link_id) {
            let mut p = self.preconnect.take().unwrap();
            // Try the remaining transport fallback chain before giving up on preconnect.
            if !from_server && !p.connected && !p.fallback.is_empty() {
                let next_transport = p.fallback.remove(0);
                p.id = self.alloc_link_id();
                p.transport = next_transport;
                p.dialed_at_ms = now_ms;
                p.expires_at_ms = now_ms.saturating_add(self.cfg.attach_timeout_ms);
                self.push_cmd(EngineCommand::Dial {
                    link_id: p.id,
                    transport: next_transport,
                    url: Self::dial_url_for(&p.url, next_transport),
                });
                self.preconnect = Some(p);
            }
            return;
        }
        if self.candidate.as_ref().is_some_and(|c| c.id == link_id) {
            let c = self.candidate.take().unwrap();
            self.clear_tunneled_for(link_id);
            // Transport fallback before spending handover retry budget.
            if !from_server && c.can_fall_back(now_ms) {
                self.candidate = Some(self.fall_back(c, now_ms));
                return;
            }
            let Some(h) = self.handover.as_mut() else {
                return;
            };
            match action_for_close_code(code) {
                CloseAction::Terminal => {
                    h.terminal_code = Some(code);
                    self.abort_handover(now_ms);
                    return;
                }
                CloseAction::RefreshToken => {
                    h.tok.clear();
                    if c.is_fresh_join || !h.allow_fresh_on_unauth || !self.cfg.has_token_provider {
                        self.abort_handover(now_ms);
                    } else {
                        self.launch_handover_attempt(now_ms);
                    }
                    return;
                }
                CloseAction::RetryBackoff => {}
            }
            let pause = jitter_backoff_ms(h.retry_delay_ms, &mut self.jitter_seed);
            h.next_retry_ms = now_ms.saturating_add(pause);
            h.retry_delay_ms = (h.retry_delay_ms.saturating_mul(2)).min(MIGRATE_RETRY_MAX_MS);
            if h.next_retry_ms >= h.deadline_ms {
                self.abort_handover(now_ms);
            }
            return;
        }

        if self.primary.as_ref().is_none_or(|p| p.id != link_id) {
            return;
        }
        let p = self.primary.take().unwrap();
        self.clear_tunneled_for(link_id);
        // Transport fallback during initial/reconnect dial before marking failure.
        if !from_server && p.can_fall_back(now_ms) {
            self.primary = Some(self.fall_back(p, now_ms));
            return;
        }

        // Source Close(REPLACED) or transient drop during handover keeps the candidate alive;
        // terminal source close codes (e.g. Kicked, CallEnded) terminate immediately.
        if self.handover.is_some() {
            if code != CloseCode::Replaced && action_for_close_code(code) == CloseAction::Terminal {
                if let Some(c) = self.candidate.take() {
                    self.push_cmd(EngineCommand::CloseLink { link_id: c.id });
                }
                self.handover = None;
                self.force_close(code);
                return;
            }
            if let Some(h) = self.handover.as_mut() {
                h.source_lost_code = if code == CloseCode::Replaced {
                    CloseCode::Unavailable
                } else {
                    code
                };
            }
            return;
        }

        if self.state == ClientState::Reconnecting {
            let action = action_for_close_code(code);
            if action == CloseAction::Terminal {
                self.force_close(code);
                return;
            }
            let Some(r) = self.reconnect.as_mut() else {
                self.start_reconnect(code, None, now_ms);
                return;
            };
            let has_distinct_entry = r.primary_url != self.cfg.url;
            if code == CloseCode::ResumeExpired {
                if p.on_entrypoint {
                    r.entrypoint_resume_tok.clear();
                    r.need_fresh = true;
                } else {
                    r.primary_resume_tok.clear();
                    r.need_fresh = true;
                }
            } else if code == CloseCode::Unauthorized {
                if !self.cfg.has_token_provider {
                    self.force_close(CloseCode::Unauthorized);
                    return;
                }
                if !p.on_entrypoint {
                    if !p.is_fresh_join && p.allow_fresh_on_unauth {
                        r.need_fresh = true;
                    } else if has_distinct_entry {
                        r.primary_url = self.cfg.url.clone();
                        r.primary_resume_tok.clear();
                        r.try_entrypoint = true;
                        r.need_fresh = true;
                    } else {
                        self.force_close(CloseCode::Unauthorized);
                        return;
                    }
                } else if p.is_fresh_join {
                    self.force_close(CloseCode::Unauthorized);
                    return;
                } else {
                    r.need_fresh = true;
                }
            } else {
                if p.on_entrypoint {
                    r.try_entrypoint = false;
                } else if has_distinct_entry {
                    r.primary_failures += 1;
                    if r.primary_failures >= 2 {
                        r.try_entrypoint = true;
                    }
                }
                // Preserve need_fresh across transient retries so we never fall back to a dead resume token.
                if p.is_fresh_join {
                    r.need_fresh = true;
                }
            }
            if Self::refresh_now(&p, code) {
                // The same attempt again, with a fresh token.
                r.attempts = r.attempts.saturating_sub(1);
                self.launch_reconnect_attempt(now_ms);
                return;
            }
            self.schedule_reconnect(now_ms);
            return;
        }

        if self.state == ClientState::Connecting
            && from_server
            && (action_for_close_code(code) == CloseAction::Terminal
                || (code == CloseCode::CallFull && self.store.session_id().is_empty()))
        {
            self.force_close(code);
            return;
        }
        self.start_reconnect(code, None, now_ms);
    }

    /// A refused resume says nothing bad about the server, so the join that replaces it need not
    /// back off. A refused join does.
    fn refresh_now(l: &Link, code: CloseCode) -> bool {
        !l.is_fresh_join && action_for_close_code(code) == CloseAction::RefreshToken
    }

    /// Dial the next transport for the same attempt, within its original deadline.
    fn fall_back(&mut self, mut failed: Link, now_ms: u64) -> Link {
        let transport = failed.fallback_transports.remove(0);
        let mut l = Link::new(
            self.alloc_link_id(),
            failed.role,
            transport,
            failed.fallback_transports,
            failed.url,
            failed.on_entrypoint,
            failed.allow_fresh_on_unauth,
            failed.attach_deadline_ms,
            now_ms,
            failed.attach_token,
        );
        l.is_fresh_join = failed.is_fresh_join;
        self.push_cmd(EngineCommand::Dial {
            link_id: l.id,
            transport,
            url: Self::dial_url_for(&l.url, transport),
        });
        l
    }

    fn handle_token_failure(&mut self, waiter: TokenWaiter, now_ms: u64) {
        match waiter {
            TokenWaiter::InitialJoin => {
                self.force_close(CloseCode::Unauthorized);
            }
            TokenWaiter::Handover => {
                self.abort_handover(now_ms);
            }
            TokenWaiter::Reconnect => self.schedule_reconnect(now_ms),
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    fn start_primary_link(
        &mut self,
        url: String,
        on_entrypoint: bool,
        allow_fresh_on_unauth: bool,
        is_fresh_join: bool,
        token: Vec<u8>,
        now_ms: u64,
    ) {
        if let Some(old) = self.primary.take() {
            self.clear_tunneled_for(old.id);
            self.push_cmd(EngineCommand::CloseLink { link_id: old.id });
        }
        if is_fresh_join {
            if let Some(p) = self.preconnect.take() {
                if p.url == url && now_ms < p.expires_at_ms {
                    let mut link = Link::new(
                        p.id,
                        LinkRole::Primary,
                        p.transport,
                        p.fallback,
                        p.url,
                        on_entrypoint,
                        allow_fresh_on_unauth,
                        now_ms.saturating_add(self.cfg.attach_timeout_ms),
                        p.dialed_at_ms,
                        token,
                    );
                    link.is_fresh_join = true;
                    let pid = link.id;
                    let already_connected = p.connected;
                    self.primary = Some(link);
                    if already_connected {
                        self.on_link_connected(pid, now_ms);
                    }
                    return;
                }
                self.push_cmd(EngineCommand::CloseLink { link_id: p.id });
            }
        }
        let (first, rest) = self.transport_chain(&url);
        let id = self.alloc_link_id();
        let mut link = Link::new(
            id,
            LinkRole::Primary,
            first,
            rest,
            url.clone(),
            on_entrypoint,
            allow_fresh_on_unauth,
            now_ms.saturating_add(self.cfg.attach_timeout_ms),
            now_ms,
            token,
        );
        link.is_fresh_join = is_fresh_join;
        self.primary = Some(link);
        self.push_cmd(EngineCommand::Dial {
            link_id: id,
            transport: first,
            url: Self::dial_url_for(&url, first),
        });
    }

    fn start_candidate_link(
        &mut self,
        url: String,
        allow_fresh_on_unauth: bool,
        is_fresh_join: bool,
        token: Vec<u8>,
        deadline_ms: u64,
        now_ms: u64,
    ) {
        if let Some(old) = self.candidate.take() {
            self.clear_tunneled_for(old.id);
            self.push_cmd(EngineCommand::CloseLink { link_id: old.id });
        }
        let (first, rest) = self.transport_chain(&url);
        let id = self.alloc_link_id();
        let mut link = Link::new(
            id,
            LinkRole::Candidate,
            first,
            rest,
            url.clone(),
            false, // Only a reconnect falls back to the entrypoint.
            allow_fresh_on_unauth,
            deadline_ms,
            now_ms,
            token,
        );
        link.is_fresh_join = is_fresh_join;
        self.candidate = Some(link);
        self.push_cmd(EngineCommand::Dial {
            link_id: id,
            transport: first,
            url: Self::dial_url_for(&url, first),
        });
    }

    fn dial_url_for(target: &str, transport: TransportKind) -> String {
        if let Ok(parsed) = parse_connector_target(target, WS_PATH) {
            match transport {
                TransportKind::Ws => parsed.ws_url,
                TransportKind::Quic | TransportKind::Tcp => parsed.host_port,
            }
        } else {
            target.to_string()
        }
    }

    fn send_payload_on(&mut self, link_id: u32, transport: TransportKind, payload: &[u8]) {
        let bytes = match transport {
            TransportKind::Ws => payload.to_vec(),
            TransportKind::Quic | TransportKind::Tcp => {
                let mut framed = Vec::with_capacity(payload.len() + 10);
                if write_varint_frame_into(payload, &mut framed).is_err() {
                    return;
                }
                framed
            }
        };
        self.push_cmd(EngineCommand::SendStream {
            link_id,
            transport,
            bytes,
        });
    }

    fn transport_chain(&self, url: &str) -> (TransportKind, Vec<TransportKind>) {
        let ws_only = parse_connector_target(url, WS_PATH).is_ok_and(|p| p.ws_only);
        if ws_only {
            return (TransportKind::Ws, Vec::new());
        }
        match self.cfg.transport_mode {
            TransportMode::Auto => (
                TransportKind::Quic,
                vec![TransportKind::Tcp, TransportKind::Ws],
            ),
            TransportMode::Quic => (TransportKind::Quic, Vec::new()),
            TransportMode::Tcp => (TransportKind::Tcp, Vec::new()),
            TransportMode::Ws => (TransportKind::Ws, Vec::new()),
        }
    }

    fn request_token(
        &mut self,
        waiter: TokenWaiter,
        link_id: u32,
        reason: &'static str,
        now_ms: u64,
    ) {
        self.next_token_req_id = self.next_token_req_id.wrapping_add(1).max(1);
        let req_id = self.next_token_req_id;
        self.pending_token = Some(PendingToken {
            req_id,
            waiter,
            deadline_ms: now_ms.saturating_add(self.cfg.token_timeout_ms),
        });
        self.push_cmd(EngineCommand::RequestToken {
            req_id,
            link_id,
            reason,
        });
    }

    #[allow(clippy::type_complexity)]
    fn prepare_attach(
        &mut self,
        link_id: u32,
    ) -> Option<(
        LinkRole,
        bool,
        Vec<u8>,
        String,
        TransportKind,
        Vec<Track>,
        u64,
    )> {
        let link = self.link_mut(link_id)?;
        if link.attached {
            return None;
        }
        let role = link.role;
        let is_fresh = link.is_fresh_join;
        let tok = link.attach_token.clone();
        let url = link.url.clone();
        let transport = link.transport;
        Some((
            role,
            is_fresh,
            tok,
            url,
            transport,
            self.tracks.clone(),
            self.tracks_rev,
        ))
    }

    fn emit_media_frame(&mut self, link_id: u32, transport: TransportKind, raw: Vec<u8>) {
        match transport {
            TransportKind::Quic => self.push_cmd(EngineCommand::SendDatagram {
                link_id,
                bytes: raw,
            }),
            TransportKind::Tcp => self.send_payload_on(link_id, transport, &raw),
            TransportKind::Ws => self.push_cmd(EngineCommand::SendStream {
                link_id,
                transport,
                bytes: raw,
            }),
        }
    }

    fn clear_tunneled_for(&mut self, link_id: u32) {
        self.inbound_tunneled.retain(|(id, _)| *id != link_id);
    }

    fn send_flow_on(
        &mut self,
        link_id: u32,
        transport: TransportKind,
        flow: u64,
        payload: &[u8],
    ) -> bool {
        if payload.is_empty() || flow > FLOW_EPHEMERAL {
            return false;
        }
        if !transport.uses_datagrams()
            && (flow > FLOW_STATS
                || (matches!(flow, FLOW_RTP | FLOW_RTCP) && payload.len() > MAX_TUNNEL_MEDIA_FRAME))
        {
            return false;
        }
        let inner_len = 1 + payload.len();
        if transport == TransportKind::Tcp {
            if inner_len > MAX_MESSAGE_BYTES {
                return false;
            }
            let mut bytes = Vec::with_capacity(uvarint_len(inner_len as u64) + inner_len);
            encode_uvarint(inner_len as u64, &mut bytes);
            bytes.push(flow as u8);
            bytes.extend_from_slice(payload);
            self.push_cmd(EngineCommand::SendStream {
                link_id,
                transport,
                bytes,
            });
            return true;
        }
        let mut raw = Vec::with_capacity(inner_len);
        if encode_flow_into(flow, payload, &mut raw).is_err() {
            return false;
        }
        self.emit_media_frame(link_id, transport, raw);
        true
    }

    fn send_flow(&mut self, flow: u64, payload: &[u8]) -> bool {
        let ready = |p: &&Link| p.attached || (flow == FLOW_RTP && p.can_send_rtp());
        let Some(p) = self.primary.as_ref().filter(ready) else {
            return false;
        };
        let (link_id, transport) = (p.id, p.transport);
        if !self.send_flow_on(link_id, transport, flow, payload) {
            return false;
        }
        if flow == FLOW_RTP {
            if let Some((did, dt)) = self.draining.as_mut().and_then(|d| {
                if d.bicast_left > 0
                    && d.link.transport.media_capable()
                    && (d.link.transport.uses_datagrams()
                        || payload.len() <= MAX_TUNNEL_MEDIA_FRAME)
                {
                    d.bicast_left -= 1;
                    Some((d.link.id, d.link.transport))
                } else {
                    None
                }
            }) {
                let _ = self.send_flow_on(did, dt, flow, payload);
            }
        }
        true
    }

    fn attached_primary_id(&self) -> Option<u32> {
        self.primary.as_ref().filter(|p| p.attached).map(|p| p.id)
    }

    fn link_ref(&self, link_id: u32) -> Option<&Link> {
        if self.primary.as_ref().is_some_and(|l| l.id == link_id) {
            self.primary.as_ref()
        } else if self.candidate.as_ref().is_some_and(|l| l.id == link_id) {
            self.candidate.as_ref()
        } else if self.draining.as_ref().is_some_and(|d| d.link.id == link_id) {
            self.draining.as_ref().map(|d| &d.link)
        } else {
            None
        }
    }

    fn link_mut(&mut self, link_id: u32) -> Option<&mut Link> {
        if self.primary.as_ref().is_some_and(|l| l.id == link_id) {
            self.primary.as_mut()
        } else if self.candidate.as_ref().is_some_and(|l| l.id == link_id) {
            self.candidate.as_mut()
        } else if self.draining.as_ref().is_some_and(|d| d.link.id == link_id) {
            self.draining.as_mut().map(|d| &mut d.link)
        } else {
            None
        }
    }

    fn alloc_link_id(&mut self) -> u32 {
        self.next_link_id = self.next_link_id.wrapping_add(1).max(1);
        self.next_link_id
    }

    fn transition(&mut self, to: ClientState) {
        let from = self.state;
        if !valid_client_transition(from, to) {
            return;
        }
        self.state = to;
        self.push_event(EngineEvent::ConnectionState { from, to });
    }

    fn finish_close(&mut self, code: CloseCode) {
        self.close_preconnect();
        if let Some(c) = self.candidate.take() {
            self.push_cmd(EngineCommand::CloseLink { link_id: c.id });
        }
        self.retire_draining(false);
        self.handover = None;
        self.reconnect = None;
        self.pending_token = None;
        self.inbound_tunneled.clear();
        let prev = self.state;
        if prev != ClientState::Closed {
            self.state = ClientState::Closed;
            self.push_event(EngineEvent::ConnectionState {
                from: prev,
                to: ClientState::Closed,
            });
        }
        if !self.closed_emitted {
            self.closed_emitted = true;
            self.push_event(EngineEvent::Closed(code));
        }
    }

    fn push_cmd(&mut self, cmd: EngineCommand) {
        if let EngineCommand::CloseLink { link_id } = cmd {
            if self
                .commands
                .iter()
                .any(|c| matches!(c, EngineCommand::Dial { link_id: id, .. } if *id == link_id))
            {
                self.commands.retain(|c| c.link_id() != link_id);
                return;
            }
        }
        if self.commands.len() >= MAX_QUEUED_COMMANDS {
            if cmd.is_droppable() {
                return;
            }
            let is_close = matches!(cmd, EngineCommand::CloseLink { .. });
            let victim = self
                .commands
                .iter()
                .position(EngineCommand::is_droppable)
                .or_else(|| {
                    is_close.then(|| {
                        self.commands
                            .iter()
                            .position(|c| !matches!(c, EngineCommand::CloseLink { .. }))
                    })?
                });
            let Some(pos) = victim else {
                return;
            };
            let _ = self.commands.remove(pos);
        }
        self.commands.push_back(cmd);
    }

    fn push_event(&mut self, ev: EngineEvent) {
        if self.events.len() >= MAX_QUEUED_EVENTS {
            if matches!(ev, EngineEvent::CustomEvent(_)) {
                return;
            }
            let mut best: Option<(usize, u8)> = None;
            for (idx, existing) in self.events.iter().enumerate() {
                let Some(rank) = event_eviction_rank(existing) else {
                    continue;
                };
                if best.is_none_or(|(_, best_rank)| rank < best_rank) {
                    best = Some((idx, rank));
                    if rank == 0 {
                        break;
                    }
                }
            }
            let pos = if let Some((pos, _)) = best {
                pos
            } else if matches!(ev, EngineEvent::Closed(_)) {
                let Some(pos) = self
                    .events
                    .iter()
                    .position(|e| !matches!(e, EngineEvent::Closed(_)))
                else {
                    return;
                };
                pos
            } else {
                return;
            };
            let _ = self.events.remove(pos);
        }
        self.events.push_back(ev);
    }
}

fn event_eviction_rank(ev: &EngineEvent) -> Option<u8> {
    match ev {
        EngineEvent::CustomEvent(_) => Some(0),
        EngineEvent::CallState { snapshot: None, .. } => Some(1),
        EngineEvent::CallState {
            snapshot: Some(_), ..
        } => Some(2),
        EngineEvent::Error { .. } => Some(3),
        EngineEvent::Attached(_)
        | EngineEvent::SessionUpdate(_)
        | EngineEvent::ConnectionState { .. }
        | EngineEvent::Closed(_) => None,
    }
}

fn decode_link_frame(
    uses_datagrams: bool,
    is_attached_media: bool,
    frag_assembler: &mut WireFragmentAssembler,
    inbound_tunneled: &mut VecDeque<(u32, Vec<u8>)>,
    link_id: u32,
    frame: &[u8],
) -> Result<Option<SfuEvent>, (&'static str, SignalError)> {
    if !uses_datagrams && !frame.is_empty() && frame[0] < 0x08 {
        if is_attached_media {
            push_tunneled_into(inbound_tunneled, link_id, frame);
        }
        return Ok(None);
    }
    if frame.first() == Some(&FRAME_FRAGMENT) {
        if uses_datagrams {
            return Err((
                "event_decode_failed",
                SignalError::Invalid("fragment frame not allowed on quic"),
            ));
        }
        return match frag_assembler.push(&frame[1..]) {
            Ok(None) => Ok(None),
            Ok(Some(full)) => {
                if full.first() != Some(&FRAME_SERVER_EVENT) {
                    Err((
                        "event_decode_failed",
                        SignalError::Invalid("invalid fragmented frame type"),
                    ))
                } else {
                    match decode_custom_event(&full[1..], true) {
                        Ok(ev) => Ok(Some(SfuEvent::CustomEvent(ev))),
                        Err(e) => Err(("event_decode_failed", e)),
                    }
                }
            }
            Err(_) => Err((
                "event_decode_failed",
                SignalError::Invalid("invalid fragment frame"),
            )),
        };
    }
    match SfuEvent::decode(frame) {
        Ok(Some(SfuEvent::CustomEvent(ev))) if ev.data.len() > MAX_CUSTOM_EVENT_SINGLE_DATA => {
            Err((
                "event_decode_failed",
                SignalError::Invalid("single-frame custom event exceeds 4 KiB"),
            ))
        }
        Ok(Some(ev)) => Ok(Some(ev)),
        Ok(None) => Ok(None),
        Err(e) => Err(("event_decode_failed", SignalError::Proto(e))),
    }
}

fn push_tunneled_into(queue: &mut VecDeque<(u32, Vec<u8>)>, link_id: u32, frame: &[u8]) {
    if frame.len() < 2
        || frame[0] > FLOW_EPHEMERAL as u8
        || frame.len() - 1 > MAX_TUNNEL_MEDIA_FRAME
    {
        return;
    }
    if queue.len() >= MAX_INBOUND_TUNNELED {
        if frame[0] == FLOW_EPHEMERAL as u8 {
            return;
        }
        let Some(pos) = queue
            .iter()
            .position(|(_, f)| f[0] == FLOW_EPHEMERAL as u8)
            .or_else(|| queue.iter().position(|(_, f)| f[0] == FLOW_RTP as u8))
        else {
            return;
        };
        let _ = queue.remove(pos);
    }
    queue.push_back((link_id, frame.to_vec()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{
        GoAwayReason, InboundTracks, Migrate, Participant, TrackList, TrackType,
        MAX_CUSTOM_EVENT_DATA,
    };
    use crate::wire::write_varint_frame_into;

    fn test_cfg() -> EngineConfig {
        EngineConfig {
            url: "wss://sfu-a.example/signal/v2".into(),
            call_cid: "default:call-1".into(),
            ..Default::default()
        }
    }

    fn encode_event_frame(ev: &SfuEvent) -> Vec<u8> {
        let mut body = Vec::new();
        ev.encode_into(&mut body);
        let mut frame = Vec::new();
        write_varint_frame_into(&body, &mut frame).unwrap();
        frame
    }

    fn decode_req(bytes: &[u8]) -> SfuRequest {
        let mut r = VarintFrameReader::new();
        r.push(bytes);
        let mut dst = Vec::new();
        assert!(r.next_frame_into(&mut dst).unwrap());
        SfuRequest::decode(&dst).unwrap().unwrap()
    }

    fn attached(epoch: u32, tok: &[u8]) -> SfuEvent {
        SfuEvent::Attached(Attached {
            session_id: alloc::format!("sess-{epoch}"),
            self_participant_id: 1,
            epoch,
            resume_token: tok.to_vec(),
            ..Default::default()
        })
    }

    #[test]
    fn source_close_replaced_during_handover_keeps_candidate_alive() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        assert_eq!(eng.state(), ClientState::Attached);

        // Server sends Migrate to same host.
        let mig = SfuEvent::Migrate(Migrate {
            url: "wss://sfu-a.example/signal/v2".into(),
            resume_token: b"mig1".to_vec(),
            deadline_ms: 2_000,
            reason: GoAwayReason::Rebalance,
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&mig), 30);
        assert_eq!(eng.state(), ClientState::Handover);
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();

        // Source closes with REPLACED while candidate is still attaching.
        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::Close(Close {
                code: CloseCode::Replaced,
            })),
            40,
        );
        assert_eq!(eng.state(), ClientState::Handover);

        // Candidate attaches and wins!
        eng.on_link_connected(c_id, 50);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(c_id, &encode_event_frame(&attached(2, b"r2")), 60);
        assert_eq!(eng.state(), ClientState::Attached);
        assert_eq!(eng.snapshot().epoch, 2);
    }

    #[test]
    fn pre_attached_call_state_is_staged_and_committed_on_attach() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();

        let cs = SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 7,
                user_id: "bob".into(),
                session_id: "sess-bob".into(),
                ..Default::default()
            }],
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&cs), 15);
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        assert_eq!(eng.snapshot().participants.len(), 1);
        assert_eq!(eng.snapshot().version, 1);
    }

    #[test]
    fn resync_closes_link_and_resumes_with_zero_cursor() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let _ = eng.drain_commands();

        // Out-of-order delta (version 5 with no snapshot) triggers ResyncNeeded.
        let gap = SfuEvent::CallState(CallState {
            epoch: 1,
            version: 5,
            is_snapshot: false,
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&gap), 30);
        assert_eq!(eng.state(), ClientState::Reconnecting);
        let cmds = eng.drain_commands();
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == p_id)));
        let r_id = cmds
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(r_id, 40);
        let sent = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { bytes, .. } => Some(bytes),
                _ => None,
            })
            .unwrap();
        match decode_req(&sent) {
            SfuRequest::Attach(a) => match a.mode {
                Some(AttachMode::Resume(r)) => assert_eq!((r.epoch, r.state_version), (0, 0)),
                other => panic!("expected Resume(0,0), got {other:?}"),
            },
            other => panic!("expected Attach, got {other:?}"),
        }
    }

    #[test]
    fn expired_candidate_cannot_win_migration() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let _ = eng.drain_commands();

        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-a.example/signal/v2".into(),
                resume_token: b"m1".to_vec(),
                deadline_ms: 500,
                reason: GoAwayReason::Rebalance,
            })),
            100,
        );
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_id, 200);
        let _ = eng.drain_commands();
        // Attached arrives AFTER deadline (600ms).
        eng.on_link_stream_bytes(c_id, &encode_event_frame(&attached(2, b"r2")), 700);
        assert_eq!(eng.snapshot().epoch, 1);
    }

    #[test]
    fn token_request_id_and_timeout_fencing() {
        let mut cfg = test_cfg();
        cfg.token_timeout_ms = 500;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(None, 100).unwrap();
        let req_id = match eng.drain_commands().remove(0) {
            EngineCommand::RequestToken { req_id, .. } => req_id,
            other => panic!("expected RequestToken, got {other:?}"),
        };
        // Stale req_id ignored.
        assert!(!eng.supply_token(req_id + 99, b"stale".to_vec(), 150));
        assert_eq!(eng.state(), ClientState::Connecting);
        // Timeout closes client cleanly.
        eng.poll_timers(600);
        assert_eq!(eng.state(), ClientState::Closed);
    }

    #[test]
    fn static_token_unauthorized_closes_instead_of_looping() {
        let mut cfg = test_cfg();
        cfg.has_token_provider = false;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::Close(Close {
                code: CloseCode::Unauthorized,
            })),
            20,
        );
        assert_eq!(eng.state(), ClientState::Closed);
    }

    #[test]
    fn reject_e2ee_in_config_and_attached() {
        let mut cfg = test_cfg();
        cfg.e2ee = true;
        assert!(SignalEngine::new(cfg).is_err());

        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let ev = SfuEvent::Attached(Attached {
            session_id: "s1".into(),
            self_participant_id: 1,
            epoch: 1,
            e2ee_enabled: true,
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&ev), 20);
        assert_eq!(eng.state(), ClientState::Closed);
    }

    #[test]
    fn late_publisher_and_1rtt_attach_subscribe_zero_followup() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.subscribe(vec![TrackSubscription {
            session_id: "sess-bob".into(),
            track_type: TrackType::Video,
            rid: "h".into(),
            ..Default::default()
        }])
        .unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let att_bytes = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { bytes, .. } => Some(bytes),
                _ => None,
            })
            .unwrap();
        match decode_req(&att_bytes) {
            SfuRequest::Attach(a) => {
                let s = &a.subscribe.unwrap().subscriptions[0];
                assert_eq!((s.participant_id, s.session_id.as_str()), (0, "sess-bob"));
            }
            other => panic!("expected Attach, got {other:?}"),
        }
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        // Empty snapshot without Bob -> no spurious Subscribe.
        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                ..Default::default()
            })),
            25,
        );
        assert!(eng.drain_commands().is_empty());

        // Delta introduces Bob -> Subscribe((10, 2)).
        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 2,
                is_snapshot: false,
                participants: vec![Participant {
                    participant_id: 10,
                    user_id: "bob".into(),
                    session_id: "sess-bob".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 2,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            })),
            30,
        );
        let sub_bytes = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { bytes, .. } => Some(bytes),
                _ => None,
            })
            .unwrap();
        match decode_req(&sub_bytes) {
            SfuRequest::Subscribe(sub) => {
                assert_eq!(sub.subscriptions.len(), 1);
                assert_eq!(
                    (
                        sub.subscriptions[0].participant_id,
                        sub.subscriptions[0].track_id
                    ),
                    (10, 2)
                );
                assert!(sub.subscriptions[0].session_id.is_empty());
            }
            other => panic!("expected Subscribe, got {other:?}"),
        }

        // Migrate -> Attach.subscribe carries sess-bob; SFU-B binds (42, 7) -> 0 follow-up!
        eng.network_changed(40);
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_id, 50);
        let _ = eng.drain_commands();
        let att_b = SfuEvent::Attached(Attached {
            session_id: "sess-2".into(),
            self_participant_id: 1,
            epoch: 2,
            resume_token: b"r2".to_vec(),
            session_update: Some(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 1,
                        participant_id: 42,
                        track_id: 7,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(c_id, &encode_event_frame(&att_b), 60);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(
            c_id,
            &encode_event_frame(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participants: vec![Participant {
                    participant_id: 42,
                    user_id: "bob".into(),
                    session_id: "sess-bob".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Video,
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            })),
            70,
        );
        assert!(eng
            .drain_commands()
            .into_iter()
            .all(|c| !matches!(c, EngineCommand::SendStream { .. })));
    }

    #[test]
    fn leave_encodes_valid_sfu_close_request() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let _ = eng.drain_commands();

        eng.leave(Some("bye"));
        let sent = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { bytes, .. } => Some(bytes),
                _ => None,
            })
            .expect("expected Close frame on leave");
        match decode_req(&sent) {
            SfuRequest::Close(c) => assert_eq!(c.code, CloseCode::Leave),
            other => panic!("expected Close(Leave), got {other:?}"),
        }
    }

    #[test]
    fn embedded_and_subsequent_session_updates_rotate_resume_token() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let att = SfuEvent::Attached(Attached {
            session_id: "s1".into(),
            self_participant_id: 1,
            epoch: 1,
            resume_token: b"r1".to_vec(),
            session_update: Some(SessionUpdate {
                resume_token: b"r-embedded".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
        let _ = eng.drain_commands();
        eng.on_link_failed(p_id, CloseCode::Unavailable, 30);
        let r_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(r_id, 40);
        let sent = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { bytes, .. } => Some(bytes),
                _ => None,
            })
            .unwrap();
        match decode_req(&sent) {
            SfuRequest::Attach(a) => match a.mode {
                Some(AttachMode::Resume(r)) => assert_eq!(r.token, b"r-embedded"),
                other => panic!("expected Resume(r-embedded), got {other:?}"),
            },
            other => panic!("expected Attach, got {other:?}"),
        }
    }

    #[test]
    fn handover_seed_preserves_use_fresh_into_reconnect() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let _ = eng.drain_commands();

        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-a.example/signal/v2".into(),
                resume_token: b"m1".to_vec(),
                deadline_ms: 500,
                reason: GoAwayReason::Rebalance,
            })),
            100,
        );
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_stream_bytes(
            c_id,
            &encode_event_frame(&SfuEvent::Close(Close {
                code: CloseCode::ResumeExpired,
            })),
            120,
        );
        eng.on_link_failed(p_id, CloseCode::Unavailable, 130);
        eng.poll_timers(650);
        assert!(eng.drain_commands().into_iter().any(|c| matches!(
            c,
            EngineCommand::RequestToken {
                reason: "reconnect_join",
                ..
            }
        )));
    }

    #[test]
    fn expired_candidate_rejected_before_sending_attach() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let _ = eng.drain_commands();

        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-a.example/signal/v2".into(),
                resume_token: b"m1".to_vec(),
                deadline_ms: 200,
                reason: GoAwayReason::Rebalance,
            })),
            100,
        );
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_id, 350);
        let cmds = eng.drain_commands();
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == c_id)));
        assert!(cmds
            .iter()
            .all(|c| !matches!(c, EngineCommand::SendStream { .. })));
    }

    #[test]
    fn classify_datagram_zero_copy_rtp_and_rtcp() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let att = SfuEvent::Attached(Attached {
            session_id: "s1".into(),
            self_participant_id: 1,
            epoch: 1,
            session_update: Some(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 3,
                        participant_id: 10,
                        track_id: 2,
                        ssrc: 0x1122_3344,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
        let _ = eng.drain_commands();

        let mut dg = vec![0x00u8]; // FLOW_RTP
        dg.extend_from_slice(&[
            0x80, 96, 0x00, 0x01, 0, 0, 0, 160, 0x11, 0x22, 0x33, 0x44, 0xaa, 0xbb,
        ]);
        match eng.classify_datagram(p_id, &dg) {
            Some(InboundDatagram::Rtp {
                ssrc,
                payload_type,
                route,
                payload,
                ..
            }) => {
                assert_eq!((ssrc, payload_type), (0x1122_3344, 96));
                assert_eq!(route.unwrap().receiver_id, 3);
                assert_eq!(payload.as_ptr(), dg[1..].as_ptr());
            }
            other => panic!("expected zero-copy Rtp, got {other:?}"),
        }
    }

    #[test]
    fn handover_retires_old_link_with_replaced_or_leave_and_keeps_active_gen() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        assert_eq!(eng.generation(), 0);
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let g1 = eng.generation();
        assert!(g1 > 0);
        let _ = eng.drain_commands();

        // Failed handover must NOT advance active generation().
        eng.network_changed(30);
        let c_fail = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_fail, 40);
        let _ = eng.drain_commands();
        assert_eq!(eng.generation(), g1);
        eng.poll_timers(12_000);
        assert_eq!(eng.generation(), g1);
        let _ = eng.drain_commands();

        // Successful same-session handover sends Close(Replaced) before CloseLink.
        eng.network_changed(12_100);
        let c_same = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_same, 12_110);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(c_same, &encode_event_frame(&attached(1, b"r2")), 12_120);
        let cmds = eng.drain_commands();
        let close_req = cmds
            .iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { link_id, bytes, .. } if *link_id == p_id => {
                    Some(decode_req(bytes))
                }
                _ => None,
            })
            .expect("expected retired-link Close(Replaced)");
        assert!(matches!(
            close_req,
            SfuRequest::Close(Close {
                code: CloseCode::Replaced
            })
        ));
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == p_id)));

        // Different-session handover sends Close(Leave) before CloseLink.
        eng.network_changed(12_200);
        let c_diff = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_diff, 12_210);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(c_diff, &encode_event_frame(&attached(2, b"r3")), 12_220);
        let cmds2 = eng.drain_commands();
        let close_req2 = cmds2
            .iter()
            .find_map(|c| match c {
                EngineCommand::SendStream { link_id, bytes, .. } if *link_id == c_same => {
                    Some(decode_req(bytes))
                }
                _ => None,
            })
            .expect("expected retired-link Close(Leave)");
        assert!(matches!(
            close_req2,
            SfuRequest::Close(Close {
                code: CloseCode::Leave
            })
        ));
    }

    #[test]
    fn terminal_source_close_and_stats_dedup_and_per_frame_decode() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        // Connected link must NOT be killed by 2s dial timer.
        eng.poll_timers(3_000);
        assert_eq!(eng.state(), ClientState::Connecting);
        assert!(eng.drain_commands().is_empty());

        // Batch valid Attached + malformed trailing frame: Attached commits first!
        let mut batch = encode_event_frame(&attached(1, b"r1"));
        batch.extend_from_slice(&[0x03, 0x07, 0xff, 0xff]); // invalid proto frame
        eng.on_link_stream_bytes(p_id, &batch, 3_010);
        assert_eq!(eng.snapshot().epoch, 1);
        let _ = eng.drain_commands();

        // Re-join cleanly to verify terminal source close during handover & StatsGate.
        let mut eng2 = SignalEngine::new(test_cfg()).unwrap();
        eng2.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p2 = match eng2.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng2.on_link_connected(p2, 10);
        let _ = eng2.drain_commands();
        eng2.on_link_stream_bytes(p2, &encode_event_frame(&attached(1, b"r1")), 20);
        // Duplicate Attached is ignored.
        let _ = eng2.drain_events();
        eng2.on_link_stream_bytes(p2, &encode_event_frame(&attached(9, b"r9")), 25);
        assert_eq!(eng2.snapshot().epoch, 1);
        assert!(eng2.drain_events().is_empty());

        // StatsGate drops duplicate/older FLOW_STATS reports.
        let mut qst = vec![FLOW_STATS as u8];
        encode_stats_report(5, false, &[], AudioHealthStats::default(), &mut qst).unwrap();
        assert!(matches!(
            eng2.classify_datagram(p2, &qst),
            Some(InboundDatagram::Stats { seq: 5, .. })
        ));
        assert!(eng2.classify_datagram(p2, &qst).is_none());

        // Terminal source close (Kicked) during handover closes client immediately.
        eng2.network_changed(30);
        let _ = eng2.drain_commands();
        eng2.on_link_stream_bytes(
            p2,
            &encode_event_frame(&SfuEvent::Close(Close {
                code: CloseCode::Kicked,
            })),
            40,
        );
        assert_eq!(eng2.state(), ClientState::Closed);
    }

    #[test]
    fn network_changed_wakes_reconnect_and_migrate_supersedes_handover() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&attached(1, b"r1")), 20);
        let _ = eng.drain_commands();

        // Server Migrate supersedes an in-flight handover.
        eng.network_changed(30);
        let c1 = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_stream_bytes(
            p_id,
            &encode_event_frame(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-a.example/signal/v2".into(),
                resume_token: b"m-new".to_vec(),
                deadline_ms: 2_000,
                reason: GoAwayReason::Rebalance,
            })),
            40,
        );
        let cmds = eng.drain_commands();
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == c1)));
        let c2 = cmds
            .iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } if *link_id != c1 => Some(*link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c2, 42);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(c2, &encode_event_frame(&attached(2, b"r2")), 44);
        let _ = eng.drain_commands();

        // Reconnect backoff wakes immediately on network_changed().
        eng.on_link_failed(c2, CloseCode::Unavailable, 50);
        let r1 = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(r1, 55);
        let _ = eng.drain_commands();
        eng.on_link_failed(r1, CloseCode::Unavailable, 60);
        assert!(eng.drain_commands().is_empty());
        // Walk onto 5G -> wakes immediately without waiting for backoff timer!
        eng.network_changed(65);
        assert!(eng
            .drain_commands()
            .into_iter()
            .any(|c| matches!(c, EngineCommand::Dial { .. })));
    }

    #[test]
    fn tcp_and_ws_tunnel_outbound_and_inbound_media() {
        assert!(TransportKind::Quic.media_capable());
        assert!(TransportKind::Tcp.media_capable());
        assert!(TransportKind::Ws.media_capable());
        assert!(TransportKind::Quic.uses_datagrams());
        assert!(!TransportKind::Tcp.uses_datagrams());
        assert!(!TransportKind::Ws.uses_datagrams());

        let rtp_pkt = [
            0x80u8, 96, 0x00, 0x07, 0, 0, 0, 160, 0x11, 0x22, 0x33, 0x44, 0xde, 0xad,
        ];
        let rtcp_pkt = [0x80u8, 200, 0x00, 0x01, 0x11, 0x22, 0x33, 0x44];

        // --- TCP ---
        let mut tcp_cfg = test_cfg();
        tcp_cfg.transport_mode = TransportMode::Tcp;
        let mut eng = SignalEngine::new(tcp_cfg).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial {
                link_id, transport, ..
            } => {
                assert_eq!(transport, TransportKind::Tcp);
                link_id
            }
            other => panic!("expected TCP Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let att = SfuEvent::Attached(Attached {
            session_id: "s-tcp".into(),
            self_participant_id: 1,
            epoch: 1,
            resume_token: b"r1".to_vec(),
            session_update: Some(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 9,
                        participant_id: 10,
                        track_id: 2,
                        ssrc: 0x1122_3344,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
        assert!(eng.media_capable());
        assert!(eng
            .drain_events()
            .into_iter()
            .any(|e| matches!(e, EngineEvent::Attached(i) if i.media_capable)));
        let _ = eng.drain_commands();

        // Outbound RTP/RTCP/QST1 are varint-prefixed SendStream commands on TCP.
        assert!(eng.send_rtp(&rtp_pkt));
        assert!(eng.send_rtp(&vec![0x80u8; MAX_TUNNEL_MEDIA_FRAME]));
        assert!(!eng.send_rtp(&vec![0x80u8; MAX_TUNNEL_MEDIA_FRAME + 1]));
        assert!(eng.send_rtcp(&rtcp_pkt));
        eng.send_stats(1, false, &[], AudioHealthStats::default())
            .unwrap();

        let mut enc_buf = Vec::new();
        assert_eq!(eng.encode_rtp_into(&rtp_pkt, &mut enc_buf), Some(p_id));
        assert_eq!(enc_buf[0], FLOW_RTP as u8);
        assert_eq!(eng.encode_rtcp_into(&rtcp_pkt, &mut enc_buf), Some(p_id));
        assert_eq!(enc_buf[0], FLOW_RTCP as u8);
        assert_eq!(
            eng.encode_stats_into(2, false, &[], AudioHealthStats::default(), &mut enc_buf)
                .unwrap(),
            p_id
        );
        assert_eq!(enc_buf[0], FLOW_STATS as u8);

        let cmds = eng.drain_commands();
        assert_eq!(cmds.len(), 4);
        let mut r = VarintFrameReader::new();
        let mut dst = Vec::new();
        for (i, c) in cmds.into_iter().enumerate() {
            let EngineCommand::SendStream {
                link_id,
                transport,
                bytes,
            } = c
            else {
                panic!("expected SendStream, got {c:?}");
            };
            assert_eq!((link_id, transport), (p_id, TransportKind::Tcp));
            r.push(&bytes);
            assert!(r.next_frame_into(&mut dst).unwrap());
            match i {
                0 => {
                    assert_eq!(dst[0], FLOW_RTP as u8);
                    assert_eq!(&dst[1..], &rtp_pkt);
                }
                1 => {
                    assert_eq!(dst[0], FLOW_RTP as u8);
                    assert_eq!(dst.len() - 1, MAX_TUNNEL_MEDIA_FRAME);
                }
                2 => {
                    assert_eq!(dst[0], FLOW_RTCP as u8);
                    assert_eq!(&dst[1..], &rtcp_pkt);
                }
                3 => {
                    assert_eq!(dst[0], FLOW_STATS as u8);
                    assert_eq!(decode_stats_report(&dst[1..]).unwrap().0, 1);
                }
                _ => unreachable!(),
            }
        }

        // Inbound TCP stream: RTP, RTCP, QST1, oversize RTP, CustomEvent.
        // Unknown flow bytes 0x04..=0x07 are rejected explicitly (see dedicated test).
        let mut stream = Vec::new();
        let mut raw = Vec::new();
        let mut framed = Vec::new();
        let mut push_frame = |payload: &[u8]| {
            write_varint_frame_into(payload, &mut framed).unwrap();
            stream.extend_from_slice(&framed);
        };
        raw.push(FLOW_RTP as u8);
        raw.extend_from_slice(&rtp_pkt);
        push_frame(&raw);
        raw.clear();
        raw.push(FLOW_RTCP as u8);
        raw.extend_from_slice(&rtcp_pkt);
        push_frame(&raw);
        raw.clear();
        raw.push(FLOW_STATS as u8);
        encode_stats_report(7, true, &[], AudioHealthStats::default(), &mut raw).unwrap();
        push_frame(&raw);
        raw.clear();
        raw.push(FLOW_RTP as u8);
        raw.extend(core::iter::repeat_n(0x80u8, MAX_TUNNEL_MEDIA_FRAME + 1));
        push_frame(&raw);
        stream.extend_from_slice(&encode_event_frame(&SfuEvent::CustomEvent(CustomEvent {
            name: "tcp.ping".into(),
            data: b"ok".to_vec(),
        })));

        eng.on_link_stream_bytes(p_id, &stream, 30);
        assert_eq!(eng.state(), ClientState::Attached);
        assert!(eng
            .drain_events()
            .into_iter()
            .any(|e| matches!(e, EngineEvent::CustomEvent(ev) if ev.name == "tcp.ping")));

        let (id0, f0) = eng.pop_tunneled_datagram().unwrap();
        assert_eq!(id0, p_id);
        assert!(matches!(
            eng.classify_datagram(id0, &f0),
            Some(InboundDatagram::Rtp {
                ssrc: 0x1122_3344,
                route: Some(r),
                ..
            }) if r.receiver_id == 9
        ));
        let (id1, f1) = eng.pop_tunneled_datagram().unwrap();
        assert!(matches!(
            eng.classify_datagram(id1, &f1),
            Some(InboundDatagram::Rtcp { .. })
        ));
        let (id2, f2) = eng.pop_tunneled_datagram().unwrap();
        assert!(matches!(
            eng.classify_datagram(id2, &f2),
            Some(InboundDatagram::Stats {
                seq: 7,
                is_final: true,
                ..
            })
        ));
        assert!(eng.pop_tunneled_datagram().is_none());

        // Queue cap 256 drops oldest; link failure clears queued tunneled entries.
        let mut rtp_frame = vec![FLOW_RTP as u8];
        rtp_frame.extend_from_slice(&rtp_pkt);
        for seq in 0u16..(MAX_INBOUND_TUNNELED as u16 + 6) {
            rtp_frame[3] = (seq >> 8) as u8;
            rtp_frame[4] = seq as u8;
            write_varint_frame_into(&rtp_frame, &mut framed).unwrap();
            eng.on_link_stream_bytes(p_id, &framed, 40);
        }
        let mut count = 0;
        let mut first_seq = None;
        while let Some((_, f)) = eng.pop_tunneled_datagram() {
            if first_seq.is_none() {
                first_seq = Some(u16::from_be_bytes([f[3], f[4]]));
            }
            count += 1;
        }
        assert_eq!((count, first_seq), (MAX_INBOUND_TUNNELED, Some(6)));

        write_varint_frame_into(&rtp_frame, &mut framed).unwrap();
        eng.on_link_stream_bytes(p_id, &framed, 45);
        eng.on_link_failed(p_id, CloseCode::Unavailable, 50);
        assert!(eng.pop_tunneled_datagram().is_none());

        // --- WS ---
        let mut ws_cfg = test_cfg();
        ws_cfg.transport_mode = TransportMode::Ws;
        let mut ws = SignalEngine::new(ws_cfg).unwrap();
        ws.join(Some(b"jwt".to_vec()), 0).unwrap();
        let w_id = match ws.drain_commands().remove(0) {
            EngineCommand::Dial {
                link_id, transport, ..
            } => {
                assert_eq!(transport, TransportKind::Ws);
                link_id
            }
            other => panic!("expected WS Dial, got {other:?}"),
        };
        ws.on_link_connected(w_id, 10);
        let _ = ws.drain_commands();
        let mut att_raw = Vec::new();
        attached(1, b"rw").encode_into(&mut att_raw);
        ws.on_link_message(w_id, &att_raw, 20);
        assert!(ws.media_capable());
        let _ = ws.drain_commands();

        assert!(ws.send_rtp(&rtp_pkt));
        let ws_cmd = ws.drain_commands().remove(0);
        match ws_cmd {
            EngineCommand::SendStream {
                link_id,
                transport,
                bytes,
            } => {
                assert_eq!((link_id, transport), (w_id, TransportKind::Ws));
                assert_eq!(bytes[0], FLOW_RTP as u8);
                assert_eq!(&bytes[1..], &rtp_pkt);
            }
            other => panic!("expected raw WS SendStream, got {other:?}"),
        }

        // Inbound WS message-framed: RTP queued, CustomEvent decoded.
        // Unknown flow bytes 0x04..=0x07 are rejected explicitly (see dedicated test).
        let mut ws_rtp = vec![FLOW_RTP as u8];
        ws_rtp.extend_from_slice(&rtp_pkt);
        ws.on_link_message(w_id, &ws_rtp, 26);
        let mut ce_raw = Vec::new();
        SfuEvent::CustomEvent(CustomEvent {
            name: "ws.ping".into(),
            data: b"ok".to_vec(),
        })
        .encode_into(&mut ce_raw);
        ws.on_link_message(w_id, &ce_raw, 27);
        assert_eq!(ws.state(), ClientState::Attached);
        assert!(ws
            .drain_events()
            .into_iter()
            .any(|e| matches!(e, EngineEvent::CustomEvent(ev) if ev.name == "ws.ping")));
        let (wid, wf) = ws.pop_tunneled_datagram().unwrap();
        assert_eq!(wid, w_id);
        assert!(matches!(
            ws.classify_datagram(wid, &wf),
            Some(InboundDatagram::Rtp { .. })
        ));
        assert!(ws.pop_tunneled_datagram().is_none());
    }

    #[test]
    fn custom_event_reliable_unreliable_and_bounds() {
        for mode in [TransportMode::Quic, TransportMode::Tcp, TransportMode::Ws] {
            let mut cfg = test_cfg();
            cfg.transport_mode = mode;
            let mut eng = SignalEngine::new(cfg).unwrap();
            assert!(eng.send_event("ev", b"early", true).is_err());
            eng.join(Some(b"jwt".to_vec()), 0).unwrap();
            let (link_id, transport) = match eng.drain_commands().remove(0) {
                EngineCommand::Dial {
                    link_id, transport, ..
                } => (link_id, transport),
                other => panic!("expected Dial, got {other:?}"),
            };
            eng.on_link_connected(link_id, 1);
            let _ = eng.drain_commands();
            match transport {
                TransportKind::Ws => {
                    let mut raw = Vec::new();
                    attached(1, b"r").encode_into(&mut raw);
                    eng.on_link_message(link_id, &raw, 2);
                }
                _ => eng.on_link_stream_bytes(link_id, &encode_event_frame(&attached(1, b"r")), 2),
            }
            let _ = eng.drain_events();
            let _ = eng.drain_commands();

            // Bounds checks.
            assert!(matches!(
                eng.send_event("", b"x", true),
                Err(SignalError::Invalid(_))
            ));
            assert!(matches!(
                eng.send_event(&"n".repeat(65), b"x", false),
                Err(SignalError::Invalid(_))
            ));
            assert!(matches!(
                eng.send_event("ok", &vec![1u8; 1101], false),
                Err(SignalError::Invalid(_))
            ));
            assert!(matches!(
                eng.send_event("ok", &vec![1u8; MAX_CUSTOM_EVENT_DATA + 1], true),
                Err(SignalError::Invalid(_))
            ));

            // Outbound reliable (<= 4 KiB) + unreliable (FLOW_EPHEMERAL raw).
            eng.send_event("rel", b"abc", true).unwrap();
            eng.send_event("unrel", b"xyz", false).unwrap();
            let cmds = eng.drain_commands();
            assert_eq!(cmds.len(), 2);

            let decode_req = |cmd: EngineCommand| -> (bool, SfuRequest) {
                match cmd {
                    EngineCommand::SendDatagram { bytes, .. } => {
                        let (flow, body) = decode_flow(&bytes).unwrap();
                        assert_eq!(flow, FLOW_EPHEMERAL);
                        (
                            false,
                            SfuRequest::CustomEvent(decode_custom_event(body, false).unwrap()),
                        )
                    }
                    EngineCommand::SendStream {
                        transport: TransportKind::Ws,
                        bytes,
                        ..
                    } => {
                        if bytes[0] == FLOW_EPHEMERAL as u8 {
                            (
                                false,
                                SfuRequest::CustomEvent(
                                    decode_custom_event(&bytes[1..], false).unwrap(),
                                ),
                            )
                        } else {
                            (true, SfuRequest::decode(&bytes).unwrap().unwrap())
                        }
                    }
                    EngineCommand::SendStream { bytes, .. } => {
                        let mut r = VarintFrameReader::new();
                        let mut out = Vec::new();
                        r.push(&bytes);
                        assert!(r.next_frame_into(&mut out).unwrap());
                        if out[0] == FLOW_EPHEMERAL as u8 {
                            (
                                false,
                                SfuRequest::CustomEvent(
                                    decode_custom_event(&out[1..], false).unwrap(),
                                ),
                            )
                        } else {
                            (true, SfuRequest::decode(&out).unwrap().unwrap())
                        }
                    }
                    other => panic!("unexpected cmd: {other:?}"),
                }
            };
            assert_eq!(
                decode_req(cmds[0].clone()),
                (
                    true,
                    SfuRequest::CustomEvent(CustomEvent {
                        name: "rel".into(),
                        data: b"abc".to_vec(),
                    })
                )
            );
            assert_eq!(
                decode_req(cmds[1].clone()),
                (
                    false,
                    SfuRequest::CustomEvent(CustomEvent {
                        name: "unrel".into(),
                        data: b"xyz".to_vec(),
                    })
                )
            );

            // Inbound reliable CustomEvent.
            let rel_ev = CustomEvent {
                name: "srv.rel".into(),
                data: b"123".to_vec(),
            };
            let mut rel_raw = Vec::new();
            SfuEvent::CustomEvent(rel_ev.clone()).encode_into(&mut rel_raw);
            match transport {
                TransportKind::Ws => {
                    eng.on_link_message(link_id, &rel_raw, 3);
                }
                _ => {
                    let mut framed = Vec::new();
                    write_varint_frame_into(&rel_raw, &mut framed).unwrap();
                    eng.on_link_stream_bytes(link_id, &framed, 3);
                }
            }
            let rel_evs: Vec<_> = eng
                .drain_events()
                .into_iter()
                .filter_map(|e| match e {
                    EngineEvent::CustomEvent(ev) => Some(ev),
                    _ => None,
                })
                .collect();
            assert_eq!(rel_evs, vec![rel_ev]);

            // Inbound FLOW_EPHEMERAL CustomEvent + reserved 0x04..=0x07 ignored.
            let eph_ev = CustomEvent {
                name: "srv.eph".into(),
                data: b"456".to_vec(),
            };
            let mut eph_payload = Vec::new();
            encode_custom_event_payload_into(&eph_ev.name, &eph_ev.data, false, &mut eph_payload)
                .unwrap();
            let mut eph_frame = Vec::with_capacity(1 + eph_payload.len());
            eph_frame.push(FLOW_EPHEMERAL as u8);
            eph_frame.extend_from_slice(&eph_payload);

            match transport {
                TransportKind::Quic => {
                    assert!(matches!(
                        eng.classify_datagram(link_id, &eph_frame),
                        Some(InboundDatagram::CustomEvent { event, .. }) if event == eph_ev
                    ));
                    for rsv in 0x04u8..=0x07 {
                        assert!(eng.classify_datagram(link_id, &[rsv, 1, 2]).is_none());
                    }
                }
                TransportKind::Tcp => {
                    let mut framed = Vec::new();
                    write_varint_frame_into(&eph_frame, &mut framed).unwrap();
                    eng.on_link_stream_bytes(link_id, &framed, 4);
                    let (id0, f0) = eng.pop_tunneled_datagram().unwrap();
                    assert!(matches!(
                        eng.classify_datagram(id0, &f0),
                        Some(InboundDatagram::CustomEvent { event, .. }) if event == eph_ev
                    ));
                    assert!(eng.pop_tunneled_datagram().is_none());
                }
                TransportKind::Ws => {
                    eng.on_link_message(link_id, &eph_frame, 4);
                    let (id0, f0) = eng.pop_tunneled_datagram().unwrap();
                    assert!(matches!(
                        eng.classify_datagram(id0, &f0),
                        Some(InboundDatagram::CustomEvent { event, .. }) if event == eph_ev
                    ));
                    assert!(eng.pop_tunneled_datagram().is_none());
                }
            }
            let evs = eng.drain_events();
            assert!(evs
                .iter()
                .any(|e| matches!(e, EngineEvent::CustomEvent(ev) if ev == &eph_ev)));

            // Large reliable CustomEvent (> 4 KiB): QUIC uni-stream vs TCP/WSS 0x30 fragments.
            let big_data: Vec<u8> = (0..(48 * 1024)).map(|i| (i * 31) as u8).collect();
            eng.send_event("big.ev", &big_data, true).unwrap();
            let big_cmds = eng.drain_commands();
            match transport {
                TransportKind::Quic => {
                    assert_eq!(big_cmds.len(), 1);
                    match &big_cmds[0] {
                        EngineCommand::SendUniStream { link_id: id, bytes } => {
                            assert_eq!(*id, link_id);
                            assert_eq!(bytes[0], FRAME_CLIENT_EVENT);
                            let dec = decode_custom_event(&bytes[1..], true).unwrap();
                            assert_eq!(dec.name, "big.ev");
                            assert_eq!(dec.data, big_data);
                        }
                        other => panic!("expected SendUniStream, got {other:?}"),
                    }
                    // Inbound uni-stream echo.
                    let mut uni_in = Vec::new();
                    encode_custom_event_into(
                        FRAME_SERVER_EVENT,
                        "big.echo",
                        &big_data,
                        &mut uni_in,
                    )
                    .unwrap();
                    eng.on_link_uni_frame(link_id, &uni_in, 5);
                    let got: Vec<_> = eng
                        .drain_events()
                        .into_iter()
                        .filter_map(|e| match e {
                            EngineEvent::CustomEvent(ev) => Some(ev),
                            _ => None,
                        })
                        .collect();
                    assert_eq!(got.len(), 1);
                    assert_eq!(got[0].name, "big.echo");
                    assert_eq!(got[0].data, big_data);
                }
                TransportKind::Tcp | TransportKind::Ws => {
                    assert!(big_cmds.len() > 1, "expected 0x30 fragments");
                    let mut cli_asm = WireFragmentAssembler::new(
                        MAX_UNI_STREAM_MESSAGE_BYTES,
                        FRAME_CLIENT_EVENT,
                    );
                    let mut done = None;
                    for cmd in big_cmds {
                        let EngineCommand::SendStream { bytes, .. } = cmd else {
                            panic!("expected SendStream fragment");
                        };
                        let raw_frag = if transport == TransportKind::Ws {
                            bytes
                        } else {
                            let mut r = VarintFrameReader::new();
                            let mut out = Vec::new();
                            r.push(&bytes);
                            assert!(r.next_frame_into(&mut out).unwrap());
                            out
                        };
                        assert_eq!(raw_frag[0], FRAME_FRAGMENT);
                        if let Some(full) = cli_asm.push(&raw_frag[1..]).unwrap() {
                            done = Some(full);
                        }
                    }
                    let full = done.expect("fragment reassembly complete");
                    assert_eq!(full[0], FRAME_CLIENT_EVENT);
                    let dec = decode_custom_event(&full[1..], true).unwrap();
                    assert_eq!(dec.name, "big.ev");
                    assert_eq!(dec.data, big_data);
                    // Inbound 0x30 fragments echo.
                    let mut srv_raw = Vec::new();
                    encode_custom_event_into(
                        FRAME_SERVER_EVENT,
                        "big.echo",
                        &big_data,
                        &mut srv_raw,
                    )
                    .unwrap();
                    let chunks: Vec<_> = srv_raw.chunks(MAX_TUNNEL_FRAGMENT_PAYLOAD).collect();
                    let mut frag = Vec::new();
                    for (i, ch) in chunks.iter().enumerate() {
                        encode_fragment_into(77, i as u8, i + 1 < chunks.len(), ch, &mut frag);
                        if transport == TransportKind::Ws {
                            eng.on_link_message(link_id, &frag, 6);
                        } else {
                            let mut framed = Vec::new();
                            write_varint_frame_into(&frag, &mut framed).unwrap();
                            eng.on_link_stream_bytes(link_id, &framed, 6);
                        }
                    }
                    let got: Vec<_> = eng
                        .drain_events()
                        .into_iter()
                        .filter_map(|e| match e {
                            EngineEvent::CustomEvent(ev) => Some(ev),
                            _ => None,
                        })
                        .collect();
                    assert_eq!(got.len(), 1);
                    assert_eq!(got[0].name, "big.echo");
                    assert_eq!(got[0].data, big_data);
                }
            }

            // Oversized unreliable CustomEvent (1101 B) rejected on FLOW_EPHEMERAL.
            let mut big_eph = vec![FLOW_EPHEMERAL as u8, 7];
            big_eph.extend_from_slice(b"srv.big");
            big_eph.extend_from_slice(&vec![7u8; 1101]);
            assert!(eng.classify_datagram(link_id, &big_eph).is_none());
        }
    }

    #[test]
    fn tcp_and_ws_rtcp_enforces_tunnel_payload_limit() {
        for mode in [TransportMode::Tcp, TransportMode::Ws] {
            let mut cfg = test_cfg();
            cfg.transport_mode = mode;
            cfg.url = if mode == TransportMode::Tcp {
                "sfu-a.example:4433".into()
            } else {
                "wss://sfu-a.example/signal/v2".into()
            };
            let mut eng = SignalEngine::new(cfg).unwrap();
            eng.join(Some(b"tok".to_vec()), 0).unwrap();
            let p_id = match eng.drain_commands().remove(0) {
                EngineCommand::Dial { link_id, .. } => link_id,
                other => panic!("expected Dial, got {other:?}"),
            };
            eng.on_link_connected(p_id, 10);
            let att = SfuEvent::Attached(Attached {
                session_id: "s-rtcp".into(),
                self_participant_id: 1,
                epoch: 1,
                ..Default::default()
            });
            if mode == TransportMode::Tcp {
                eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
            } else {
                let mut raw = Vec::new();
                att.encode_frame_into(&mut raw).unwrap();
                eng.on_link_message(p_id, &raw, 20);
            }
            let _ = eng.drain_commands();

            let ok_rtcp = vec![0x80u8; MAX_TUNNEL_MEDIA_FRAME];
            let too_big_rtcp = vec![0x80u8; MAX_TUNNEL_MEDIA_FRAME + 1];
            let mut dst = Vec::new();
            assert_eq!(eng.encode_rtcp_into(&ok_rtcp, &mut dst), Some(p_id));
            assert_eq!(eng.encode_rtcp_into(&too_big_rtcp, &mut dst), None);
            assert!(eng.send_rtcp(&ok_rtcp));
            assert!(!eng.send_rtcp(&too_big_rtcp));
            assert_eq!(eng.drain_commands().len(), 1);
        }
    }

    #[test]
    fn subscribe_mixed_resolved_and_future_publisher_sends_immediately() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.join(Some(b"tok".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let mut raw = Vec::new();
        SfuEvent::Attached(Attached {
            session_id: "s-self".into(),
            self_participant_id: 1,
            epoch: 1,
            ..Default::default()
        })
        .encode_frame_into(&mut raw)
        .unwrap();
        eng.on_link_message(p_id, &raw, 20);
        SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participants: vec![Participant {
                participant_id: 2,
                user_id: "alice".into(),
                session_id: "sess-alice".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 7,
                        track_type: TrackType::Audio,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        })
        .encode_frame_into(&mut raw)
        .unwrap();
        eng.on_link_message(p_id, &raw, 21);
        let _ = eng.drain_commands();

        eng.subscribe(vec![
            TrackSubscription {
                session_id: "sess-alice".into(),
                track_type: TrackType::Audio,
                ..Default::default()
            },
            TrackSubscription {
                session_id: "sess-bob".into(),
                track_type: TrackType::Video,
                ..Default::default()
            },
        ])
        .unwrap();

        let cmds = eng.drain_commands();
        assert_eq!(cmds.len(), 1);
        let EngineCommand::SendStream { bytes, .. } = &cmds[0] else {
            panic!("expected SendStream");
        };
        let SfuRequest::Subscribe(sub) = decode_req(bytes) else {
            panic!("expected Subscribe");
        };
        assert_eq!(sub.subscriptions.len(), 1);
        assert_eq!(
            (
                sub.subscriptions[0].participant_id,
                sub.subscriptions[0].track_id
            ),
            (2, 7)
        );
    }

    #[test]
    fn hitless_overlap_routes_old_ssrc_bicasts_and_retires() {
        let mut cfg = test_cfg();
        cfg.handover_overlap_ms = 150;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let SfuEvent::Attached(mut att1) = attached(1, b"r1") else {
            panic!("expected Attached");
        };
        att1.session_id = "sess-alice".into();
        att1.session_update = Some(SessionUpdate {
            inbound_tracks: Some(crate::proto::InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 7,
                    ssrc: 0x1111,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&SfuEvent::Attached(att1)), 20);
        let _ = eng.drain_commands();

        // Trigger same-session handover; new link rebinds Bob to SSRC 0x2222.
        eng.network_changed(30);
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_id, 40);
        let _ = eng.drain_commands();
        let SfuEvent::Attached(mut att2) = attached(2, b"r2") else {
            panic!("expected Attached");
        };
        att2.session_id = "sess-alice".into();
        att2.session_update = Some(SessionUpdate {
            inbound_tracks: Some(crate::proto::InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 9,
                    track_id: 7,
                    ssrc: 0x2222,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(c_id, &encode_event_frame(&SfuEvent::Attached(att2)), 50);
        // Old link must NOT be closed yet during overlap.
        let cmds = eng.drain_commands();
        assert!(!cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == p_id)));

        // Uplink bicast: first 8 RTP packets (~160ms @ 20ms) hit both c_id and p_id; 9..10 hit only c_id.
        let make_rtp = |seq: u16, ssrc: u32| -> Vec<u8> {
            let mut b = vec![0u8; 22];
            b[0] = 0x80;
            b[1] = 111;
            b[2..4].copy_from_slice(&seq.to_be_bytes());
            b[4..8].copy_from_slice(&(seq as u32 * 960).to_be_bytes());
            b[8..12].copy_from_slice(&ssrc.to_be_bytes());
            b
        };
        for seq in 1u16..=10 {
            assert!(eng.send_rtp(&make_rtp(seq, 0xAAAA)));
        }
        let dgs: Vec<u32> = eng
            .drain_commands()
            .into_iter()
            .filter_map(|c| match c {
                EngineCommand::SendDatagram { link_id, .. } => Some(link_id),
                _ => None,
            })
            .collect();
        assert_eq!(dgs.iter().filter(|&&id| id == p_id).count(), 8);
        assert_eq!(dgs.iter().filter(|&&id| id == c_id).count(), 10);

        // Downlink overlap: old SSRC 0x1111 on p_id resolves via draining routes!
        let mut dg_old = vec![FLOW_RTP as u8];
        dg_old.extend_from_slice(&make_rtp(10, 0x1111));
        match eng.classify_datagram(p_id, &dg_old) {
            Some(InboundDatagram::Rtp { link_id, route, .. }) => {
                assert_eq!(link_id, p_id);
                assert_eq!(route.unwrap().track_id, 7);
            }
            other => panic!("expected Rtp from draining link, got {other:?}"),
        }

        // 3 new RTP packets on c_id + >= 40ms grace -> early retire with Close(Replaced).
        let mut dg_new = vec![FLOW_RTP as u8];
        dg_new.extend_from_slice(&make_rtp(11, 0x2222));
        for _ in 0..3 {
            assert!(eng.classify_datagram(c_id, &dg_new).is_some());
        }
        eng.poll_timers(89);
        assert!(eng
            .drain_commands()
            .iter()
            .all(|c| !matches!(c, EngineCommand::CloseLink { .. })));
        eng.poll_timers(90);
        let cmds = eng.drain_commands();
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::SendStream { link_id, .. } if *link_id == p_id)));
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == p_id)));
    }

    #[test]
    fn hitless_draining_resolves_custom_pt_red_and_retires_on_non_overlap_attach() {
        let mut cfg = test_cfg();
        cfg.handover_overlap_ms = 200;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"tok".to_vec()), 0).unwrap();
        let p_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();

        let SfuEvent::Attached(mut att1) = attached(1, b"r1") else {
            panic!("expected Attached");
        };
        att1.session_id = "sess-alice".into();
        att1.session_update = Some(SessionUpdate {
            inbound_tracks: Some(crate::proto::InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 9,
                    ssrc: 0x3333,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&SfuEvent::Attached(att1)), 20);
        let cs = SfuEvent::CallState(CallState {
            epoch: 1,
            version: 1,
            is_snapshot: true,
            participants: vec![crate::proto::Participant {
                participant_id: 2,
                user_id: "bob".into(),
                session_id: "bob-sess".into(),
                tracks: Some(crate::proto::TrackList {
                    tracks: vec![Track {
                        track_id: 9,
                        track_type: TrackType::ScreenShareAudio,
                        encodings: vec![crate::proto::Encoding {
                            codec: CodecId::Opus,
                            payload_type: 105,
                            red_payload_type: 106,
                            ..Default::default()
                        }],
                        layers: vec![crate::proto::Layer {
                            ssrc: 0x3333,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&cs), 21);
        let _ = eng.drain_commands();

        // Handover 1 (same session): enters overlap with full RouteSnapshot.
        eng.network_changed(30);
        let c_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(c_id, 40);
        let _ = eng.drain_commands();
        let SfuEvent::Attached(mut att2) = attached(2, b"r2") else {
            panic!("expected Attached");
        };
        att2.session_id = "sess-alice".into();
        att2.epoch = 2;
        eng.on_link_stream_bytes(c_id, &encode_event_frame(&SfuEvent::Attached(att2)), 50);
        let _ = eng.drain_commands();

        // Draining route MUST resolve custom PT 105, RED PT 106, and ScreenShareAudio.
        let r_prim = eng
            .resolve_ssrc_media(0x3333, 105)
            .expect("custom PT must resolve");
        assert_eq!(r_prim.track_type, TrackType::ScreenShareAudio);
        assert!(!r_prim.is_red);
        let r_red = eng
            .resolve_ssrc_media(0x3333, 106)
            .expect("RED PT must resolve");
        assert_eq!(r_red.track_type, TrackType::ScreenShareAudio);
        assert!(r_red.is_red);

        // Handover 2 (different session): non-overlap attach MUST immediately retire draining p_id.
        eng.network_changed(60);
        let d_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(d_id, 70);
        let _ = eng.drain_commands();
        let SfuEvent::Attached(mut att3) = attached(3, b"r3") else {
            panic!("expected Attached");
        };
        att3.session_id = "sess-new".into();
        att3.epoch = 3;
        eng.on_link_stream_bytes(d_id, &encode_event_frame(&SfuEvent::Attached(att3)), 80);
        let cmds = eng.drain_commands();
        assert!(cmds
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == p_id)));
        assert!(eng.resolve_ssrc(0x3333).is_none());
    }

    #[test]
    fn oversized_tunneled_rtcp_and_stats_are_dropped_without_stalling_rtp() {
        let mut q = VecDeque::new();
        let mut big_rtcp = vec![FLOW_RTCP as u8];
        big_rtcp.extend(core::iter::repeat_n(0x80u8, MAX_TUNNEL_MEDIA_FRAME + 1));
        push_tunneled_into(&mut q, 1, &big_rtcp);

        let mut big_stats = vec![FLOW_STATS as u8];
        big_stats.extend(core::iter::repeat_n(0x01u8, MAX_TUNNEL_MEDIA_FRAME + 1));
        push_tunneled_into(&mut q, 1, &big_stats);

        let mut big_eph = vec![FLOW_EPHEMERAL as u8];
        big_eph.extend(core::iter::repeat_n(0x02u8, MAX_TUNNEL_MEDIA_FRAME + 1));
        push_tunneled_into(&mut q, 1, &big_eph);

        assert!(q.is_empty(), "oversized frames on flows 0..=3 must drop");

        let mut rtp = vec![FLOW_RTP as u8];
        rtp.extend_from_slice(&[0x80, 111, 0, 1, 0, 0, 0, 1, 0, 0, 0, 1]);
        push_tunneled_into(&mut q, 1, &rtp);
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].1, rtp);
    }

    #[test]
    fn call_full_is_terminal_on_initial_join_but_retries_after_attach() {
        // Initial join: empty session_id -> CallFull forces Closed immediately.
        let mut eng = SignalEngine::new(EngineConfig {
            url: "wss://sfu.example/signal/v2".into(),
            call_cid: "default:call-full-init".into(),
            has_token_provider: false,
            transport_mode: TransportMode::Ws,
            ..Default::default()
        })
        .unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let link_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(link_id, 1);
        let _ = eng.drain_commands();
        eng.on_link_stream_bytes(
            link_id,
            &encode_event_frame(&SfuEvent::Close(Close {
                code: CloseCode::CallFull,
            })),
            2,
        );
        assert_eq!(eng.state(), ClientState::Closed);
        assert!(eng
            .drain_events()
            .into_iter()
            .any(|e| matches!(e, EngineEvent::Closed(CloseCode::CallFull))));

        // Once attached (session_id non-empty), CallFull retries with backoff.
        let mut eng2 = SignalEngine::new(EngineConfig {
            url: "wss://sfu.example/signal/v2".into(),
            call_cid: "default:call-full-post".into(),
            has_token_provider: false,
            transport_mode: TransportMode::Ws,
            ..Default::default()
        })
        .unwrap();
        eng2.join(Some(b"jwt".to_vec()), 0).unwrap();
        let l1 = eng2
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng2.on_link_connected(l1, 1);
        let _ = eng2.drain_commands();
        eng2.on_link_stream_bytes(
            l1,
            &encode_event_frame(&SfuEvent::Attached(Attached {
                session_id: "sess-live".into(),
                resume_token: b"res-1".to_vec(),
                self_participant_id: 1,
                epoch: 1,
                ..Default::default()
            })),
            2,
        );
        assert_eq!(eng2.state(), ClientState::Attached);
        eng2.on_link_stream_bytes(
            l1,
            &encode_event_frame(&SfuEvent::Close(Close {
                code: CloseCode::CallFull,
            })),
            3,
        );
        assert_eq!(eng2.state(), ClientState::Reconnecting);
    }

    #[test]
    fn jitter_seed_varies_reconnect_backoff_within_bounds() {
        let mk = |seed: u64| {
            let cfg = EngineConfig {
                url: "wss://sfu.example/signal/v2".into(),
                call_cid: "default:j".into(),
                has_token_provider: false,
                transport_mode: TransportMode::Ws,
                reconnect_backoff_ms: 200,
                max_backoff_ms: 200,
                jitter_seed: seed,
                ..Default::default()
            };
            let mut eng = SignalEngine::new(cfg).unwrap();
            eng.join(Some(b"tok".to_vec()), 0).unwrap();
            let l1 = eng
                .drain_commands()
                .into_iter()
                .find_map(|c| match c {
                    EngineCommand::Dial { link_id, .. } => Some(link_id),
                    _ => None,
                })
                .unwrap();
            eng.on_link_connected(l1, 1);
            let _ = eng.drain_commands();
            eng.on_link_stream_bytes(
                l1,
                &encode_event_frame(&SfuEvent::Attached(Attached {
                    session_id: "sess-j".into(),
                    resume_token: b"res-j".to_vec(),
                    self_participant_id: 1,
                    epoch: 1,
                    ..Default::default()
                })),
                2,
            );
            let _ = eng.drain_commands();
            eng.on_link_failed(l1, CloseCode::Unavailable, 10);
            let l2 = eng
                .drain_commands()
                .into_iter()
                .find_map(|c| match c {
                    EngineCommand::Dial { link_id, .. } => Some(link_id),
                    _ => None,
                })
                .expect("immediate reconnect dial after disconnect");
            eng.on_link_failed(l2, CloseCode::Unavailable, 100);
            let _ = eng.drain_commands();
            let mut dialed = None;
            for t in 101..=400 {
                eng.poll_timers(t);
                if eng
                    .drain_commands()
                    .iter()
                    .any(|c| matches!(c, EngineCommand::Dial { .. }))
                {
                    dialed = Some(t - 100);
                    break;
                }
            }
            dialed.expect("reconnect dial must fire within backoff bound")
        };
        let mut delays = std::collections::BTreeSet::new();
        for seed in 1u64..=16 {
            let d = mk(seed);
            assert!((150..=200).contains(&d), "delay {d} outside [150, 200]");
            delays.insert(d);
        }
        assert!(
            delays.len() > 1,
            "distinct seeds must spread reconnect delays"
        );
    }

    #[test]
    fn reserved_tunneled_flow_bytes_are_ignored_on_message_and_stream() {
        for flow in 0x04u8..=0x07 {
            // Message transport (WebSocket).
            let mut ws_cfg = test_cfg();
            ws_cfg.transport_mode = TransportMode::Ws;
            let mut eng = SignalEngine::new(ws_cfg).unwrap();
            eng.join(Some(b"tok".to_vec()), 0).unwrap();
            let link_id = eng
                .drain_commands()
                .into_iter()
                .find_map(|c| match c {
                    EngineCommand::Dial { link_id, .. } => Some(link_id),
                    _ => None,
                })
                .unwrap();
            eng.on_link_connected(link_id, 1);
            let _ = eng.drain_commands();
            let _ = eng.drain_events();
            eng.on_link_message(link_id, &[flow, 1, 2, 3], 2);
            assert!(
                eng.pop_tunneled_datagram().is_none(),
                "flow 0x{flow:02x} must not queue tunneled media on on_link_message"
            );
            assert!(
                !eng.drain_commands().iter().any(
                    |c| matches!(c, EngineCommand::CloseLink { link_id: id } if *id == link_id)
                ),
                "flow 0x{flow:02x} must not close link on on_link_message"
            );
            assert!(
                !eng.drain_events().iter().any(|ev| matches!(
                    ev,
                    EngineEvent::Error {
                        code: "event_decode_failed",
                        ..
                    }
                )),
                "flow 0x{flow:02x} must not emit error on on_link_message"
            );

            // Stream transport (TCP).
            let mut tcp_cfg = test_cfg();
            tcp_cfg.transport_mode = TransportMode::Tcp;
            let mut eng = SignalEngine::new(tcp_cfg).unwrap();
            eng.join(Some(b"tok".to_vec()), 0).unwrap();
            let link_id = eng
                .drain_commands()
                .into_iter()
                .find_map(|c| match c {
                    EngineCommand::Dial { link_id, .. } => Some(link_id),
                    _ => None,
                })
                .unwrap();
            eng.on_link_connected(link_id, 1);
            let _ = eng.drain_commands();
            let _ = eng.drain_events();
            let mut framed = Vec::new();
            write_varint_frame_into(&[flow, 1, 2, 3], &mut framed).unwrap();
            eng.on_link_stream_bytes(link_id, &framed, 2);
            assert!(
                eng.pop_tunneled_datagram().is_none(),
                "flow 0x{flow:02x} must not queue tunneled media on on_link_stream_bytes"
            );
            assert!(
                !eng.drain_commands().iter().any(
                    |c| matches!(c, EngineCommand::CloseLink { link_id: id } if *id == link_id)
                ),
                "flow 0x{flow:02x} must not close link on on_link_stream_bytes"
            );
            assert!(
                !eng.drain_events().iter().any(|ev| matches!(
                    ev,
                    EngineEvent::Error {
                        code: "event_decode_failed",
                        ..
                    }
                )),
                "flow 0x{flow:02x} must not emit error on on_link_stream_bytes"
            );
        }
    }

    #[test]
    fn queue_overflow_preserves_lifecycle_commands_and_events() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.push_cmd(EngineCommand::CloseLink { link_id: 99 });
        for i in 0..(MAX_QUEUED_COMMANDS + 16) {
            eng.push_cmd(EngineCommand::SendDatagram {
                link_id: 1,
                bytes: vec![0, i as u8],
            });
        }
        assert_eq!(eng.commands.len(), MAX_QUEUED_COMMANDS);
        assert!(eng
            .commands
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id: 99 })));

        let info = AttachedInfo {
            session_id: "s1".into(),
            self_participant_id: 1,
            epoch: 1,
            started_at_unix: 0,
            e2ee_enabled: false,
            generation: 1,
            url: "wss://sfu.example/signal/v2".into(),
            transport: "quic",
            media_capable: true,
            session_update: None,
        };
        eng.push_event(EngineEvent::Attached(info));
        for i in 0..(MAX_QUEUED_EVENTS + 16) {
            eng.push_event(EngineEvent::CustomEvent(CustomEvent {
                name: "x".into(),
                data: vec![i as u8],
            }));
        }
        assert_eq!(eng.events.len(), MAX_QUEUED_EVENTS);
        assert!(eng
            .events
            .iter()
            .any(|e| matches!(e, EngineEvent::Attached(_))));
    }

    #[test]
    fn on_link_message_rejects_oversized_and_marks_resync() {
        let mut cfg = test_cfg();
        cfg.url = "wss://sfu.example/signal/v2".into();
        cfg.transport_mode = TransportMode::Ws;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"tok".to_vec()), 0).unwrap();
        let link_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(link_id, 1);
        let _ = eng.drain_commands();
        let _ = eng.drain_events();
        let mut att = Vec::new();
        attached(1, b"r1").encode_into(&mut att);
        eng.on_link_message(link_id, &att, 2);
        let _ = eng.drain_commands();
        let _ = eng.drain_events();

        let huge = vec![FRAME_SERVER_EVENT; MAX_MESSAGE_BYTES + 1];
        eng.on_link_message(link_id, &huge, 3);
        assert!(eng.store.needs_resync());
        assert!(eng.drain_events().iter().any(|e| matches!(
            e,
            EngineEvent::Error {
                code: "stream_decode_failed",
                ..
            }
        )));
        assert!(eng
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id: id } if *id == link_id)));
    }

    #[test]
    fn join_without_token_or_provider_fails_fast() {
        let mut cfg = test_cfg();
        cfg.url = "wss://sfu.example/signal/v2".into();
        cfg.has_token_provider = false;
        let mut eng = SignalEngine::new(cfg).unwrap();
        assert!(matches!(eng.join(None, 0), Err(SignalError::Unauthorized)));
        assert_eq!(eng.state(), ClientState::Closed);
        assert!(eng
            .drain_events()
            .iter()
            .any(|e| matches!(e, EngineEvent::Closed(CloseCode::Unauthorized))));
    }

    #[test]
    fn migrate_blocks_tls_downgrade_relative_to_active_url() {
        let mut cfg = test_cfg();
        cfg.url = "ws://127.0.0.1:8080/signal/v2".into();
        cfg.allow_cross_host_migrate = true;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"tok".to_vec()), 0).unwrap();
        let link_id = eng
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(link_id),
                _ => None,
            })
            .unwrap();
        eng.on_link_connected(link_id, 1);
        let _ = eng.drain_commands();
        let mut att = Vec::new();
        attached(1, b"r1").encode_into(&mut att);
        eng.on_link_message(link_id, &att, 2);
        let _ = eng.drain_commands();
        let _ = eng.drain_events();

        // Simulate having migrated to wss:// edge.
        eng.active_url = "wss://edge.example/signal/v2".into();
        let mut mig = Vec::new();
        SfuEvent::Migrate(Migrate {
            url: "ws://edge.example/signal/v2".into(),
            resume_token: b"r2".to_vec(),
            deadline_ms: 2_000,
            ..Default::default()
        })
        .encode_into(&mut mig);
        eng.on_link_message(link_id, &mig, 3);
        assert!(eng.drain_events().iter().any(|e| matches!(
            e,
            EngineEvent::Error {
                code: "invalid_migrate_url",
                ..
            }
        )));
        assert!(eng.handover.is_none());
    }

    #[test]
    fn tcp_stream_burst_keeps_oldest_tunneled_frames() {
        let mut cfg = test_cfg();
        cfg.transport_mode = TransportMode::Tcp;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial {
                link_id, transport, ..
            } => {
                assert_eq!(transport, TransportKind::Tcp);
                link_id
            }
            other => panic!("expected TCP Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let att = SfuEvent::Attached(Attached {
            session_id: "s-tcp".into(),
            self_participant_id: 1,
            epoch: 1,
            resume_token: b"r1".to_vec(),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
        let _ = eng.drain_events();
        let _ = eng.drain_commands();

        let mut rtp_frame = vec![FLOW_RTP as u8];
        rtp_frame.extend_from_slice(&[
            0x80, 111, 0, 0, 0, 0, 0, 0, 0x11, 0x22, 0x33, 0x44, 0xaa, 0xbb,
        ]);
        let mut burst = Vec::new();
        let mut framed = Vec::new();
        for seq in 0u16..120 {
            rtp_frame[3] = (seq >> 8) as u8;
            rtp_frame[4] = seq as u8;
            write_varint_frame_into(&rtp_frame, &mut framed).unwrap();
            burst.extend_from_slice(&framed);
        }
        eng.on_link_stream_bytes(p_id, &burst, 30);

        let mut count = 0usize;
        let mut first_seq = None;
        while let Some((link_id, frame)) = eng.pop_tunneled_datagram() {
            assert_eq!(link_id, p_id);
            let seq = u16::from_be_bytes([frame[3], frame[4]]);
            if first_seq.is_none() {
                first_seq = Some(seq);
            }
            count += 1;
        }
        assert_eq!((count, first_seq), (120, Some(0)));
    }

    #[test]
    fn fragmented_send_event_rejects_without_truncating_when_queue_full() {
        let mut cfg = test_cfg();
        cfg.transport_mode = TransportMode::Ws;
        let mut eng = SignalEngine::new(cfg).unwrap();
        eng.join(Some(b"jwt".to_vec()), 0).unwrap();
        let p_id = match eng.drain_commands().remove(0) {
            EngineCommand::Dial { link_id, .. } => link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng.on_link_connected(p_id, 10);
        let _ = eng.drain_commands();
        let att = SfuEvent::Attached(Attached {
            session_id: "s-frag".into(),
            self_participant_id: 1,
            epoch: 1,
            resume_token: b"r1".to_vec(),
            ..Default::default()
        });
        eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
        let _ = eng.drain_commands();

        // Fill command queue with non-droppable commands leaving only 1 slot free.
        for i in 0..(MAX_QUEUED_COMMANDS - 1) {
            eng.push_cmd(EngineCommand::RequestToken {
                req_id: i as u64,
                link_id: 1,
                reason: "test",
            });
        }
        let payload = vec![0x42u8; MAX_CUSTOM_EVENT_SINGLE_DATA + 4096];
        let err = eng.send_event("big", &payload, true).unwrap_err();
        assert!(matches!(err, SignalError::Unavailable(_)));
        assert_eq!(eng.commands.len(), MAX_QUEUED_COMMANDS - 1);
    }

    #[test]
    fn single_and_quic_send_event_reject_when_queue_full() {
        for mode in [TransportMode::Ws, TransportMode::Quic] {
            let mut cfg = test_cfg();
            cfg.transport_mode = mode;
            let mut eng = SignalEngine::new(cfg).unwrap();
            eng.join(Some(b"jwt".to_vec()), 0).unwrap();
            let p_id = match eng.drain_commands().remove(0) {
                EngineCommand::Dial { link_id, .. } => link_id,
                other => panic!("expected Dial, got {other:?}"),
            };
            eng.on_link_connected(p_id, 10);
            let _ = eng.drain_commands();
            let att = SfuEvent::Attached(Attached {
                session_id: "s-full".into(),
                self_participant_id: 1,
                epoch: 1,
                resume_token: b"r1".to_vec(),
                ..Default::default()
            });
            eng.on_link_stream_bytes(p_id, &encode_event_frame(&att), 20);
            let _ = eng.drain_commands();

            for i in 0..MAX_QUEUED_COMMANDS {
                eng.push_cmd(EngineCommand::RequestToken {
                    req_id: i as u64,
                    link_id: 1,
                    reason: "test",
                });
            }
            let payload = if mode == TransportMode::Ws {
                vec![0x42u8; 64]
            } else {
                vec![0x42u8; MAX_CUSTOM_EVENT_SINGLE_DATA + 128]
            };
            let err = eng.send_event("ev", &payload, true).unwrap_err();
            assert!(matches!(err, SignalError::Unavailable(_)));
            assert_eq!(eng.commands.len(), MAX_QUEUED_COMMANDS);
        }
    }

    #[test]
    fn push_cmd_evicts_non_close_to_preserve_close_link() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        for i in 0..MAX_QUEUED_COMMANDS {
            eng.push_cmd(EngineCommand::RequestToken {
                req_id: i as u64,
                link_id: 1,
                reason: "test",
            });
        }
        eng.push_cmd(EngineCommand::CloseLink { link_id: 42 });
        assert_eq!(eng.commands.len(), MAX_QUEUED_COMMANDS);
        assert!(eng
            .commands
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id: 42 })));
    }

    #[test]
    fn push_tunneled_rejects_short_and_sheds_ephemeral_before_rtp() {
        let mut q = VecDeque::new();
        push_tunneled_into(&mut q, 1, &[]);
        push_tunneled_into(&mut q, 1, &[FLOW_RTP as u8]);
        assert!(q.is_empty());

        // Fill queue with RTCP/STATS, one RTP, and one EPHEMERAL.
        push_tunneled_into(&mut q, 1, &[FLOW_RTCP as u8, 1]);
        push_tunneled_into(&mut q, 1, &[FLOW_STATS as u8, 2]);
        push_tunneled_into(&mut q, 1, &[FLOW_RTP as u8, 3]);
        push_tunneled_into(&mut q, 1, &[FLOW_EPHEMERAL as u8, 4]);
        while q.len() < MAX_INBOUND_TUNNELED {
            push_tunneled_into(&mut q, 1, &[FLOW_RTCP as u8, 9]);
        }

        // Incoming EPHEMERAL is dropped immediately when full.
        push_tunneled_into(&mut q, 1, &[FLOW_EPHEMERAL as u8, 99]);
        assert!(!q
            .iter()
            .any(|(_, f)| f[0] == FLOW_EPHEMERAL as u8 && f[1] == 99));

        // Incoming RTP evicts EPHEMERAL first, leaving RTP intact.
        push_tunneled_into(&mut q, 1, &[FLOW_RTP as u8, 5]);
        assert!(!q.iter().any(|(_, f)| f[0] == FLOW_EPHEMERAL as u8));
        assert!(q.iter().any(|(_, f)| f[0] == FLOW_RTP as u8 && f[1] == 3));
        assert!(q.iter().any(|(_, f)| f[0] == FLOW_RTP as u8 && f[1] == 5));

        // Next RTP evicts oldest RTP (3), keeping RTCP and STATS untouched.
        push_tunneled_into(&mut q, 1, &[FLOW_RTP as u8, 6]);
        assert!(!q.iter().any(|(_, f)| f[0] == FLOW_RTP as u8 && f[1] == 3));
        assert!(q.iter().any(|(_, f)| f[0] == FLOW_STATS as u8 && f[1] == 2));
        assert!(q.iter().any(|(_, f)| f[0] == FLOW_RTCP as u8 && f[1] == 1));
    }

    #[test]
    fn push_cmd_close_link_cancels_queued_dial_for_same_link() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.push_cmd(EngineCommand::Dial {
            link_id: 7,
            transport: TransportKind::Ws,
            url: "wss://a".into(),
        });
        eng.push_cmd(EngineCommand::SendStream {
            link_id: 7,
            transport: TransportKind::Ws,
            bytes: vec![1, 2, 3],
        });
        eng.push_cmd(EngineCommand::Dial {
            link_id: 8,
            transport: TransportKind::Ws,
            url: "wss://b".into(),
        });
        eng.push_cmd(EngineCommand::CloseLink { link_id: 7 });
        assert!(eng.commands.iter().all(|c| c.link_id() != 7));
        assert!(eng
            .commands
            .iter()
            .any(|c| matches!(c, EngineCommand::Dial { link_id: 8, .. })));

        // CloseLink without an undrained Dial is still queued normally.
        eng.push_cmd(EngineCommand::CloseLink { link_id: 9 });
        assert!(eng
            .commands
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id: 9 })));
    }

    #[test]
    fn preconnect_adopts_warm_coalesces_expires_and_closes() {
        let mut eng = SignalEngine::new(test_cfg()).unwrap();
        eng.preconnect(Some("wss://sfu-a.example/signal/v2".into()), 100)
            .unwrap();
        assert_eq!(eng.state(), ClientState::Idle);
        let cmds = eng.drain_commands();
        assert_eq!(cmds.len(), 1);
        let dial_id = match &cmds[0] {
            EngineCommand::Dial { link_id, .. } => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };

        // Second preconnect for same URL while dialing is a no-op (coalesced).
        eng.preconnect(Some("wss://sfu-a.example/signal/v2".into()), 120)
            .unwrap();
        assert!(eng.drain_commands().is_empty());

        // Connect keeps engine Idle and arms TTL deadline.
        eng.on_link_connected(dial_id, 200);
        assert_eq!(eng.state(), ClientState::Idle);
        assert_eq!(
            eng.next_deadline_ms(),
            Some(200 + crate::policy::PRECONNECT_TTL_MS)
        );

        // Join reuses warm link and emits Attach with zero extra Dial.
        eng.join(Some(vec![1, 2, 3]), 300).unwrap();
        let cmds = eng.drain_commands();
        assert!(!cmds.iter().any(|c| matches!(c, EngineCommand::Dial { .. })));
        assert!(cmds.iter().any(
            |c| matches!(c, EngineCommand::SendStream { link_id, .. } if *link_id == dial_id)
        ));

        // TTL expiry closes an unused warm link.
        let mut eng2 = SignalEngine::new(test_cfg()).unwrap();
        eng2.preconnect(Some("wss://sfu-a.example/signal/v2".into()), 0)
            .unwrap();
        let id2 = match eng2.drain_commands().as_slice() {
            [EngineCommand::Dial { link_id, .. }] => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng2.on_link_connected(id2, 50);
        eng2.poll_timers(50 + crate::policy::PRECONNECT_TTL_MS);
        assert!(eng2
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == id2)));

        // URL change closes prior warm link and dials the new one; failure clears silently.
        let mut eng3 = SignalEngine::new(test_cfg()).unwrap();
        eng3.preconnect(Some("wss://a.example.com/signal/v2".into()), 0)
            .unwrap();
        let id3 = match eng3.drain_commands().as_slice() {
            [EngineCommand::Dial { link_id, .. }] => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng3.on_link_connected(id3, 10);
        eng3.preconnect(Some("wss://b.example.com/signal/v2".into()), 20)
            .unwrap();
        let cmds3 = eng3.drain_commands();
        assert!(cmds3
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == id3)));
        let id4 = cmds3
            .iter()
            .find_map(|c| match c {
                EngineCommand::Dial { link_id, .. } => Some(*link_id),
                _ => None,
            })
            .expect("expected Dial for new URL");
        eng3.on_link_failed(id4, CloseCode::Unavailable, 30);
        assert_eq!(eng3.state(), ClientState::Idle);

        // Late on_link_connected past dial deadline closes instead of resurrecting.
        eng3.preconnect(Some("wss://b.example.com/signal/v2".into()), 100)
            .unwrap();
        let id5 = match eng3.drain_commands().as_slice() {
            [EngineCommand::Dial { link_id, .. }] => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        let late = 100 + test_cfg().attach_timeout_ms;
        eng3.on_link_connected(id5, late);
        assert!(eng3
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == id5)));

        // Offline path closes an idle preconnect link.
        eng3.preconnect(Some("wss://b.example.com/signal/v2".into()), 200)
            .unwrap();
        let id6 = match eng3.drain_commands().as_slice() {
            [EngineCommand::Dial { link_id, .. }] => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng3.network_path(true, "wifi", None, 205);
        eng3.network_path(false, "", None, 210);
        assert!(eng3
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == id6)));

        // network_changed while Connecting (waiting on token) closes preconnect link.
        let mut cfg4 = test_cfg();
        cfg4.has_token_provider = true;
        let mut eng4 = SignalEngine::new(cfg4).unwrap();
        eng4.preconnect(Some("wss://sfu-a.example/signal/v2".into()), 0)
            .unwrap();
        let id7 = match eng4.drain_commands().as_slice() {
            [EngineCommand::Dial { link_id, .. }] => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng4.on_link_connected(id7, 10);
        eng4.join(None, 20).unwrap();
        assert_eq!(eng4.state(), ClientState::Connecting);
        let req_id = eng4
            .drain_commands()
            .into_iter()
            .find_map(|c| match c {
                EngineCommand::RequestToken { req_id, .. } => Some(req_id),
                _ => None,
            })
            .expect("expected RequestToken");
        eng4.network_changed(30);
        assert!(eng4
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == id7)));
        eng4.supply_token(req_id, vec![1, 2, 3], 40);
        assert!(eng4
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::Dial { link_id, .. } if *link_id != id7)));

        // set_join_target URL mismatch closes old preconnect link immediately.
        let mut eng5 = SignalEngine::new(test_cfg()).unwrap();
        eng5.preconnect(Some("wss://a.example.com/signal/v2".into()), 0)
            .unwrap();
        let id8 = match eng5.drain_commands().as_slice() {
            [EngineCommand::Dial { link_id, .. }] => *link_id,
            other => panic!("expected Dial, got {other:?}"),
        };
        eng5.set_join_target(
            "wss://b.example.com/signal/v2".into(),
            "default:new".into(),
            String::new(),
            42,
        )
        .unwrap();
        assert!(eng5
            .drain_commands()
            .iter()
            .any(|c| matches!(c, EngineCommand::CloseLink { link_id } if *link_id == id8)));

        // Auto-mode preconnect falls back along its transport chain when QUIC fails.
        let mut cfg6 = test_cfg();
        cfg6.url = "sfu.example.com:443".into();
        cfg6.transport_mode = TransportMode::Auto;
        let mut eng6 = SignalEngine::new(cfg6).unwrap();
        eng6.preconnect(Some("sfu.example.com:443".into()), 0)
            .unwrap();
        let (first_id, first_tr) = match eng6.drain_commands().as_slice() {
            [EngineCommand::Dial {
                link_id, transport, ..
            }] => (*link_id, *transport),
            other => panic!("expected initial Dial, got {other:?}"),
        };
        assert_eq!(first_tr, TransportKind::Quic);
        eng6.on_link_failed(first_id, CloseCode::Unavailable, 10);
        let (fb_id, fb_tr) = match eng6.drain_commands().as_slice() {
            [EngineCommand::Dial {
                link_id, transport, ..
            }] => (*link_id, *transport),
            other => panic!("expected fallback Dial, got {other:?}"),
        };
        assert_ne!(fb_id, first_id);
        assert_ne!(fb_tr, first_tr);
        eng6.on_link_connected(fb_id, 20);
        assert_eq!(eng6.state(), ClientState::Idle);
        eng6.join(Some(vec![1, 2, 3]), 30).unwrap();
        let cmds6 = eng6.drain_commands();
        assert!(!cmds6
            .iter()
            .any(|c| matches!(c, EngineCommand::Dial { .. })));
        assert!(cmds6
            .iter()
            .any(|c| matches!(c, EngineCommand::SendStream { link_id, .. } if *link_id == fb_id)));
    }
}
