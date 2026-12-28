//! Signal v2 (`stream.video.sfu.signal.v2`) Android host powered by [`media_signal::Client`].
//!
//! Reuses `media_signal` directly for Tokio + Quinn + Rustls + WebSocket + Happy Eyeballs +
//! make-before-break migration + 1-RTT `Attach.subscribe` + media Flows 0–3 (QUIC datagrams
//! or TLS/TCP & WSS tunneling) + `QST1` stats. Adds lock-free `rtrb` 48 kHz mono float PCM rings,
//! plain `libopus` 20 ms encode/decode (neural features stay off), RFC 3550 RTP packetization/
//! playout via `media_base`, periodic `QST1` reporting on Flow 2, and a poll-only JSON event queue
//! + request-ID token broker so JNI never attaches threads or calls back into Java.
//!
//! Security: TLS verification is always strict (explicit `ca_pem`, Android platform trust roots
//! passed as PEM from Kotlin, or OS PEM root store / Android CA cert directories). Fails closed
//! when no roots are available or when the SFU reports `e2ee_enabled = true`. Never logs JWTs,
//! resume tokens, secrets, or PCM audio.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::codec::{roots_from_pem, Codec, OpusCodec};
use media_base::jitter::{JitterBuffer, JitterConfig, Packet, Playout, TimeScale};
use media_base::mixer::Mixer;
use media_base::packetizer::Packetizer;
use media_base::{tsm, AudioProcessor, FRAME_SAMPLES, SAMPLE_RATE};
use media_protocol::{DEFAULT_PAYLOAD_TYPE, OPUS_FMTP, RED_PAYLOAD_TYPE, RTX_PAYLOAD_TYPE};
use media_rtp::rtcp::{
    for_each_nack, parse_compound, write_compound, write_nack_compound, ReportBlock, RtcpPacket,
};
use media_rtp::rtx::{
    pack_red_multi_into, pack_rtx_into, unpack_red, unwrap_rtx, AdaptiveRed, NackTracker,
    RtxHistory, NACK_MAX_BATCH,
};
use media_rtp::source::SourceStats;
use media_signal::transport::{BoxFuture, Connector, DefaultConnector, MediaSink};
use media_signal::{
    is_valid_migrate_url, parse_connector_target, validate_custom_event, validate_publish_tracks,
    validate_subscriptions, AttachedInfo, AudioHealthStats, CallGrants, CallSnapshot,
    Client as SigClient, ClientConfig as SigClientConfig, ClientState, CloseCode, CodecId,
    CustomEvent, Encoding, InboundTracks, Layer, Listener, ParticipantView, PublishOption,
    RemoteMute, ResolvedMediaRoute, SessionUpdate, SignalError, StateDelta, TokenProvider, Track,
    TrackRxStats, TrackSubscription, TrackType, WS_PATH,
};
use serde_json::{json, Map, Value};
use tokio::sync::{mpsc, oneshot, Notify};

/// Ring capacity in samples (400 ms each way at 48 kHz).
const RING: usize = 48_000 * 2 / 5;
/// Render samples kept ahead of the output audio thread (10 ms = 1/2 frame).
const RENDER_AHEAD: usize = FRAME_SAMPLES / 2;
/// Standard dynamic Opus RTP payload type (RFC 7587, matching WebRTC).
const OPUS_PT: u8 = DEFAULT_PAYLOAD_TYPE;
/// Default Opus bitrate matching WebRTC VOIP when config leaves bitrate <= 0.
const DEFAULT_BITRATE: i32 = 32_000;
/// Maximum datagram size for outbound RFC 2198 RED packets.
const MAX_RED_DATAGRAM: usize = 1400;
/// Baseline expected packet loss hint passed to libopus LBRR (0% on clean links so
/// full bitrate goes to primary SILK/CELT coding).
const BASE_LOSS_HINT_PCT: u8 = 0;
/// Maximum adaptive expected packet loss hint passed to libopus LBRR.
const MAX_LOSS_HINT_PCT: u8 = 50;
/// 20 ms frame period in milliseconds.
const FRAME_MS: u64 = 20;
/// Periodic QST1 stats reporting interval on Flow 2.
const STATS_INTERVAL_MS: u64 = 1_000;
/// Upper bound on simultaneous decoded remote audio SSRCs (matches QST1 wire cap).
const MAX_RX_TRACKS: usize = 16;
/// Wire limit for tracks per QST1 report (`media_protocol::MAX_STATS_TRACKS`).
const MAX_STATS_TRACKS: usize = 16;
/// Wire limit for serialized QST1 frame size (`media_protocol::MAX_STATS_FRAME`).
const MAX_STATS_FRAME: usize = 600;
/// Bounded inbound RTP queue capacity between the transport receive loop and host thread.
const INBOUND_RTP_CAP: usize = 256;
/// Bounded inbound RTCP queue capacity between the transport receive loop and host thread.
const INBOUND_RTCP_CAP: usize = 64;
/// Maximum age of a queued inbound RTP packet before dropping as stale.
const MAX_RTP_AGE: Duration = Duration::from_millis(500);
/// Maximum capture frames encoded and sent per 10 ms host tick.
const MAX_CAPTURE_FRAMES_PER_TICK: usize = 4;
/// Maximum capture backlog kept before dropping stale microphone audio (160 ms).
const MAX_CAPTURE_BACKLOG_SAMPLES: usize = 8 * FRAME_SAMPLES;
/// Maximum queued reliable events before dropping stale `state_delta` frames.
const MAX_RELIABLE_EVENTS: usize = 512;
/// Maximum single CA certificate file read from Android CA directories.
const MAX_CA_FILE_BYTES: u64 = 256 * 1024;
/// Maximum total PEM bytes accumulated from Android CA directories.
const MAX_CA_DIR_BYTES: usize = 8 * 1024 * 1024;
/// Synchronous timeout for control commands dispatched to the host loop.
const CTL_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum RFC 6716 Opus packet duration at 48 kHz (120 ms).
const MAX_OPUS_PACKET_SAMPLES: usize = 5760;
/// Timeout waiting for Kotlin/app `supply_token` before failing the attach attempt.
const DEFAULT_TOKEN_TIMEOUT: Duration = Duration::from_secs(10);

/// Typed error returned by [`Host`] control operations so JNI can map
/// invalid input to `IllegalArgumentException` and operational failures to
/// `IllegalStateException`.
#[derive(Debug, Clone)]
pub enum HostError {
    /// Invalid caller input (malformed JSON, schema violation, invalid config).
    InvalidArgument(String),
    /// Operational or lifecycle failure (timeout, client closed, transport error).
    State(String),
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidArgument(msg) | Self::State(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for HostError {}

/// Android updatable Conscrypt and legacy system CA certificate directories.
const ANDROID_CA_DIRS: &[&str] = &[
    "/apex/com.android.conscrypt/cacerts",
    "/system/etc/security/cacerts",
];

/// Configuration for [`Host`].
#[derive(Clone)]
pub struct HostConfig {
    pub url: String,
    pub call_cid: String,
    pub unified_session_id: String,
    /// Optional initial join JWT (consumed on first token request; never logged).
    pub initial_token: Option<String>,
    /// Explicit pinned CA certificate(s) in PEM format (or platform roots exported from Kotlin).
    /// When empty, falls back strictly to OS PEM CA bundle files and Android CA directories;
    /// fails closed if none are found. Never skips TLS verification.
    pub ca_pem: Vec<u8>,
    pub include_metadata: bool,
    /// Unsupported on Android; setting `true` fails closed during construction.
    pub e2ee: bool,
    /// Publish a default Opus audio track on join and send uplink RTP from the capture ring.
    pub publish_audio: bool,
    /// Opus encoder bitrate in bps (`<= 0` uses 32_000).
    pub bitrate: i32,
    /// Enable RFC 2198 RED (`PT 63`, 2 redundant frames `n-2, n-1`, matching WebRTC) on uplink audio over QUIC.
    pub red: bool,
    /// Enable RFC 4588 RTX (`PT 112`, separate `rtx_ssrc`) retransmission on uplink audio.
    pub rtx: bool,
    /// Allow `Migrate` to target a different host than the configured entrypoint (default `false`).
    /// Plaintext `ws://` downgrades remain blocked regardless of this setting.
    pub allow_cross_host_migrate: bool,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            call_cid: String::new(),
            unified_session_id: String::new(),
            initial_token: None,
            ca_pem: Vec::new(),
            include_metadata: false,
            e2ee: false,
            publish_audio: true,
            bitrate: DEFAULT_BITRATE,
            red: true,
            rtx: true,
            allow_cross_host_migrate: false,
        }
    }
}

// -----------------------------------------------------------------------------
// Poll-only event queue (bounded reliable FIFO)
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum EventPriority {
    /// May be dropped on overflow (sets `resync_required`).
    Delta,
    /// Always preserved across queue pressure (lifecycle, errors, token requests, attached).
    Critical,
}

struct EventQueueInner {
    reliable: VecDeque<(EventPriority, String)>,
    resync_notice_needed: bool,
    closed: bool,
}

struct EventQueue {
    inner: Mutex<EventQueueInner>,
    cv: Condvar,
}

impl EventQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(EventQueueInner {
                reliable: VecDeque::new(),
                resync_notice_needed: false,
                closed: false,
            }),
            cv: Condvar::new(),
        })
    }

    fn push_reliable(&self, priority: EventPriority, json_event: String) {
        if let Ok(mut g) = self.inner.lock() {
            if priority == EventPriority::Delta && g.reliable.len() >= MAX_RELIABLE_EVENTS {
                g.resync_notice_needed = true;
                return;
            }
            if g.reliable.len() >= MAX_RELIABLE_EVENTS {
                // Evict the oldest droppable delta to make room for a critical event.
                if let Some(pos) = g
                    .reliable
                    .iter()
                    .position(|(p, _)| *p == EventPriority::Delta)
                {
                    g.reliable.remove(pos);
                    g.resync_notice_needed = true;
                }
            }
            g.reliable.push_back((priority, json_event));
            self.cv.notify_one();
        }
    }

    fn close(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
            self.cv.notify_all();
        }
    }

    fn poll(&self, timeout: Duration) -> Option<String> {
        let deadline = Instant::now() + timeout;
        let mut g = self.inner.lock().ok()?;
        loop {
            if let Some((_, ev)) = g.reliable.pop_front() {
                return Some(ev);
            }
            if g.resync_notice_needed && !g.closed {
                g.resync_notice_needed = false;
                return Some(
                    json!({
                        "type": "error",
                        "code": "event_overflow",
                        "message": "event queue overflowed; fetch snapshot to resync state",
                    })
                    .to_string(),
                );
            }
            if g.closed {
                return None;
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            let (next, _) = self.cv.wait_timeout(g, deadline - now).ok()?;
            g = next;
        }
    }
}

// -----------------------------------------------------------------------------
// Request-ID token broker (bridges supply_token(req_id, jwt) into TokenProvider)
// -----------------------------------------------------------------------------

struct TokenBrokerInner {
    next_req_id: u64,
    prefetched: Option<String>,
    waiters: HashMap<u64, oneshot::Sender<String>>,
    closed: bool,
}

struct TokenBroker {
    inner: Mutex<TokenBrokerInner>,
    events: Arc<EventQueue>,
}

struct WaiterGuard {
    broker: Arc<TokenBroker>,
    req_id: u64,
    armed: bool,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut g = self.broker.inner.lock().unwrap_or_else(|e| e.into_inner());
            g.waiters.remove(&self.req_id);
        }
    }
}

impl TokenBroker {
    fn new(initial_token: Option<String>, events: Arc<EventQueue>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(TokenBrokerInner {
                next_req_id: 1,
                prefetched: initial_token.filter(|t| !t.is_empty()),
                waiters: HashMap::new(),
                closed: false,
            }),
            events,
        })
    }

    /// Supply a JWT for `request_id`.
    /// - `request_id == 0`: pre-seed the next token request (only before join).
    /// - `request_id > 0`: fulfills only the matching pending waiter; stale or unknown IDs are ignored.
    fn supply(&self, request_id: u64, jwt: String) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.closed {
            return;
        }
        if request_id == 0 {
            if !jwt.is_empty() {
                g.prefetched = Some(jwt);
            }
            return;
        }
        if let Some(tx) = g.waiters.remove(&request_id) {
            let _ = tx.send(jwt);
        }
    }

    fn close(&self) {
        let waiters = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            g.closed = true;
            g.prefetched = None;
            std::mem::take(&mut g.waiters)
        };
        drop(waiters);
    }

    #[cfg(test)]
    fn pending_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiters
            .len()
    }
}

struct TokenProviderBroker(Arc<TokenBroker>);

impl TokenProvider for TokenProviderBroker {
    fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
        let broker = Arc::clone(&self.0);
        Box::pin(async move {
            let (req_id, rx) = {
                let mut g = broker.inner.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(tok) = g.prefetched.take() {
                    return Ok(tok.into_bytes());
                }
                if g.closed {
                    return Err(SignalError::ClientClosed);
                }
                let req_id = g.next_req_id;
                g.next_req_id = g.next_req_id.saturating_add(1).max(1);
                let (tx, rx) = oneshot::channel();
                g.waiters.insert(req_id, tx);
                (req_id, rx)
            };
            let mut guard = WaiterGuard {
                broker: Arc::clone(&broker),
                req_id,
                armed: true,
            };
            broker.events.push_reliable(
                EventPriority::Critical,
                json!({ "type": "token_required", "request_id": req_id }).to_string(),
            );
            let res = rx.await;
            guard.armed = false;
            let jwt = res.map_err(|_| SignalError::ClientClosed)?;
            if jwt.is_empty() {
                return Err(SignalError::Unauthorized);
            }
            Ok(jwt.into_bytes())
        })
    }
}

// -----------------------------------------------------------------------------
// Signal v2 Listener -> JSON event queue + lifecycle/media signals
// -----------------------------------------------------------------------------

struct HostListener {
    events: Arc<EventQueue>,
    ctl: mpsc::UnboundedSender<Ctl>,
    media_blocked: Arc<AtomicBool>,
    transport_is_quic: Arc<AtomicBool>,
    inbound_dirty: Arc<AtomicBool>,
    inbound_auth_gen: Arc<AtomicU64>,
    has_snapshot: Arc<AtomicBool>,
    last_epoch: AtomicU32,
    last_generation: AtomicU32,
    last_session: Mutex<String>,
    closed_once: AtomicBool,
}

impl Listener for HostListener {
    fn on_attached(&self, info: AttachedInfo) {
        self.transport_is_quic
            .store(info.transport == "quic", Ordering::Release);
        let prev_epoch = self.last_epoch.swap(info.epoch, Ordering::AcqRel);
        self.last_generation
            .store(info.generation, Ordering::Release);
        let session_changed = {
            let mut s = self.last_session.lock().unwrap_or_else(|e| e.into_inner());
            let changed = !s.is_empty() && !info.session_id.is_empty() && *s != info.session_id;
            *s = info.session_id.clone();
            changed
        };
        if (prev_epoch != 0 && prev_epoch != info.epoch) || session_changed {
            self.has_snapshot.store(false, Ordering::Release);
        }
        if info
            .session_update
            .as_ref()
            .is_some_and(|u| u.inbound_tracks.is_some())
        {
            self.inbound_auth_gen
                .store(info.generation as u64 + 1, Ordering::Release);
        }
        self.inbound_dirty.store(true, Ordering::Release);

        let ev = json!({
            "type": "attached",
            "session_id": info.session_id,
            "self_participant_id": info.self_participant_id,
            "epoch": info.epoch,
            "started_at_unix": info.started_at_unix,
            "e2ee_enabled": info.e2ee_enabled,
            "generation": info.generation,
            "url": info.url,
            "transport": info.transport,
            "media_capable": info.media_capable,
        });
        self.events
            .push_reliable(EventPriority::Critical, ev.to_string());

        if info.e2ee_enabled {
            self.media_blocked.store(true, Ordering::Release);
            self.events.push_reliable(
                EventPriority::Critical,
                json!({
                    "type": "error",
                    "code": "e2ee_unsupported",
                    "message": "SFU requires E2EE which is not supported by this Android audio host",
                })
                .to_string(),
            );
            let _ = self.ctl.send(Ctl::TerminalE2ee);
        } else if !info.media_capable {
            self.events.push_reliable(
                EventPriority::Critical,
                json!({
                    "type": "error",
                    "code": "media_unavailable",
                    "message": format!("connected over {} without media transport", info.transport),
                })
                .to_string(),
            );
        }
    }

    fn on_state_delta(&self, delta: StateDelta) {
        if delta.is_snapshot {
            self.has_snapshot.store(true, Ordering::Release);
        }
        self.inbound_dirty.store(true, Ordering::Release);
        let ev = json!({
            "type": "state_delta",
            "epoch": delta.epoch,
            "version": delta.version,
            "is_snapshot": delta.is_snapshot,
            "truncated": delta.truncated,
            "total": delta.total,
            "anonymous": delta.anonymous,
            "pins_changed": delta.pins_changed,
            "pins": delta.pins,
            "upserted": delta.upserted.iter().map(|p| participant_to_json(p)).collect::<Vec<_>>(),
            "removed": delta.removed,
        });
        let prio = if delta.is_snapshot {
            EventPriority::Critical
        } else {
            EventPriority::Delta
        };
        self.events.push_reliable(prio, ev.to_string());
    }

    fn on_session_update(&self, dir: SessionUpdate) {
        if dir.inbound_tracks.is_some() {
            let gen = self.last_generation.load(Ordering::Acquire);
            self.inbound_auth_gen
                .store(gen as u64 + 1, Ordering::Release);
            self.inbound_dirty.store(true, Ordering::Release);
        }
        let mut ev = session_update_to_json(&dir);
        if let Some(obj) = ev.as_object_mut() {
            obj.insert("type".into(), Value::String("session_update".into()));
        }
        self.events
            .push_reliable(EventPriority::Critical, ev.to_string());
    }

    fn on_custom_event(&self, ev: CustomEvent) {
        let msg = json!({
            "type": "custom_event",
            "name": ev.name,
            "data_b64": base64_encode(&ev.data),
        });
        self.events
            .push_reliable(EventPriority::Delta, msg.to_string());
    }

    fn on_connection_state_changed(&self, from: ClientState, to: ClientState) {
        let ev = json!({
            "type": "state_changed",
            "from": from.as_str(),
            "to": to.as_str(),
        });
        self.events
            .push_reliable(EventPriority::Critical, ev.to_string());
    }

    fn on_closed(&self, code: CloseCode) {
        self.transport_is_quic.store(false, Ordering::Release);
        self.has_snapshot.store(false, Ordering::Release);
        if !self.closed_once.swap(true, Ordering::AcqRel) {
            let ev = json!({
                "type": "closed",
                "code": close_code_str(code),
            });
            self.events
                .push_reliable(EventPriority::Critical, ev.to_string());
        }
        let _ = self.ctl.send(Ctl::RemoteClosed);
    }

    fn wants_state_snapshots(&self) -> bool {
        false
    }

    fn wants_state_deltas(&self) -> bool {
        true
    }
}

// -----------------------------------------------------------------------------
// Generation-fenced, ingress-timestamped, drop-oldest inbound RTP queue
// -----------------------------------------------------------------------------

const MAX_INLINE_RTP: usize = 1500;

struct InboundRtp {
    generation: u32,
    arrival: Instant,
    pt: u8,
    seq: u16,
    ts: u32,
    ssrc: u32,
    raw: [u8; MAX_INLINE_RTP],
    raw_len: u16,
    payload_offset: usize,
    payload_len: usize,
}

impl InboundRtp {
    fn raw(&self) -> &[u8] {
        &self.raw[..self.raw_len as usize]
    }

    fn payload(&self) -> &[u8] {
        &self.raw[self.payload_offset..self.payload_offset + self.payload_len]
    }

    #[cfg(test)]
    fn from_parts(
        generation: u32,
        arrival: Instant,
        pt: u8,
        seq: u16,
        ts: u32,
        ssrc: u32,
        payload: Vec<u8>,
    ) -> Self {
        let payload_len = payload.len();
        let wire = encode_rtp(pt, false, seq, ts, ssrc, &payload);
        assert!(wire.len() <= MAX_INLINE_RTP, "test RTP exceeds MTU");
        let mut raw = [0u8; MAX_INLINE_RTP];
        raw[..wire.len()].copy_from_slice(&wire);
        Self {
            generation,
            arrival,
            pt,
            seq,
            ts,
            ssrc,
            raw,
            raw_len: wire.len() as u16,
            payload_offset: 12,
            payload_len,
        }
    }

    #[cfg(test)]
    fn from_wire(generation: u32, arrival: Instant, wire: Vec<u8>) -> Self {
        assert!(wire.len() <= MAX_INLINE_RTP, "test RTP exceeds MTU");
        let (pt, seq, ts, ssrc, payload_offset, payload_len) =
            decode_rtp_span(&wire).expect("valid test RTP packet");
        let mut raw = [0u8; MAX_INLINE_RTP];
        raw[..wire.len()].copy_from_slice(&wire);
        Self {
            generation,
            arrival,
            pt,
            seq,
            ts,
            ssrc,
            raw,
            raw_len: wire.len() as u16,
            payload_offset,
            payload_len,
        }
    }
}

struct InboundRtcpQueue {
    buf: Mutex<VecDeque<(u32, Vec<u8>)>>,
    closed: AtomicBool,
}

impl InboundRtcpQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            buf: Mutex::new(VecDeque::with_capacity(INBOUND_RTCP_CAP)),
            closed: AtomicBool::new(false),
        })
    }

    fn push(&self, generation: u32, pkt: Vec<u8>) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if let Ok(mut q) = self.buf.lock() {
            if self.closed.load(Ordering::Acquire) {
                return;
            }
            if q.len() >= INBOUND_RTCP_CAP {
                q.pop_front();
            }
            q.push_back((generation, pkt));
        }
    }

    fn pop(&self) -> Option<(u32, Vec<u8>)> {
        self.buf.lock().ok()?.pop_front()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut q) = self.buf.lock() {
            q.clear();
        }
    }
}

struct InboundRtpQueue {
    buf: Mutex<VecDeque<InboundRtp>>,
    notify: Notify,
    active_gen: AtomicU32,
    min_gen: AtomicU32,
    drops: AtomicU64,
    closed: AtomicBool,
    inbound_dirty: Arc<AtomicBool>,
}

impl InboundRtpQueue {
    fn new(inbound_dirty: Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self {
            buf: Mutex::new(VecDeque::with_capacity(INBOUND_RTP_CAP)),
            notify: Notify::new(),
            active_gen: AtomicU32::new(0),
            min_gen: AtomicU32::new(0),
            drops: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            inbound_dirty,
        })
    }

    fn on_generation(&self, generation: u32) {
        if generation == 0 {
            return;
        }
        let prev = self.active_gen.fetch_max(generation, Ordering::AcqRel);
        if generation >= prev {
            self.min_gen.store(generation, Ordering::Release);
            if let Ok(mut q) = self.buf.lock() {
                let before = q.len();
                q.retain(|p| p.generation == 0 || p.generation >= generation);
                let dropped = before.saturating_sub(q.len()) as u64;
                if dropped > 0 {
                    self.drops.fetch_add(dropped, Ordering::Relaxed);
                }
            }
            self.inbound_dirty.store(true, Ordering::Release);
            self.notify.notify_one();
        }
    }

    fn on_handover_generation(&self, prev_gen: u32, new_gen: u32) {
        if new_gen == 0 {
            return;
        }
        self.active_gen.fetch_max(new_gen, Ordering::AcqRel);
        let floor = if prev_gen > 0 && prev_gen < new_gen {
            prev_gen
        } else {
            new_gen
        };
        self.min_gen.store(floor, Ordering::Release);
        if let Ok(mut q) = self.buf.lock() {
            q.retain(|p| p.generation == 0 || p.generation >= floor);
        }
        self.inbound_dirty.store(true, Ordering::Release);
        self.notify.notify_one();
    }

    fn push(&self, pkt: InboundRtp) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let floor = self.min_gen.load(Ordering::Acquire);
        if pkt.generation != 0 && floor != 0 && pkt.generation < floor {
            self.drops.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut q) = self.buf.lock() {
            if self.closed.load(Ordering::Acquire) {
                return;
            }
            if q.len() >= INBOUND_RTP_CAP {
                q.pop_front();
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
            q.push_back(pkt);
        }
        self.notify.notify_one();
    }

    fn pop(&self) -> Option<InboundRtp> {
        self.buf.lock().ok()?.pop_front()
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut q) = self.buf.lock() {
            q.clear();
        }
        self.notify.notify_waiters();
    }

    fn active_generation(&self) -> u32 {
        self.active_gen.load(Ordering::Acquire)
    }

    fn min_generation(&self) -> u32 {
        self.min_gen.load(Ordering::Acquire)
    }

    fn tighten_min_generation(&self, gen: u32) {
        if gen == 0 {
            return;
        }
        let prev = self.min_gen.fetch_max(gen, Ordering::AcqRel);
        if gen > prev {
            if let Ok(mut q) = self.buf.lock() {
                q.retain(|p| p.generation == 0 || p.generation >= gen);
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.buf.lock().map(|q| q.len()).unwrap_or(0)
    }
}

struct HostMediaSink {
    queue: Arc<InboundRtpQueue>,
    rtcp_queue: Arc<InboundRtcpQueue>,
}

impl MediaSink for HostMediaSink {
    fn on_rtp(&self, pkt: &[u8]) {
        self.on_rtp_with_gen(0, pkt);
    }

    fn on_rtp_with_gen(&self, generation: u32, pkt: &[u8]) {
        if pkt.len() > MAX_INLINE_RTP {
            return;
        }
        if let Some((pt, seq, ts, ssrc, payload_offset, payload_len)) = decode_rtp_span(pkt) {
            if payload_len > 0 {
                let mut raw = [0u8; MAX_INLINE_RTP];
                raw[..pkt.len()].copy_from_slice(pkt);
                self.queue.push(InboundRtp {
                    generation,
                    arrival: Instant::now(),
                    pt,
                    seq,
                    ts,
                    ssrc,
                    raw,
                    raw_len: pkt.len() as u16,
                    payload_offset,
                    payload_len,
                });
            }
        }
    }

    fn on_rtcp(&self, pkt: &[u8]) {
        self.on_rtcp_with_gen(0, pkt);
    }

    fn on_rtcp_with_gen(&self, generation: u32, pkt: &[u8]) {
        if pkt.len() >= 4 {
            self.rtcp_queue.push(generation, pkt.to_vec());
            self.queue.notify.notify_one();
        }
    }

    fn on_generation_changed(&self, generation: u32) {
        let prev = self.queue.active_generation();
        if prev > 0 && generation > prev {
            self.queue.on_handover_generation(prev, generation);
        } else {
            self.queue.on_generation(generation);
        }
    }
}

// -----------------------------------------------------------------------------
// Minimal RFC 3550 RTP encode/decode, RFC 6716 Opus helpers, unwrap with headroom
// -----------------------------------------------------------------------------

fn encode_rtp_into(
    pt: u8,
    marker: bool,
    seq: u16,
    ts: u32,
    ssrc: u32,
    payload: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    let total = 12usize.checked_add(payload.len())?;
    if out.len() < total {
        return None;
    }
    out[0] = 0x80; // V=2, P=0, X=0, CC=0
    out[1] = (u8::from(marker) << 7) | (pt & 0x7f);
    out[2..4].copy_from_slice(&seq.to_be_bytes());
    out[4..8].copy_from_slice(&ts.to_be_bytes());
    out[8..12].copy_from_slice(&ssrc.to_be_bytes());
    out[12..total].copy_from_slice(payload);
    Some(total)
}

#[cfg(test)]
fn encode_rtp(pt: u8, marker: bool, seq: u16, ts: u32, ssrc: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; 12 + payload.len()];
    let n = encode_rtp_into(pt, marker, seq, ts, ssrc, payload, &mut out).expect("rtp buf fits");
    out.truncate(n);
    out
}

fn decode_rtp_span(pkt: &[u8]) -> Option<(u8, u16, u32, u32, usize, usize)> {
    if pkt.len() < 12 || (pkt[0] >> 6) != 2 {
        return None;
    }
    let padding = (pkt[0] & 0x20) != 0;
    let ext = (pkt[0] & 0x10) != 0;
    let cc = (pkt[0] & 0x0f) as usize;
    let pt = pkt[1] & 0x7f;
    let seq = u16::from_be_bytes([pkt[2], pkt[3]]);
    let ts = u32::from_be_bytes([pkt[4], pkt[5], pkt[6], pkt[7]]);
    let ssrc = u32::from_be_bytes([pkt[8], pkt[9], pkt[10], pkt[11]]);
    let mut off = 12 + cc * 4;
    if off > pkt.len() {
        return None;
    }
    if ext {
        if off + 4 > pkt.len() {
            return None;
        }
        let words = u16::from_be_bytes([pkt[off + 2], pkt[off + 3]]) as usize;
        off = off.checked_add(4 + words * 4)?;
        if off > pkt.len() {
            return None;
        }
    }
    let mut end = pkt.len();
    if padding {
        if end <= off {
            return None;
        }
        let pad = pkt[end - 1] as usize;
        if pad == 0 || end - off < pad {
            return None;
        }
        end -= pad;
    }
    Some((pt, seq, ts, ssrc, off, end - off))
}

#[cfg(test)]
fn decode_rtp(pkt: &[u8]) -> Option<(u8, u16, u32, u32, &[u8])> {
    let (pt, seq, ts, ssrc, off, len) = decode_rtp_span(pkt)?;
    Some((pt, seq, ts, ssrc, &pkt[off..off + len]))
}

/// Canonical Opus DTX / silence packet check.
fn opus_silence(payload: &[u8]) -> bool {
    payload.len() <= 2 || payload == [0xf8, 0xff, 0xfe]
}

/// Computes the 48 kHz sample count of an Opus packet from its RFC 6716 TOC byte.
/// Returns `None` for empty or structurally truncated code-3 packets.
fn opus_packet_samples(pkt: &[u8]) -> Option<usize> {
    let toc = *pkt.first()?;
    let config = toc >> 3;
    let frame_samples: usize = if config < 12 {
        match config & 3 {
            0 => 480,  // 10 ms
            1 => 960,  // 20 ms
            2 => 1920, // 40 ms
            _ => 2880, // 60 ms
        }
    } else if config < 16 {
        if (config & 1) == 0 {
            480 // 10 ms
        } else {
            960 // 20 ms
        }
    } else {
        match config & 3 {
            0 => 120, // 2.5 ms
            1 => 240, // 5 ms
            2 => 480, // 10 ms
            _ => 960, // 20 ms
        }
    };
    let frames = match toc & 3 {
        0 => 1,
        1 | 2 => 2,
        _ => {
            let count = (*pkt.get(1)? & 0x3f) as usize;
            if count == 0 {
                return None;
            }
            count
        }
    };
    let total = frame_samples.checked_mul(frames)?;
    if total == 0 || total > MAX_OPUS_PACKET_SAMPLES {
        return None;
    }
    Some(total)
}

#[derive(Default)]
struct SeqUnwrapper {
    last: Option<u64>,
}

impl SeqUnwrapper {
    fn unwrap(&mut self, seq: u16) -> u64 {
        let ext = match self.last {
            None => (seq as u64) + (1u64 << 16), // headroom for initial wraparound reordering
            Some(prev) => {
                let diff = seq.wrapping_sub(prev as u16) as i16 as i64;
                (prev as i64 + diff) as u64
            }
        };
        if self.last.is_none_or(|prev| ext > prev) {
            self.last = Some(ext);
        }
        ext
    }
}

/// Matches `media_rtp::source::TimestampUnwrapper` backward headroom semantics.
#[derive(Default)]
struct TsUnwrapper {
    last: Option<u64>,
}

impl TsUnwrapper {
    fn unwrap(&mut self, ts: u32) -> u64 {
        let ext = match self.last {
            None => (ts as u64) + (1u64 << 32), // headroom for initial wraparound reordering
            Some(prev) => {
                let diff = ts.wrapping_sub(prev as u32) as i32 as i64;
                (prev as i64 + diff) as u64
            }
        };
        if self.last.is_none_or(|prev| ext > prev) {
            self.last = Some(ext);
        }
        ext
    }
}

// -----------------------------------------------------------------------------
// Variable-duration Opus jitter/playout queue (10 ms / 40 ms / 60 ms / <= 120 ms)
// -----------------------------------------------------------------------------

const VAR_JITTER_TARGET_DELAY_MS: u64 = 40;
const VAR_JITTER_TARGET_SAMPLES: usize = 2 * FRAME_SAMPLES;
const VAR_JITTER_MAX_BUFFERED_SAMPLES: usize = 20 * FRAME_SAMPLES; // 400 ms @ 48 kHz
const VAR_JITTER_MAX_PACKETS: usize = 128;
const VAR_JITTER_MAX_PLC_RUN: u32 = 5;
const RT_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(250);

struct VarPacket {
    ext_seq: u64,
    timestamp: u64,
    samples: usize,
    payload: Vec<u8>,
    dtx: bool,
}

enum RxFrameKind {
    Primary,
    Retransmit,
    Redundant,
}

enum VarPlayout {
    Played,
    Concealed { lost: bool },
    Silence,
}

struct VarJitter {
    buf: BTreeMap<u64, VarPacket>,
    next_ts: Option<u64>,
    last_seq: Option<u64>,
    started_at_ms: Option<u64>,
    in_silence: bool,
    plc_run: u32,
    pending_pcm: VecDeque<f32>,
    last_duration_samples: usize,
}

impl VarJitter {
    fn new(initial_duration_samples: usize) -> Self {
        Self {
            buf: BTreeMap::new(),
            next_ts: None,
            last_seq: None,
            started_at_ms: None,
            in_silence: false,
            plc_run: 0,
            pending_pcm: VecDeque::with_capacity(MAX_OPUS_PACKET_SAMPLES),
            last_duration_samples: initial_duration_samples,
        }
    }

    fn buffered_samples(&self) -> usize {
        self.pending_pcm.len() + self.buf.values().map(|p| p.samples).sum::<usize>()
    }

    fn level_ms(&self) -> u32 {
        (self.buffered_samples() / (SAMPLE_RATE as usize / 1000)) as u32
    }

    fn push(&mut self, pkt: VarPacket, arrival_ms: u64) {
        if let Some(next_ts) = self.next_ts {
            if pkt.timestamp < next_ts {
                return;
            }
        } else if self.started_at_ms.is_none() {
            self.started_at_ms = Some(arrival_ms);
        }
        if self.buf.contains_key(&pkt.timestamp) {
            return;
        }
        while self.buf.len() >= VAR_JITTER_MAX_PACKETS {
            if let Some((&oldest, _)) = self.buf.first_key_value() {
                self.buf.remove(&oldest);
            } else {
                break;
            }
        }
        let newest_samples = pkt.samples;
        self.last_duration_samples = newest_samples;
        self.buf.insert(pkt.timestamp, pkt);
        self.trim_excess(newest_samples);
    }

    fn trim_excess(&mut self, newest_samples: usize) {
        if self.buffered_samples() <= VAR_JITTER_MAX_BUFFERED_SAMPLES {
            return;
        }
        let target = VAR_JITTER_TARGET_SAMPLES + newest_samples;
        let mut trimmed = false;
        while self.buffered_samples() > target && self.buf.len() > 1 {
            if let Some((&oldest, _)) = self.buf.first_key_value() {
                self.buf.remove(&oldest);
                trimmed = true;
            } else {
                break;
            }
        }
        if trimmed && self.next_ts.is_some() {
            self.next_ts = self.buf.first_key_value().map(|(&ts, _)| ts);
            self.in_silence = false;
            self.plc_run = 0;
        }
    }

    fn render_20ms(
        &mut self,
        now_ms: u64,
        ssrc: u32,
        codec: &mut OpusCodec,
        dec_scratch: &mut [f32],
        out: &mut [f32],
    ) -> VarPlayout {
        let mut played_any = false;
        let mut concealed_any = false;
        let mut lost_any = false;

        while self.pending_pcm.len() < FRAME_SAMPLES {
            // Drop any stale entries behind next_ts.
            if let Some(next_ts) = self.next_ts {
                while let Some((&ts, _)) = self.buf.first_key_value() {
                    if ts < next_ts {
                        self.buf.remove(&ts);
                    } else {
                        break;
                    }
                }
            } else {
                let Some((&first_ts, _)) = self.buf.first_key_value() else {
                    break;
                };
                let ready = self.buffered_samples() >= VAR_JITTER_TARGET_SAMPLES
                    || self
                        .started_at_ms
                        .is_some_and(|s| now_ms.saturating_sub(s) >= VAR_JITTER_TARGET_DELAY_MS);
                if !ready {
                    break;
                }
                self.next_ts = Some(first_ts);
            }

            let next_ts = self.next_ts.unwrap();
            if let Some(p) = self.buf.remove(&next_ts) {
                let n = p.samples.min(dec_scratch.len());
                let buf = &mut dec_scratch[..n];
                if codec.decode(ssrc, Some(&p.payload), buf) {
                    self.pending_pcm.extend(buf.iter().copied());
                    played_any = true;
                    self.plc_run = 0;
                } else {
                    buf.fill(0.0);
                    let _ = codec.decode(ssrc, None, buf);
                    self.pending_pcm.extend(buf.iter().copied());
                    concealed_any = true;
                }
                self.next_ts = Some(next_ts + p.samples as u64);
                self.last_seq = Some(p.ext_seq);
                self.last_duration_samples = p.samples;
                self.in_silence = p.dtx;
                continue;
            }

            if let Some((&first_ts, first_pkt)) = self.buf.first_key_value() {
                let contiguous = self
                    .last_seq
                    .is_some_and(|s| first_pkt.ext_seq == s.saturating_add(1));
                if contiguous || self.in_silence {
                    // Intentional silence/DTX gap or re-anchor.
                    self.in_silence = true;
                    self.next_ts = Some(first_ts);
                    break;
                }
                if self.plc_run >= VAR_JITTER_MAX_PLC_RUN {
                    self.in_silence = true;
                    self.next_ts = Some(first_ts);
                    break;
                }
                let gap = (first_ts - next_ts) as usize;
                let step = self
                    .last_duration_samples
                    .min(gap)
                    .min(dec_scratch.len())
                    .min(FRAME_SAMPLES);
                let step = (step / 120).max(1) * 120;
                let buf = &mut dec_scratch[..step];
                buf.fill(0.0);
                let _ = codec.decode(ssrc, None, buf);
                self.pending_pcm.extend(buf.iter().copied());
                self.next_ts = Some(next_ts + step as u64);
                self.plc_run += 1;
                concealed_any = true;
                lost_any = true;
                continue;
            }

            // Buffer empty.
            if self.in_silence {
                break;
            }
            if self.plc_run >= VAR_JITTER_MAX_PLC_RUN {
                self.in_silence = true;
                self.next_ts = None;
                self.started_at_ms = None;
                break;
            }
            let step = self
                .last_duration_samples
                .clamp(120, FRAME_SAMPLES)
                .min(dec_scratch.len());
            let step = (step / 120).max(1) * 120;
            let buf = &mut dec_scratch[..step];
            buf.fill(0.0);
            let _ = codec.decode(ssrc, None, buf);
            self.pending_pcm.extend(buf.iter().copied());
            self.next_ts = Some(next_ts + step as u64);
            self.plc_run += 1;
            concealed_any = true;
            lost_any = true;
        }

        if self.pending_pcm.is_empty() && !played_any && !concealed_any {
            return VarPlayout::Silence;
        }
        let avail = self.pending_pcm.len().min(FRAME_SAMPLES);
        for slot in out.iter_mut().take(avail) {
            *slot = self.pending_pcm.pop_front().unwrap_or(0.0);
        }
        if avail < FRAME_SAMPLES {
            out[avail..FRAME_SAMPLES].fill(0.0);
        }
        if concealed_any {
            VarPlayout::Concealed { lost: lost_any }
        } else {
            VarPlayout::Played
        }
    }
}

// -----------------------------------------------------------------------------
// Per-SSRC receive jitter + QST1 counters (keyed by unique receiver_id)
// -----------------------------------------------------------------------------

struct RxTrackState {
    jitter: JitterBuffer,
    var_jitter: Option<VarJitter>,
    first_20ms_arrival_ms: Option<u64>,
    next_20ms_ts: Option<u64>,
    last_20ms_seq: Option<u64>,
    seq_unwrap: SeqUnwrapper,
    ts_unwrap: TsUnwrapper,
    receiver_id: u32,
    participant_id: u32,
    track_id: u32,
    primary_ssrc: u32,
    nack: NackTracker,
    source_stats: Option<SourceStats>,
    last_nack_ms: u64,
    last_floor_decay_ms: u64,
    active_floor_ms: u32,
    session_key: String,
    session_key_pid: u32,
    session_key_gen: u32,
    source_epoch: u32,
    played_ms: u32,
    concealed_ms: u32,
    underruns: u32,
    packets_lost: u32,
    packets_recovered: u32,
    glitch_run_ms: u32,
    max_glitch_ms: u32,
    last_used_ms: u64,
    pcm_fifo: VecDeque<f32>,
    tsm_scratch: Vec<f32>,
    last_concealed_tail: [f32; tsm::MERGE_OVERLAP],
    was_concealed: bool,
    last_tsm_ms: u64,
}

impl RxTrackState {
    fn new(
        receiver_id: u32,
        participant_id: u32,
        track_id: u32,
        source_epoch: u32,
        now_ms: u64,
    ) -> Self {
        Self {
            jitter: JitterBuffer::new(JitterConfig::default()),
            var_jitter: None,
            first_20ms_arrival_ms: None,
            next_20ms_ts: None,
            last_20ms_seq: None,
            seq_unwrap: SeqUnwrapper::default(),
            ts_unwrap: TsUnwrapper::default(),
            receiver_id,
            participant_id,
            track_id,
            primary_ssrc: 0,
            nack: NackTracker::default().with_reorder_wait_ms(15),
            source_stats: None,
            last_nack_ms: 0,
            last_floor_decay_ms: 0,
            active_floor_ms: 0,
            session_key: String::new(),
            session_key_pid: 0,
            session_key_gen: 0,
            source_epoch,
            played_ms: 0,
            concealed_ms: 0,
            underruns: 0,
            packets_lost: 0,
            packets_recovered: 0,
            glitch_run_ms: 0,
            max_glitch_ms: 0,
            last_used_ms: now_ms,
            pcm_fifo: VecDeque::with_capacity(4 * FRAME_SAMPLES),
            tsm_scratch: Vec::with_capacity(2 * FRAME_SAMPLES),
            last_concealed_tail: [0.0; tsm::MERGE_OVERLAP],
            was_concealed: false,
            last_tsm_ms: 0,
        }
    }

    fn promote_to_var_jitter(&mut self, initial_duration_samples: usize) -> &mut VarJitter {
        if self.var_jitter.is_none() {
            let mut vj = VarJitter::new(initial_duration_samples);
            vj.next_ts = self.next_20ms_ts;
            vj.last_seq = self.last_20ms_seq;
            vj.started_at_ms = self.first_20ms_arrival_ms;
            let start_ms = self.first_20ms_arrival_ms.unwrap_or(0);
            for p in self.jitter.drain_packets() {
                if self.next_20ms_ts.is_none_or(|nt| p.timestamp >= nt) {
                    vj.push(
                        VarPacket {
                            ext_seq: p.ext_seq,
                            timestamp: p.timestamp,
                            samples: FRAME_SAMPLES,
                            payload: p.payload,
                            dtx: p.dtx,
                        },
                        start_ms,
                    );
                }
            }
            self.jitter.reset();
            self.first_20ms_arrival_ms = None;
            self.next_20ms_ts = None;
            self.last_20ms_seq = None;
            self.var_jitter = Some(vj);
        }
        self.var_jitter.as_mut().unwrap()
    }

    fn note_played(&mut self) {
        self.played_ms = self.played_ms.saturating_add(FRAME_MS as u32);
        self.glitch_run_ms = 0;
    }

    /// Successful Opus in-band FEC recovery: audio was played out, original packet was lost
    /// and recovered — not a concealment glitch or underrun.
    fn note_fec_recovered(&mut self) {
        self.played_ms = self.played_ms.saturating_add(FRAME_MS as u32);
        self.packets_lost = self.packets_lost.saturating_add(1);
        self.packets_recovered = self.packets_recovered.saturating_add(1);
        self.glitch_run_ms = 0;
    }

    /// PLC / stretch / hold output: every rendered interval advances `played_ms` alongside
    /// `concealed_ms` so the wire invariant `concealed_ms <= played_ms` stays exact.
    fn note_concealed(&mut self, lost: bool) {
        self.played_ms = self.played_ms.saturating_add(FRAME_MS as u32);
        self.concealed_ms = self.concealed_ms.saturating_add(FRAME_MS as u32);
        if lost {
            self.packets_lost = self.packets_lost.saturating_add(1);
            self.underruns = self.underruns.saturating_add(1);
        }
        self.glitch_run_ms = self.glitch_run_ms.saturating_add(FRAME_MS as u32);
        if self.glitch_run_ms > self.max_glitch_ms {
            self.max_glitch_ms = self.glitch_run_ms;
        }
    }

    fn stats(&self) -> TrackRxStats {
        TrackRxStats {
            // Signal v2 QST1 matches entries strictly by subscriber-scoped receiver_id.
            track_id: self.receiver_id,
            source_epoch: self.source_epoch,
            played_ms: self.played_ms,
            concealed_ms: self.concealed_ms,
            underruns: self.underruns,
            buffer_ms: self.var_jitter.as_ref().map_or_else(
                || {
                    self.jitter
                        .level_ms()
                        .saturating_add((self.pcm_fifo.len() / 48) as u32)
                },
                VarJitter::level_ms,
            ),
            packets_lost: self.packets_lost,
            packets_recovered: self.packets_recovered,
        }
    }
}

struct AudioPubSpec {
    track_id: u32,
    ssrc: u32,
    rtx_ssrc: u32,
    payload_type: u8,
    rtx_payload_type: u8,
    red_payload_type: u8,
    muted: bool,
    dtx: bool,
}

fn alloc_distinct_rtx_ssrc(primary_ssrc: u32) -> u32 {
    loop {
        let cand = rand::random::<u32>().max(1);
        if cand != primary_ssrc {
            return cand;
        }
    }
}

fn extract_audio_pub(tracks: &[Track]) -> Option<AudioPubSpec> {
    let tr = tracks
        .iter()
        .find(|t| t.track_type == TrackType::Audio && !t.paused)?;
    let layer = tr.layers.iter().find(|l| !l.inactive && l.ssrc != 0)?;
    let (payload_type, rtx_payload_type, red_payload_type, dtx) = if tr.encodings.is_empty() {
        (OPUS_PT, 0, 0, true)
    } else {
        let enc = tr
            .encodings
            .iter()
            .find(|e| matches!(e.codec, CodecId::Opus | CodecId::Unspecified))?;
        let pt = if enc.payload_type == 0 {
            OPUS_PT as u32
        } else {
            enc.payload_type
        };
        if pt > 127 || enc.rtx_payload_type > 127 || enc.red_payload_type > 127 {
            return None;
        }
        (
            pt as u8,
            enc.rtx_payload_type as u8,
            enc.red_payload_type as u8,
            enc.dtx,
        )
    };
    Some(AudioPubSpec {
        track_id: tr.track_id,
        ssrc: layer.ssrc,
        rtx_ssrc: layer.rtx_ssrc,
        payload_type,
        rtx_payload_type,
        red_payload_type,
        muted: tr.muted,
        dtx,
    })
}

fn varint_len(v: u64) -> usize {
    match v {
        0..=63 => 1,
        64..=16_383 => 2,
        16_384..=1_073_741_823 => 4,
        _ => 8,
    }
}

fn estimate_qst1_bytes(seq: u64, tracks: &[TrackRxStats], health: AudioHealthStats) -> usize {
    let mut n = 1 + varint_len(seq) + 1;
    for t in tracks {
        let concealed = t.concealed_ms.min(t.played_ms);
        for v in [
            t.track_id as u64,
            t.source_epoch as u64,
            t.played_ms as u64,
            concealed as u64,
            t.underruns as u64,
            t.buffer_ms as u64,
            t.packets_lost as u64,
            t.packets_recovered as u64,
        ] {
            n += varint_len(v);
        }
    }
    if health.max_glitch_ms > 0 || health.uplink_drops > 0 {
        let ext_len =
            varint_len(health.max_glitch_ms as u64) + varint_len(health.uplink_drops as u64);
        n += varint_len(1) + varint_len(ext_len as u64) + ext_len;
    }
    n
}

struct TxRedFrame {
    seq: u16,
    ts: u32,
    payload: Vec<u8>,
}

struct AudioPipeline {
    codec: OpusCodec,
    packetizer: Packetizer,
    pub_track_id: u32,
    #[cfg(test)]
    active_pub_ssrc: Arc<AtomicU32>,
    rx_tracks: HashMap<u32, RxTrackState>,
    ssrc_alias: HashMap<u32, u32>,
    mixer: Mixer,
    enc_buf: Vec<u8>,
    rtp_buf: Vec<u8>,
    red_buf: Vec<u8>,
    rtx_buf: Vec<u8>,
    nack_buf: Vec<u8>,
    dec_buf: Vec<f32>,
    dec_scratch: Vec<f32>,
    mix_out: Vec<f32>,
    proc_buf: Vec<f32>,
    capture_processor: Option<Box<dyn AudioProcessor>>,
    publish_audio: bool,
    pub_dtx: bool,
    red: bool,
    rtx: bool,
    red_pt: u8,
    rtx_pt: u8,
    rtx_ssrc: u32,
    rtx_seq: u16,
    rtx_history: RtxHistory,
    adaptive_red: AdaptiveRed,
    in_dtx_silence: bool,
    prev_tx: [TxRedFrame; 3],
    prev_tx_len: usize,
    loss_hint_pct: u8,
    applied_loss_hint_pct: u8,
    transport_is_quic: Arc<AtomicBool>,
    muted: bool,
    track_muted: bool,
    muted_participants: Arc<Mutex<HashSet<String>>>,
    has_muted_participants: Arc<AtomicBool>,
    media_blocked: Arc<AtomicBool>,
    inbound_auth_gen: Arc<AtomicU64>,
    generation: u32,
    draining_gen: u32,
    next_source_epoch: u32,
    has_seen_inbound: bool,
    uplink_drops: u32,
    capture_drops: u32,
    capture_dropped_samples: Arc<AtomicU64>,
    unrouted_drops: u64,
    age_drops: u64,
    #[cfg(test)]
    tx_rtx_sent: u64,
    #[cfg(test)]
    tx_red_sent: u64,
    #[cfg(test)]
    rx_rtx_recovered: u64,
    #[cfg(test)]
    rx_red_recovered: u64,
    stats_send_failures: u32,
    stats_seq: u64,
    stats_cursor: usize,
    last_stats_ms: u64,
}

impl AudioPipeline {
    fn new(
        codec: OpusCodec,
        local_ssrc: u32,
        publish_audio: bool,
        media_blocked: Arc<AtomicBool>,
        capture_dropped_samples: Arc<AtomicU64>,
    ) -> Self {
        let packetizer = Packetizer::with_initial(
            local_ssrc,
            OPUS_PT,
            1,
            format!("android-{local_ssrc}"),
            rand::random(),
            rand::random(),
        );
        Self {
            codec,
            packetizer,
            pub_track_id: 1,
            #[cfg(test)]
            active_pub_ssrc: Arc::new(AtomicU32::new(local_ssrc)),
            rx_tracks: HashMap::new(),
            ssrc_alias: HashMap::new(),
            mixer: Mixer::new(FRAME_SAMPLES),
            enc_buf: vec![0u8; 1276],
            rtp_buf: vec![0u8; 12 + 1276],
            red_buf: vec![0u8; MAX_RED_DATAGRAM],
            rtx_buf: vec![0u8; 12 + 2 + 1276],
            nack_buf: Vec::with_capacity(64),
            dec_buf: vec![0f32; FRAME_SAMPLES],
            dec_scratch: vec![0f32; MAX_OPUS_PACKET_SAMPLES],
            mix_out: vec![0f32; FRAME_SAMPLES],
            proc_buf: vec![0f32; FRAME_SAMPLES],
            capture_processor: None,
            publish_audio,
            pub_dtx: true,
            red: true,
            rtx: true,
            red_pt: RED_PAYLOAD_TYPE,
            rtx_pt: RTX_PAYLOAD_TYPE,
            rtx_ssrc: alloc_distinct_rtx_ssrc(local_ssrc),
            rtx_seq: rand::random(),
            rtx_history: RtxHistory::new(),
            adaptive_red: AdaptiveRed::new(),
            in_dtx_silence: false,
            prev_tx: std::array::from_fn(|_| TxRedFrame {
                seq: 0,
                ts: 0,
                payload: Vec::with_capacity(256),
            }),
            prev_tx_len: 0,
            loss_hint_pct: BASE_LOSS_HINT_PCT,
            applied_loss_hint_pct: BASE_LOSS_HINT_PCT,
            transport_is_quic: Arc::new(AtomicBool::new(false)),
            muted: false,
            track_muted: false,
            muted_participants: Arc::new(Mutex::new(HashSet::new())),
            has_muted_participants: Arc::new(AtomicBool::new(false)),
            media_blocked,
            inbound_auth_gen: Arc::new(AtomicU64::new(0)),
            generation: 0,
            draining_gen: 0,
            next_source_epoch: 2,
            has_seen_inbound: false,
            uplink_drops: 0,
            capture_drops: 0,
            capture_dropped_samples,
            unrouted_drops: 0,
            age_drops: 0,
            #[cfg(test)]
            tx_rtx_sent: 0,
            #[cfg(test)]
            tx_red_sent: 0,
            #[cfg(test)]
            rx_rtx_recovered: 0,
            #[cfg(test)]
            rx_red_recovered: 0,
            stats_send_failures: 0,
            stats_seq: 0,
            stats_cursor: 0,
            last_stats_ms: 0,
        }
    }

    fn configure_red_rtx(
        &mut self,
        rtx_ssrc: u32,
        red: bool,
        rtx: bool,
        transport_is_quic: Arc<AtomicBool>,
    ) {
        self.red = red;
        self.rtx = rtx;
        self.red_pt = if red { RED_PAYLOAD_TYPE } else { 0 };
        self.rtx_pt = if rtx { RTX_PAYLOAD_TYPE } else { 0 };
        self.rtx_ssrc = if rtx && rtx_ssrc != 0 && rtx_ssrc != self.packetizer.ssrc {
            rtx_ssrc
        } else {
            0
        };
        self.transport_is_quic = transport_is_quic;
    }

    fn is_quic_transport(&self) -> bool {
        self.transport_is_quic.load(Ordering::Acquire)
    }

    fn set_inbound_auth_gen(&mut self, inbound_auth_gen: Arc<AtomicU64>) {
        self.inbound_auth_gen = inbound_auth_gen;
    }

    fn set_muted_participants_store(
        &mut self,
        muted_participants: Arc<Mutex<HashSet<String>>>,
        has_muted_participants: Arc<AtomicBool>,
    ) {
        self.muted_participants = muted_participants;
        self.has_muted_participants = has_muted_participants;
    }

    fn is_session_muted(&self, session_id: &str) -> bool {
        !session_id.is_empty()
            && self.has_muted_participants.load(Ordering::Acquire)
            && self
                .muted_participants
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(session_id)
    }

    fn evict_muted_session(&mut self, session_id: &str) {
        if session_id.is_empty() {
            return;
        }
        let doomed: Vec<u32> = self
            .rx_tracks
            .iter()
            .filter(|(_, tr)| tr.session_key == session_id)
            .map(|(&ssrc, _)| ssrc)
            .collect();
        for ssrc in doomed {
            self.codec.close(ssrc);
            self.rx_tracks.remove(&ssrc);
            self.ssrc_alias.retain(|_, v| *v != ssrc);
        }
    }

    #[cfg(test)]
    fn set_participant_muted(&mut self, session_id: &str, muted: bool) {
        if session_id.is_empty() {
            return;
        }
        {
            let mut set = self
                .muted_participants
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if muted {
                set.insert(session_id.to_owned());
            } else {
                set.remove(session_id);
            }
            self.has_muted_participants
                .store(!set.is_empty(), Ordering::Release);
        }
        if muted {
            self.evict_muted_session(session_id);
        }
    }

    fn set_capture_processor(&mut self, processor: Option<Box<dyn AudioProcessor>>) {
        self.capture_processor = processor;
    }

    fn sync_authoritative_inbound(&mut self) {
        if !self.has_seen_inbound
            && self.inbound_auth_gen.load(Ordering::Acquire) == self.generation as u64 + 1
        {
            self.has_seen_inbound = true;
        }
    }

    fn alloc_source_epoch(&mut self) -> u32 {
        let e = self.next_source_epoch;
        self.next_source_epoch = self.next_source_epoch.saturating_add(1).max(1);
        e
    }

    fn clear_red_history(&mut self) {
        self.prev_tx_len = 0;
    }

    fn apply_publication(&mut self, tracks: &[Track]) {
        match extract_audio_pub(tracks) {
            None => {
                self.publish_audio = false;
                self.track_muted = false;
                self.clear_red_history();
                self.in_dtx_silence = false;
                self.rtx_history.clear();
                self.adaptive_red.reset();
            }
            Some(spec) => {
                self.publish_audio = true;
                self.track_muted = spec.muted;
                self.red_pt = spec.red_payload_type;
                self.red = spec.red_payload_type != 0;
                self.rtx_pt = spec.rtx_payload_type;
                self.rtx =
                    spec.rtx_payload_type != 0 && spec.rtx_ssrc != 0 && spec.rtx_ssrc != spec.ssrc;
                self.rtx_ssrc = if self.rtx { spec.rtx_ssrc } else { 0 };
                if self.pub_dtx != spec.dtx {
                    self.pub_dtx = spec.dtx;
                    self.codec.set_dtx(spec.dtx);
                }
                if self.packetizer.ssrc != spec.ssrc {
                    let inc = self.alloc_source_epoch();
                    self.pub_track_id = spec.track_id;
                    self.packetizer = Packetizer::with_initial(
                        spec.ssrc,
                        spec.payload_type,
                        inc,
                        format!("android-{}", spec.ssrc),
                        rand::random(),
                        rand::random(),
                    );
                    self.clear_red_history();
                    self.in_dtx_silence = false;
                    self.rtx_history.clear();
                    self.adaptive_red.reset();
                    #[cfg(test)]
                    self.active_pub_ssrc.store(spec.ssrc, Ordering::Release);
                } else {
                    if self.pub_track_id != spec.track_id {
                        self.pub_track_id = spec.track_id;
                        self.packetizer.source_epoch = self.alloc_source_epoch();
                    }
                    self.packetizer.payload_type = spec.payload_type;
                }
            }
        }
    }

    fn on_generation_changed(&mut self, generation: u32) {
        if generation > self.generation {
            self.generation = generation;
            self.draining_gen = 0;
            self.ssrc_alias.clear();
            self.close_decoders();
            self.has_seen_inbound = false;
        }
    }

    /// Preserve all existing Opus decoders & jitter buffers across a same-session
    /// hitless handover, accepting packets from `{prev_gen, new_gen}` while still
    /// hard-fencing stale generations `< prev_gen`.
    fn on_hitless_handover(&mut self, prev_gen: u32, new_gen: u32) {
        if new_gen > self.generation {
            self.generation = new_gen;
            self.draining_gen = if prev_gen > 0 && prev_gen < new_gen {
                prev_gen
            } else {
                0
            };
            // Reset delay estimator & owner floor after a path change so the old link's
            // baseline RTT/transit minimum is not misread as jitter on the new link.
            for tr in self.rx_tracks.values_mut() {
                tr.jitter.on_path_changed();
                tr.active_floor_ms = 0;
            }
        }
    }

    /// Reconcile receiver decoders authoritatively with `InboundTracks`.
    fn reconcile_inbound(&mut self, client: &SigClient, now_ms: u64) {
        let cur_gen = client.generation();
        if cur_gen > self.generation {
            if self.generation > 0 && client.is_draining() {
                self.on_hitless_handover(self.generation, cur_gen);
            } else {
                self.on_generation_changed(cur_gen);
            }
        }
        let inbound = client.inbound_tracks();
        if !inbound.is_empty() {
            self.has_seen_inbound = true;
        }
        self.sync_authoritative_inbound();
        if !self.has_seen_inbound {
            // Before any InboundTracks binding exists, prune tracks removed by CallState deltas/epochs.
            let stale: Vec<u32> = self
                .rx_tracks
                .iter()
                .filter(|(&ssrc, tr)| match client.resolve_ssrc(ssrc) {
                    None => true,
                    Some(r) => {
                        r.receiver_id != tr.receiver_id
                            || r.participant_id != tr.participant_id
                            || r.track_id != tr.track_id
                    }
                })
                .map(|(&ssrc, _)| ssrc)
                .collect();
            for ssrc in stale {
                self.codec.close(ssrc);
                self.rx_tracks.remove(&ssrc);
            }
            return;
        }
        // Mirror media-signal/src/state.rs:960-1064: resolve inherited (ssrc == 0)
        // bindings from CallSnapshot first, then overlay explicit bindings (sorted
        // ascending by receiver_id so higher receiver_id wins deterministically).
        let mut inherited: HashMap<(u32, u32), (u32, bool)> = HashMap::new();
        for t in &inbound {
            if t.ssrc == 0 && t.receiver_id != 0 {
                inherited.insert((t.participant_id, t.track_id), (t.receiver_id, t.paused));
            }
        }
        let mut active: HashMap<u32, (u32, u32, u32)> = HashMap::with_capacity(inbound.len());
        if !inherited.is_empty() {
            let snap = client.snapshot();
            for p in &snap.participants {
                let Some(tracks) = p.tracks.as_deref() else {
                    continue;
                };
                for tr in tracks {
                    let Some(&(rid, paused)) = inherited.get(&(p.participant_id, tr.track_id))
                    else {
                        continue;
                    };
                    if paused {
                        continue;
                    }
                    for layer in &tr.layers {
                        if layer.ssrc != 0 {
                            active.insert(layer.ssrc, (rid, p.participant_id, tr.track_id));
                        }
                    }
                }
            }
        }
        for t in &inbound {
            if t.ssrc != 0 && t.receiver_id != 0 {
                if t.paused {
                    active.remove(&t.ssrc);
                } else {
                    active.insert(t.ssrc, (t.receiver_id, t.participant_id, t.track_id));
                }
            }
        }
        let mut to_remove = Vec::new();
        let mut to_rebind: Vec<(u32, u32, u32, Option<u32>)> = Vec::new();
        let mut to_reset = Vec::new();
        let snap_for_reconcile = client.snapshot();
        let session_of = |pid: u32| -> &str {
            snap_for_reconcile
                .participants
                .iter()
                .find(|p| p.participant_id == pid)
                .map_or("", |p| p.session_id.as_str())
        };
        let has_muted = self.has_muted_participants.load(Ordering::Acquire);
        for (&ssrc, tr) in &self.rx_tracks {
            if has_muted {
                let sid = if !tr.session_key.is_empty() {
                    tr.session_key.as_str()
                } else {
                    session_of(tr.participant_id)
                };
                if self.is_session_muted(sid) {
                    to_remove.push(ssrc);
                    continue;
                }
            }
            match active.get(&ssrc) {
                None => {
                    // Check if the same logical track `(session_key, track_id)` is still
                    // active under a replacement SSRC (hitless handover) before closing.
                    let rebound = (!tr.session_key.is_empty())
                        .then(|| {
                            active.iter().find_map(|(&new_ssrc, &(rid, pid, tid))| {
                                (tid == tr.track_id && session_of(pid) == tr.session_key)
                                    .then_some((new_ssrc, rid, pid))
                            })
                        })
                        .flatten();
                    if let Some((new_ssrc, rid, pid)) = rebound {
                        self.ssrc_alias.insert(new_ssrc, ssrc);
                        to_rebind.push((ssrc, rid, pid, Some(new_ssrc)));
                    } else if !(client.is_draining()
                        || self.draining_gen != 0 && snap_for_reconcile.participants.is_empty())
                    {
                        to_remove.push(ssrc);
                    }
                }
                Some(&(rid, pid, tid)) => {
                    if tr.receiver_id != rid || tr.participant_id != pid || tr.track_id != tid {
                        let new_sid = session_of(pid);
                        if !tr.session_key.is_empty()
                            && !new_sid.is_empty()
                            && tr.session_key == new_sid
                            && tr.track_id == tid
                        {
                            to_rebind.push((ssrc, rid, pid, None));
                        } else {
                            to_reset.push((ssrc, rid, pid, tid));
                        }
                    }
                }
            }
        }
        for ssrc in to_remove {
            self.codec.close(ssrc);
            self.rx_tracks.remove(&ssrc);
            self.ssrc_alias.retain(|_, v| *v != ssrc);
        }
        for (ssrc, rid, pid, new_ssrc) in to_rebind {
            if let Some(tr) = self.rx_tracks.get_mut(&ssrc) {
                tr.receiver_id = rid;
                tr.participant_id = pid;
                if let Some(new_ssrc) = new_ssrc {
                    tr.primary_ssrc = new_ssrc;
                }
            }
        }
        for (ssrc, rid, pid, tid) in to_reset {
            self.codec.close(ssrc);
            self.ssrc_alias.retain(|_, v| *v != ssrc);
            self.codec.open(ssrc);
            let src_epoch = self.alloc_source_epoch();
            let mut st = RxTrackState::new(rid, pid, tid, src_epoch, now_ms);
            st.session_key = session_of(pid).to_owned();
            st.session_key_pid = pid;
            st.session_key_gen = self.generation;
            self.rx_tracks.insert(ssrc, st);
        }
    }

    fn capture_frame(&mut self, pcm: &[f32], client: &SigClient, now_ms: u64) {
        if !self.publish_audio
            || self.media_blocked.load(Ordering::Acquire)
            || !client.media_capable()
            || !matches!(
                client.state(),
                ClientState::Attached | ClientState::Handover
            )
        {
            return;
        }
        if self.muted || self.track_muted {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.packetizer.skip_frame();
            return;
        }
        // Coordinate Opus in-band LBRR with Adaptive RED: when RED depth >= 1 is active
        // on QUIC, RED n-1 already carries full-quality previous audio, so disabling LBRR
        // avoids starving primary SILK/CELT bits.
        let target_depth = self.adaptive_red.depth(now_ms) as usize;
        let effective_loss_hint =
            if self.red && self.red_pt != 0 && self.is_quic_transport() && target_depth >= 1 {
                0
            } else {
                self.loss_hint_pct
            };
        if effective_loss_hint != self.applied_loss_hint_pct {
            self.applied_loss_hint_pct = effective_loss_hint;
            self.codec.set_loss_hint(effective_loss_hint);
        }
        let encoded = if let Some(proc) = self.capture_processor.as_mut() {
            self.proc_buf.copy_from_slice(pcm);
            proc.process_capture(&mut self.proc_buf);
            self.codec.encode(&self.proc_buf, &mut self.enc_buf)
        } else {
            self.codec.encode(pcm, &mut self.enc_buf)
        };
        let Some(n) = encoded else {
            self.clear_red_history();
            self.in_dtx_silence = false;
            self.packetizer.skip_frame();
            return;
        };
        let primary = &self.enc_buf[..n];
        let dtx = opus_silence(primary);
        if dtx {
            // Suppress repeated 1-byte Opus DTX markers on the wire (RFC 6716); send only
            // the first transition frame (plain, no RED) so the receiver enters silence cleanly.
            if self.in_dtx_silence && n <= 1 {
                self.packetizer.skip_frame();
                return;
            }
            let hdr = self.packetizer.next_header();
            let Some(pkt_len) = encode_rtp_into(
                hdr.payload_type,
                hdr.marker,
                hdr.sequence,
                hdr.timestamp,
                hdr.ssrc,
                primary,
                &mut self.rtp_buf,
            ) else {
                self.packetizer.skip_frame();
                return;
            };
            if client.send_rtp(&self.rtp_buf[..pkt_len]) {
                self.packetizer.commit(n, true);
            } else {
                self.uplink_drops = self.uplink_drops.saturating_add(1);
                self.packetizer.commit(0, false);
            }
            self.in_dtx_silence = true;
            self.clear_red_history();
            return;
        }
        self.in_dtx_silence = false;
        let hdr = self.packetizer.next_header();

        // Store plain primary Opus frame in RTX history (never RED-wrapped).
        self.rtx_history
            .push(hdr.sequence, hdr.timestamp, hdr.marker, primary);

        let Some(pkt_len) = encode_rtp_into(
            hdr.payload_type,
            hdr.marker,
            hdr.sequence,
            hdr.timestamp,
            hdr.ssrc,
            primary,
            &mut self.rtp_buf,
        ) else {
            self.packetizer.skip_frame();
            return;
        };

        // On QUIC with RED enabled, adaptively pack 0..=3 consecutive redundant
        // frames (n-3, n-2, n-1, n) based on observed loss signals; plain primary otherwise.
        let mut wire_pkt: &[u8] = &self.rtp_buf[..pkt_len];
        let mut sent_red = false;
        if self.red && self.red_pt != 0 && self.is_quic_transport() && target_depth > 0 {
            let max_back = target_depth.min(self.prev_tx_len).min(3);
            let mut prev_refs: [(u32, &[u8]); 3] = [(0, &[]), (0, &[]), (0, &[])];
            let mut prev_count = 0usize;
            // Walk backwards from most recent prior frame (n-1) collecting strictly consecutive seqs.
            let mut expected_seq = hdr.sequence.wrapping_sub(1);
            let mut slots = [0usize; 3];
            for step in 0..max_back {
                let slot = self.prev_tx_len - 1 - step;
                if self.prev_tx[slot].seq == expected_seq {
                    slots[prev_count] = slot;
                    prev_count += 1;
                    expected_seq = expected_seq.wrapping_sub(1);
                } else {
                    break;
                }
            }
            // Reverse into oldest-first wire order for pack_red_multi_into.
            for (i, &slot) in slots[..prev_count].iter().rev().enumerate() {
                let f = &self.prev_tx[slot];
                prev_refs[i] = (f.ts, f.payload.as_slice());
            }
            if prev_count > 0 {
                let cap = client.max_datagram_size().map_or(self.red_buf.len(), |m| {
                    m.saturating_sub(1).min(self.red_buf.len())
                });
                if let Some(red_len) = pack_red_multi_into(
                    self.red_pt,
                    hdr.payload_type,
                    hdr.marker,
                    hdr.sequence,
                    hdr.timestamp,
                    hdr.ssrc,
                    &prev_refs[..prev_count],
                    primary,
                    &mut self.red_buf[..cap],
                ) {
                    wire_pkt = &self.red_buf[..red_len];
                    sent_red = true;
                }
            }
        }

        let sent = if client.send_rtp(wire_pkt) {
            true
        } else if sent_red {
            // Fall back once to the smaller plain primary RTP packet before counting a drop.
            sent_red = false;
            client.send_rtp(&self.rtp_buf[..pkt_len])
        } else {
            false
        };
        if sent {
            #[cfg(test)]
            if sent_red {
                self.tx_red_sent = self.tx_red_sent.saturating_add(1);
            }
            let _ = sent_red;
            self.packetizer.commit(n, dtx);
        } else {
            // Local send refusal is not evidence of network loss: count drop without escalating RED.
            self.uplink_drops = self.uplink_drops.saturating_add(1);
            self.packetizer.commit(0, false);
        }

        // Advance consecutive 3-frame RED history, reusing existing Vec allocations.
        let is_contiguous = self.prev_tx_len > 0
            && self.prev_tx[self.prev_tx_len - 1].seq == hdr.sequence.wrapping_sub(1);
        if !is_contiguous {
            self.prev_tx_len = 0;
        }
        let dst_idx = if self.prev_tx_len < 3 {
            let idx = self.prev_tx_len;
            self.prev_tx_len += 1;
            idx
        } else {
            self.prev_tx.rotate_left(1);
            2
        };
        let slot = &mut self.prev_tx[dst_idx];
        slot.seq = hdr.sequence;
        slot.ts = hdr.timestamp;
        slot.payload.clear();
        slot.payload.extend_from_slice(primary);
    }

    fn ingest_rtcp(&mut self, generation: u32, pkt: &[u8], client: &SigClient, now_ms: u64) {
        if !self.publish_audio
            || self.media_blocked.load(Ordering::Acquire)
            || !client.media_capable()
            || !matches!(
                client.state(),
                ClientState::Attached | ClientState::Handover
            )
        {
            return;
        }
        if generation != 0 {
            let floor = if self.draining_gen != 0 {
                self.draining_gen
            } else {
                self.generation
            };
            if generation < floor {
                return;
            }
        }
        let local_ssrc = self.packetizer.ssrc;

        // Adapt libopus LBRR in-band FEC from RTCP RR fraction_lost even when RTX is disabled.
        if let Ok(parsed) = parse_compound(pkt) {
            for rtcp_pkt in parsed {
                let reports = match rtcp_pkt {
                    RtcpPacket::ReceiverReport { reports, .. }
                    | RtcpPacket::SenderReport { reports, .. } => reports,
                    _ => continue,
                };
                for rb in reports {
                    if rb.ssrc == local_ssrc {
                        self.adaptive_red
                            .on_receiver_report(rb.fraction_lost, now_ms);
                        let pct = ((rb.fraction_lost as u32 * 100 + 128) / 256) as u8;
                        let smoothed = if pct >= self.loss_hint_pct {
                            (self.loss_hint_pct as u32 * 3 + pct as u32 + 2) / 4
                        } else {
                            (self.loss_hint_pct as u32 * 3 + pct as u32) / 4
                        }
                        .clamp(BASE_LOSS_HINT_PCT as u32, MAX_LOSS_HINT_PCT as u32)
                            as u8;
                        if smoothed != self.loss_hint_pct {
                            self.loss_hint_pct = smoothed;
                            let red_active = self.red
                                && self.red_pt != 0
                                && self.is_quic_transport()
                                && self.adaptive_red.depth(now_ms) >= 1;
                            let eff = if red_active { 0 } else { smoothed };
                            if eff != self.applied_loss_hint_pct {
                                self.applied_loss_hint_pct = eff;
                                self.codec.set_loss_hint(eff);
                            }
                        }
                    }
                }
            }
        }

        let mut count = 0usize;
        let mut unique_lost = 0usize;
        let mut seqs = [0u16; NACK_MAX_BATCH];
        for_each_nack(pkt, |media_ssrc, seq| {
            if media_ssrc == local_ssrc && count < NACK_MAX_BATCH {
                seqs[count] = seq;
                count += 1;
                if self.rtx_history.mark_nacked(seq) {
                    unique_lost += 1;
                }
            }
        });
        if unique_lost > 0 {
            self.adaptive_red.on_nack(unique_lost, now_ms);
        }

        if !self.rtx || self.rtx_pt == 0 || self.rtx_ssrc == 0 || self.rtx_ssrc == local_ssrc {
            return;
        }
        for &seq in &seqs[..count] {
            let Some(frame) = self.rtx_history.get(seq) else {
                continue;
            };
            let Some(rtx_len) = pack_rtx_into(
                self.rtx_pt,
                frame.marker,
                self.rtx_seq,
                frame.timestamp,
                self.rtx_ssrc,
                frame.seq,
                frame.payload,
                &mut self.rtx_buf,
            ) else {
                continue;
            };
            if client.send_rtp(&self.rtx_buf[..rtx_len]) {
                self.rtx_seq = self.rtx_seq.wrapping_add(1);
                #[cfg(test)]
                {
                    self.tx_rtx_sent = self.tx_rtx_sent.saturating_add(1);
                }
            }
        }
    }

    fn accept_route(route: ResolvedMediaRoute) -> bool {
        if route.codec != CodecId::Opus {
            return false;
        }
        matches!(
            route.track_type,
            TrackType::Audio | TrackType::ScreenShareAudio | TrackType::Unspecified
        )
    }

    fn resolve_rtx_primary_key(
        &self,
        rtx_ssrc: u32,
        route: ResolvedMediaRoute,
        pub_session_id: &str,
        client: &SigClient,
    ) -> Option<(u32, bool)> {
        if route.receiver_id != 0 {
            if let Some((&k, _)) = self
                .rx_tracks
                .iter()
                .find(|(_, tr)| tr.receiver_id == route.receiver_id)
            {
                return Some((k, true));
            }
        }
        if !pub_session_id.is_empty() {
            if let Some((&k, _)) = self
                .rx_tracks
                .iter()
                .find(|(_, tr)| tr.session_key == pub_session_id && tr.track_id == route.track_id)
            {
                return Some((k, true));
            }
        }
        if let Some((&k, _)) = self.rx_tracks.iter().find(|(_, tr)| {
            tr.participant_id == route.participant_id && tr.track_id == route.track_id
        }) {
            return Some((k, true));
        }
        for t in client.inbound_tracks() {
            if t.rtx_ssrc == rtx_ssrc && t.ssrc != 0 && t.ssrc != rtx_ssrc {
                return Some((t.ssrc, false));
            }
        }
        let snap = client.snapshot();
        for p in &snap.participants {
            if p.participant_id != route.participant_id {
                continue;
            }
            if let Some(tracks) = p.tracks.as_deref() {
                for tr in tracks {
                    if tr.track_id != route.track_id {
                        continue;
                    }
                    for layer in &tr.layers {
                        if layer.rtx_ssrc == rtx_ssrc && layer.ssrc != 0 && layer.ssrc != rtx_ssrc {
                            return Some((layer.ssrc, false));
                        }
                    }
                }
            }
        }
        None
    }

    fn push_rx_frame(
        tr: &mut RxTrackState,
        seq: u16,
        ts: u32,
        payload: &[u8],
        packet_samples: usize,
        arrival_ms: u64,
        kind: RxFrameKind,
    ) -> (bool, u64) {
        let ext_seq = tr.seq_unwrap.unwrap(seq);
        let ext_ts = tr.ts_unwrap.unwrap(ts);
        let dtx = opus_silence(payload);
        if packet_samples != FRAME_SAMPLES && tr.var_jitter.is_none() {
            tr.promote_to_var_jitter(packet_samples);
        }
        let kept = if let Some(vj) = tr.var_jitter.as_mut() {
            let is_new = vj.next_ts.is_none_or(|n| ext_ts >= n) && !vj.buf.contains_key(&ext_ts);
            vj.push(
                VarPacket {
                    ext_seq,
                    timestamp: ext_ts,
                    samples: packet_samples,
                    payload: payload.to_vec(),
                    dtx,
                },
                arrival_ms,
            );
            is_new
        } else {
            if tr.first_20ms_arrival_ms.is_none() {
                tr.first_20ms_arrival_ms = Some(arrival_ms);
            }
            if matches!(kind, RxFrameKind::Redundant)
                && (!tr.jitter.accepts(ext_ts) || tr.jitter.has(ext_ts))
            {
                return (false, ext_ts);
            }
            let pkt = Packet {
                ext_seq,
                timestamp: ext_ts,
                payload: payload.to_vec(),
                dtx,
            };
            match kind {
                RxFrameKind::Redundant => tr.jitter.push_redundant(pkt),
                RxFrameKind::Retransmit => {
                    let is_new = tr.jitter.accepts(ext_ts) && !tr.jitter.has(ext_ts);
                    tr.jitter.push_retransmit(pkt, arrival_ms);
                    is_new
                }
                RxFrameKind::Primary => {
                    tr.jitter.push(pkt, arrival_ms);
                    true
                }
            }
        };
        (kept, ext_ts)
    }

    fn valid_opus_samples(payload: &[u8]) -> Option<usize> {
        let packet_samples = opus_packet_samples(payload)?;
        if packet_samples == 0
            || packet_samples > MAX_OPUS_PACKET_SAMPLES
            || packet_samples % 120 != 0
        {
            return None;
        }
        Some(packet_samples)
    }

    fn maybe_emit_nack(
        nack_buf: &mut Vec<u8>,
        local_ssrc: u32,
        tr: &mut RxTrackState,
        fallback_ssrc: u32,
        ref_pkt: (u16, u64),
        now_ms: u64,
        client: &SigClient,
    ) {
        let (ref_seq, ref_ext_ts) = ref_pkt;
        let rtt_opt = client.rtt().filter(|r| !r.is_zero());
        if let Some(rtt) = rtt_opt {
            tr.nack
                .set_retry_interval_ms((rtt.as_millis() as u64 + 15).clamp(40, 200));
        }
        if tr.var_jitter.is_none() {
            tr.nack.prune_expired(|miss_seq| {
                let back = ref_seq.wrapping_sub(miss_seq) as i16;
                if back > 0 {
                    let est_ext_ts = ref_ext_ts
                        .saturating_sub((back as u64).saturating_mul(FRAME_SAMPLES as u64));
                    return tr.jitter.wants(est_ext_ts);
                }
                true
            });
        }
        let mut seqs = [0u16; NACK_MAX_BATCH];
        let (n, has_fresh) = tr.nack.collect_nacks_with_fresh(now_ms, &mut seqs);
        if n == 0 {
            return;
        }
        let media_ssrc = if tr.primary_ssrc != 0 {
            tr.primary_ssrc
        } else {
            fallback_ssrc
        };
        nack_buf.clear();
        write_nack_compound(local_ssrc, media_ssrc, &seqs[..n], nack_buf);
        if client.send_rtcp(nack_buf) && has_fresh {
            tr.last_nack_ms = now_ms;
            // Only raise the owner floor on fresh repairable NACKs (capped at 80 ms)
            // so retries never pin extra playout latency.
            if let Some(rtt) = rtt_opt {
                let target = (rtt.as_millis() as u32).saturating_add(20).clamp(40, 80);
                if target > tr.active_floor_ms {
                    tr.active_floor_ms = target;
                    tr.last_floor_decay_ms = now_ms;
                    tr.jitter.set_floor_ms(target);
                }
            }
        }
    }

    fn evict_lru_decoder(&mut self) {
        let Some((&victim, _)) = self.rx_tracks.iter().min_by_key(|(_, tr)| tr.last_used_ms) else {
            return;
        };
        self.codec.close(victim);
        self.rx_tracks.remove(&victim);
        self.ssrc_alias.retain(|_, v| *v != victim);
    }

    fn ingest_rtp(&mut self, pkt: InboundRtp, client: &SigClient, t0: Instant, now_ms: u64) {
        if self.media_blocked.load(Ordering::Acquire) {
            return;
        }
        if pkt.generation != 0 {
            let floor = if self.draining_gen != 0 {
                self.draining_gen
            } else {
                self.generation
            };
            if pkt.generation < floor {
                return;
            }
            if pkt.generation > self.generation {
                if self.generation > 0 && client.is_draining() {
                    self.on_hitless_handover(self.generation, pkt.generation);
                } else {
                    self.on_generation_changed(pkt.generation);
                }
            }
        }
        if pkt.arrival.elapsed() > MAX_RTP_AGE {
            self.age_drops = self.age_drops.saturating_add(1);
            return;
        }
        let Some(route) = client.resolve_ssrc_media(pkt.ssrc, pkt.pt) else {
            self.unrouted_drops = self.unrouted_drops.saturating_add(1);
            return;
        };
        if !Self::accept_route(route) {
            self.unrouted_drops = self.unrouted_drops.saturating_add(1);
            return;
        }
        self.sync_authoritative_inbound();
        if self.has_seen_inbound && route.receiver_id == 0 {
            self.unrouted_drops = self.unrouted_drops.saturating_add(1);
            return;
        }
        if (pkt.generation == 0 || pkt.generation >= self.generation)
            && route.receiver_id != 0
            && client
                .inbound_track(route.receiver_id)
                .is_some_and(|t| t.paused)
        {
            return;
        }
        let arrival_ms = pkt.arrival.saturating_duration_since(t0).as_millis() as u64;
        let cached_session = if route.is_rtx {
            route.receiver_id != 0
                && self.rx_tracks.values().any(|tr| {
                    tr.receiver_id == route.receiver_id
                        && !tr.session_key.is_empty()
                        && tr.session_key_pid == route.participant_id
                        && tr.session_key_gen == pkt.generation
                })
        } else {
            let key = self.ssrc_alias.get(&pkt.ssrc).copied().unwrap_or(pkt.ssrc);
            self.rx_tracks.get(&key).is_some_and(|tr| {
                !tr.session_key.is_empty()
                    && tr.session_key_pid == route.participant_id
                    && tr.session_key_gen == pkt.generation
                    && tr.receiver_id == route.receiver_id
                    && tr.track_id == route.track_id
            })
        };
        let pub_session_id = if cached_session {
            String::new()
        } else {
            client
                .publisher_session_for(route.participant_id, pkt.generation)
                .unwrap_or_default()
        };
        if self.has_muted_participants.load(Ordering::Acquire) {
            let muted_sid = if !pub_session_id.is_empty() {
                Some(pub_session_id.clone())
            } else if cached_session {
                if route.is_rtx {
                    self.rx_tracks
                        .values()
                        .find(|tr| {
                            tr.receiver_id == route.receiver_id
                                && !tr.session_key.is_empty()
                                && tr.session_key_pid == route.participant_id
                                && tr.session_key_gen == pkt.generation
                        })
                        .map(|tr| tr.session_key.clone())
                } else {
                    let key = self.ssrc_alias.get(&pkt.ssrc).copied().unwrap_or(pkt.ssrc);
                    self.rx_tracks.get(&key).map(|tr| tr.session_key.clone())
                }
            } else {
                None
            };
            if let Some(sid) = muted_sid {
                if self.is_session_muted(&sid) {
                    self.evict_muted_session(&sid);
                    return;
                }
            }
        }

        // Always handle inbound RFC 4588 RTX (even when publish == false or red/rtx == false).
        // Never key rx_tracks by rtx_ssrc and never reset the primary decoder.
        if route.is_rtx {
            let Some((hdr, osn, orig_payload)) = unwrap_rtx(pkt.raw()) else {
                return;
            };
            let Some(packet_samples) = Self::valid_opus_samples(orig_payload) else {
                return;
            };
            let Some((primary_key, exists)) =
                self.resolve_rtx_primary_key(pkt.ssrc, route, &pub_session_id, client)
            else {
                return;
            };
            if route.receiver_id != 0 {
                self.has_seen_inbound = true;
            }
            if !exists {
                if self.rx_tracks.len() >= MAX_RX_TRACKS {
                    self.evict_lru_decoder();
                }
                let src_epoch = self.alloc_source_epoch();
                self.codec.open(primary_key);
                let mut st = RxTrackState::new(
                    route.receiver_id,
                    route.participant_id,
                    route.track_id,
                    src_epoch,
                    now_ms,
                );
                st.primary_ssrc = primary_key;
                if !pub_session_id.is_empty() {
                    st.session_key = pub_session_id;
                    st.session_key_pid = route.participant_id;
                    st.session_key_gen = pkt.generation;
                }
                self.rx_tracks.insert(primary_key, st);
            }
            let Some(tr) = self.rx_tracks.get_mut(&primary_key) else {
                return;
            };
            tr.last_used_ms = now_ms;
            tr.nack.mark_received(osn);
            let (recovered, _) = Self::push_rx_frame(
                tr,
                osn,
                hdr.timestamp,
                orig_payload,
                packet_samples,
                arrival_ms,
                RxFrameKind::Retransmit,
            );
            if recovered {
                tr.packets_recovered = tr.packets_recovered.saturating_add(1);
                #[cfg(test)]
                {
                    self.rx_rtx_recovered = self.rx_rtx_recovered.saturating_add(1);
                }
            }
            return;
        }

        // Parse primary / RFC 2198 RED packet payloads before touching decoder state.
        let (primary_payload, red_opt) = if route.is_red {
            let Some(blocks) = unpack_red(pkt.raw()) else {
                return;
            };
            let mut arr = [(0u16, 0u16, &[][..]); 3];
            let mut count = 0usize;
            for (back, blk) in blocks.redundant_blocks() {
                arr[count] = (back, blk.ts_offset, blk.payload);
                count += 1;
            }
            (blocks.primary.payload, Some((arr, count)))
        } else {
            (pkt.payload(), None)
        };
        let Some(packet_samples) = Self::valid_opus_samples(primary_payload) else {
            return;
        };
        if route.receiver_id != 0 {
            self.has_seen_inbound = true;
        }

        // Hitless handover continuity: resolve SSRC alias or match existing logical
        // track `(session_id, track_id)` so Opus decoder & jitter state survive
        // SSRC / participant_id / receiver_id rebinding across SFUs.
        let mut decoder_key = self.ssrc_alias.get(&pkt.ssrc).copied().unwrap_or(pkt.ssrc);
        let aliased = decoder_key != pkt.ssrc;
        if !self.rx_tracks.contains_key(&decoder_key) && !pub_session_id.is_empty() {
            if let Some((&existing_key, _)) = self
                .rx_tracks
                .iter()
                .find(|(_, tr)| tr.session_key == pub_session_id && tr.track_id == route.track_id)
            {
                self.ssrc_alias.insert(pkt.ssrc, existing_key);
                decoder_key = existing_key;
            }
        }
        let needs_new = match self.rx_tracks.get_mut(&decoder_key) {
            None => true,
            Some(tr) => {
                if cached_session {
                    false
                } else {
                    let same_logical = !pub_session_id.is_empty()
                        && tr.session_key == pub_session_id
                        && tr.track_id == route.track_id;
                    if same_logical {
                        // Only advance binding metadata for current/newer generation packets;
                        // late draining packets reuse the decoder without rewinding metadata.
                        if pkt.generation == 0 || pkt.generation >= self.generation {
                            tr.receiver_id = route.receiver_id;
                            tr.participant_id = route.participant_id;
                            tr.primary_ssrc = pkt.ssrc;
                            tr.session_key_pid = route.participant_id;
                            tr.session_key_gen = pkt.generation;
                        }
                        false
                    } else {
                        tr.receiver_id != route.receiver_id
                            || tr.participant_id != route.participant_id
                            || tr.track_id != route.track_id
                    }
                }
            }
        };
        if needs_new {
            if aliased {
                // Stale alias collided with a different logical track: drop only
                // the alias and leave the original speaker's live decoder intact.
                self.ssrc_alias.remove(&pkt.ssrc);
                decoder_key = pkt.ssrc;
            }
            if self.rx_tracks.contains_key(&decoder_key) {
                self.codec.close(decoder_key);
                self.rx_tracks.remove(&decoder_key);
                self.ssrc_alias.retain(|_, v| *v != decoder_key);
            } else if self.rx_tracks.len() >= MAX_RX_TRACKS {
                self.evict_lru_decoder();
            }
            decoder_key = pkt.ssrc;
            let src_epoch = self.alloc_source_epoch();
            self.codec.open(decoder_key);
            let mut st = RxTrackState::new(
                route.receiver_id,
                route.participant_id,
                route.track_id,
                src_epoch,
                now_ms,
            );
            st.primary_ssrc = decoder_key;
            if !pub_session_id.is_empty() {
                st.session_key = pub_session_id;
                st.session_key_pid = route.participant_id;
                st.session_key_gen = pkt.generation;
            }
            self.rx_tracks.insert(decoder_key, st);
        } else if let Some(tr) = self.rx_tracks.get_mut(&decoder_key) {
            if tr.session_key.is_empty() && !pub_session_id.is_empty() {
                tr.session_key = pub_session_id;
                tr.session_key_pid = route.participant_id;
                tr.session_key_gen = pkt.generation;
            }
            if tr.primary_ssrc == 0 {
                tr.primary_ssrc = decoder_key;
            }
        }
        let is_quic = self.is_quic_transport();
        let local_ssrc = self.packetizer.ssrc;
        let Some(tr) = self.rx_tracks.get_mut(&decoder_key) else {
            return;
        };
        tr.last_used_ms = now_ms;
        let arrival_rtp_ts = arrival_ms.wrapping_mul(SAMPLE_RATE as u64 / 1000) as u32;
        if let Some(ss) = tr.source_stats.as_mut() {
            ss.update_seq(pkt.seq);
            ss.update_jitter(pkt.ts, arrival_rtp_ts);
        } else {
            let mut ss = SourceStats::new(pkt.seq);
            ss.update_seq(pkt.seq);
            ss.update_jitter(pkt.ts, arrival_rtp_ts);
            tr.source_stats = Some(ss);
        }
        if is_quic {
            tr.nack.record(pkt.seq, now_ms);
        }
        if let Some((red_arr, red_count)) = red_opt {
            for &(back, ts_offset, red_payload) in &red_arr[..red_count] {
                if let Some(red_samples) = Self::valid_opus_samples(red_payload) {
                    let red_seq = pkt.seq.wrapping_sub(back);
                    let red_ts = pkt.ts.wrapping_sub(ts_offset as u32);
                    tr.nack.mark_received(red_seq);
                    let (recovered, _) = Self::push_rx_frame(
                        tr,
                        red_seq,
                        red_ts,
                        red_payload,
                        red_samples,
                        arrival_ms,
                        RxFrameKind::Redundant,
                    );
                    if recovered {
                        tr.packets_recovered = tr.packets_recovered.saturating_add(1);
                        #[cfg(test)]
                        {
                            self.rx_red_recovered = self.rx_red_recovered.saturating_add(1);
                        }
                    }
                }
            }
        }
        let (_, ref_ext_ts) = Self::push_rx_frame(
            tr,
            pkt.seq,
            pkt.ts,
            primary_payload,
            packet_samples,
            arrival_ms,
            RxFrameKind::Primary,
        );
        if is_quic {
            Self::maybe_emit_nack(
                &mut self.nack_buf,
                local_ssrc,
                tr,
                pkt.ssrc,
                (pkt.seq, ref_ext_ts),
                now_ms,
                client,
            );
        }
    }

    fn render_frame(&mut self, now_ms: u64) -> &[f32] {
        self.mixer.begin();
        let has_muted = self.has_muted_participants.load(Ordering::Acquire);
        for (&ssrc, tr) in self.rx_tracks.iter_mut() {
            if has_muted
                && !tr.session_key.is_empty()
                && self
                    .muted_participants
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(&tr.session_key)
            {
                continue;
            }
            if tr.active_floor_ms > 0
                && now_ms.saturating_sub(tr.last_nack_ms) >= 1_000
                && now_ms.saturating_sub(tr.last_floor_decay_ms) >= 1_000
            {
                tr.active_floor_ms = tr.active_floor_ms.saturating_sub(20);
                tr.last_floor_decay_ms = now_ms;
                tr.jitter.set_floor_ms(tr.active_floor_ms);
            }
            if let Some(vj) = tr.var_jitter.as_mut() {
                match vj.render_20ms(
                    now_ms,
                    ssrc,
                    &mut self.codec,
                    &mut self.dec_scratch,
                    &mut self.dec_buf,
                ) {
                    VarPlayout::Played => {
                        self.mixer.add(&self.dec_buf, 1.0);
                        tr.note_played();
                    }
                    VarPlayout::Concealed { lost } => {
                        self.mixer.add(&self.dec_buf, 1.0);
                        tr.note_concealed(lost);
                    }
                    VarPlayout::Silence => {}
                }
                continue;
            }
            // WSOLA-smoothed fixed-20 ms playout: decode into `tr.pcm_fifo`, expanding
            // or compressing pitch periods smoothly and merging cleanly after PLC.
            // Pre-pop `pop_tsm` evaluates effective buffer (jitter + PCM FIFO) with a
            // 50 ms deadband so clean links pass through bit-exact with zero TSM.
            let mut concealed_this_tick = false;
            let mut lost_this_tick = false;
            let mut fec_this_tick = false;
            let mut silence_hit = false;
            let mut pops = 0usize;
            while tr.pcm_fifo.len() < FRAME_SAMPLES && pops < 2 {
                pops += 1;
                let fifo_ms = (tr.pcm_fifo.len() / 48) as u32;
                let (playout, scale) = tr.jitter.pop_tsm(now_ms, fifo_ms);
                match playout {
                    Playout::Frame(p) => {
                        tr.next_20ms_ts = Some(p.timestamp + FRAME_SAMPLES as u64);
                        tr.last_20ms_seq = Some(p.ext_seq);
                        if self.codec.decode(ssrc, Some(&p.payload), &mut self.dec_buf) {
                            let has_next = tr.jitter.has(p.timestamp + FRAME_SAMPLES as u64);
                            let max_shrink = if has_next {
                                tsm::MAX_PERIOD
                            } else {
                                tr.pcm_fifo.len().min(tsm::MAX_PERIOD)
                            };
                            if tr.was_concealed {
                                tr.tsm_scratch.clear();
                                tsm::merge_with_max_lag(
                                    &tr.last_concealed_tail,
                                    &self.dec_buf,
                                    max_shrink,
                                    &mut tr.tsm_scratch,
                                );
                                tr.was_concealed = false;
                                tr.pcm_fifo.extend(tr.tsm_scratch.iter().copied());
                            } else if scale == TimeScale::Compress
                                && !p.dtx
                                && pops == 1
                                && now_ms.saturating_sub(tr.last_tsm_ms) >= 60
                            {
                                tr.tsm_scratch.clear();
                                let cut =
                                    tsm::compress(&self.dec_buf, max_shrink, &mut tr.tsm_scratch);
                                if cut > 0 {
                                    tr.last_tsm_ms = now_ms;
                                }
                                tr.pcm_fifo.extend(tr.tsm_scratch.iter().copied());
                            } else if scale == TimeScale::Expand
                                && !p.dtx
                                && pops == 1
                                && now_ms.saturating_sub(tr.last_tsm_ms) >= 60
                            {
                                tr.tsm_scratch.clear();
                                let add = tsm::expand(
                                    &self.dec_buf,
                                    tsm::MIN_PERIOD,
                                    &mut tr.tsm_scratch,
                                );
                                if add > 0 {
                                    tr.last_tsm_ms = now_ms;
                                    tr.jitter.note_expanded();
                                }
                                tr.pcm_fifo.extend(tr.tsm_scratch.iter().copied());
                            } else {
                                tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                            }
                        } else {
                            self.dec_buf.fill(0.0);
                            if self.codec.decode(ssrc, None, &mut self.dec_buf) {
                                let start = self.dec_buf.len() - tsm::MERGE_OVERLAP;
                                tr.last_concealed_tail
                                    .copy_from_slice(&self.dec_buf[start..]);
                                tr.was_concealed = true;
                                tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                            }
                            concealed_this_tick = true;
                        }
                    }
                    Playout::Lost { timestamp, next } => {
                        tr.next_20ms_ts = Some(timestamp + FRAME_SAMPLES as u64);
                        let recovered = next.as_ref().is_some_and(|(np, dist)| {
                            *dist == FRAME_SAMPLES as u64
                                && self.codec.decode_gap(
                                    ssrc,
                                    &np.payload,
                                    *dist as u32,
                                    &mut self.dec_buf,
                                )
                        });
                        if recovered {
                            tr.was_concealed = false;
                            tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                            fec_this_tick = true;
                        } else {
                            self.dec_buf.fill(0.0);
                            if self.codec.decode(ssrc, None, &mut self.dec_buf) {
                                let start = self.dec_buf.len() - tsm::MERGE_OVERLAP;
                                tr.last_concealed_tail
                                    .copy_from_slice(&self.dec_buf[start..]);
                                tr.was_concealed = true;
                                tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                            }
                            concealed_this_tick = true;
                            lost_this_tick = true;
                        }
                    }
                    Playout::Stretch | Playout::Hold => {
                        self.dec_buf.fill(0.0);
                        if self.codec.decode(ssrc, None, &mut self.dec_buf) {
                            let start = self.dec_buf.len() - tsm::MERGE_OVERLAP;
                            tr.last_concealed_tail
                                .copy_from_slice(&self.dec_buf[start..]);
                            tr.was_concealed = true;
                            tr.pcm_fifo.extend(self.dec_buf.iter().copied());
                        }
                        concealed_this_tick = true;
                    }
                    Playout::Silence | Playout::NotStarted => {
                        silence_hit = true;
                        break;
                    }
                }
            }
            if tr.pcm_fifo.len() >= FRAME_SAMPLES {
                for slot in self.dec_buf.iter_mut() {
                    *slot = tr.pcm_fifo.pop_front().unwrap_or(0.0);
                }
                self.mixer.add(&self.dec_buf, 1.0);
                if concealed_this_tick {
                    tr.note_concealed(lost_this_tick);
                } else if fec_this_tick {
                    tr.note_fec_recovered();
                } else {
                    tr.note_played();
                }
            } else if silence_hit && !tr.pcm_fifo.is_empty() {
                self.dec_buf.fill(0.0);
                for slot in self.dec_buf.iter_mut() {
                    match tr.pcm_fifo.pop_front() {
                        Some(s) => *slot = s,
                        None => break,
                    }
                }
                self.mixer.add(&self.dec_buf, 1.0);
                tr.was_concealed = false;
                tr.note_played();
            } else if silence_hit {
                tr.was_concealed = false;
            }
        }
        self.mixer.finish(&mut self.mix_out);
        if let Some(proc) = self.capture_processor.as_mut() {
            proc.feed_render(&self.mix_out);
        }
        &self.mix_out
    }

    fn stats_snapshot(&mut self, seq: u64) -> (Vec<TrackRxStats>, AudioHealthStats) {
        let mut by_receiver: Vec<(u64, TrackRxStats)> = Vec::with_capacity(self.rx_tracks.len());
        let mut max_glitch_ms = 0u32;
        let mut seen = HashSet::with_capacity(self.rx_tracks.len());

        // Sort newest-first so duplicate receiver_ids keep the most recently active stream.
        let mut entries: Vec<&RxTrackState> = self
            .rx_tracks
            .values()
            .filter(|tr| tr.receiver_id != 0)
            .collect();
        entries.sort_by(|a, b| {
            b.last_used_ms
                .cmp(&a.last_used_ms)
                .then_with(|| a.receiver_id.cmp(&b.receiver_id))
        });

        for tr in entries {
            if tr.max_glitch_ms > max_glitch_ms {
                max_glitch_ms = tr.max_glitch_ms;
            }
            if seen.insert(tr.receiver_id) {
                by_receiver.push((tr.last_used_ms, tr.stats()));
            }
        }

        // Sort deterministically by receiver_id before rotating/slicing to MAX_STATS_TRACKS.
        by_receiver.sort_by_key(|(_, s)| s.track_id);
        let total = by_receiver.len();
        let mut tracks = Vec::with_capacity(total.min(MAX_STATS_TRACKS));
        if total <= MAX_STATS_TRACKS {
            tracks.extend(by_receiver.into_iter().map(|(_, s)| s));
        } else {
            let start = self.stats_cursor % total;
            for i in 0..MAX_STATS_TRACKS {
                tracks.push(by_receiver[(start + i) % total].1);
            }
            self.stats_cursor = (start + MAX_STATS_TRACKS) % total;
        }

        let ring_drops = self
            .capture_dropped_samples
            .load(Ordering::Relaxed)
            .div_ceil(FRAME_SAMPLES as u64)
            .min(u32::MAX as u64) as u32;
        let health = AudioHealthStats {
            max_glitch_ms,
            uplink_drops: self
                .uplink_drops
                .saturating_add(self.capture_drops)
                .saturating_add(ring_drops),
        };
        while !tracks.is_empty() && estimate_qst1_bytes(seq, &tracks, health) > MAX_STATS_FRAME {
            tracks.pop();
        }
        (tracks, health)
    }

    fn maybe_send_stats(&mut self, now_ms: u64, client: &SigClient) {
        if self.media_blocked.load(Ordering::Acquire)
            || !client.media_capable()
            || !matches!(
                client.state(),
                ClientState::Attached | ClientState::Handover
            )
        {
            return;
        }
        if now_ms.saturating_sub(self.last_stats_ms) < STATS_INTERVAL_MS {
            return;
        }
        let mut reports: Vec<ReportBlock> = Vec::with_capacity(self.rx_tracks.len().min(31));
        for tr in self.rx_tracks.values_mut() {
            if reports.len() >= 31 {
                break;
            }
            if tr.primary_ssrc != 0 {
                if let Some(ss) = tr.source_stats.as_mut() {
                    if ss.received > 0 {
                        reports.push(ss.report_block(tr.primary_ssrc, now_ms));
                    }
                }
            }
        }
        if !reports.is_empty() {
            let rr = [RtcpPacket::ReceiverReport {
                ssrc: self.packetizer.ssrc,
                reports,
            }];
            self.nack_buf.clear();
            if write_compound(&rr, &mut self.nack_buf).is_ok() {
                let _ = client.send_rtcp(&self.nack_buf);
            }
        }
        let next_seq = self.stats_seq.wrapping_add(1).max(1);
        let (tracks, health) = self.stats_snapshot(next_seq);
        if tracks.is_empty() && health.uplink_drops == 0 {
            return;
        }
        self.last_stats_ms = now_ms;
        self.stats_seq = next_seq;
        if client
            .send_stats(self.stats_seq, false, &tracks, health)
            .is_err()
        {
            self.stats_send_failures = self.stats_send_failures.saturating_add(1);
        }
    }

    fn final_stats(&mut self) -> Option<(u64, Vec<TrackRxStats>, AudioHealthStats)> {
        let next_seq = self.stats_seq.wrapping_add(1).max(1);
        let (tracks, health) = self.stats_snapshot(next_seq);
        if tracks.is_empty() && health.uplink_drops == 0 {
            return None;
        }
        self.stats_seq = next_seq;
        Some((self.stats_seq, tracks, health))
    }

    fn close_decoders(&mut self) {
        for ssrc in self.rx_tracks.keys().copied().collect::<Vec<_>>() {
            self.codec.close(ssrc);
        }
        self.rx_tracks.clear();
        self.ssrc_alias.clear();
    }
}

// -----------------------------------------------------------------------------
// Host control commands + Host
// -----------------------------------------------------------------------------

enum Ctl {
    Join,
    Publish {
        tracks: Vec<Track>,
        reply: std_mpsc::SyncSender<Result<(), HostError>>,
        cancelled: Arc<AtomicBool>,
        cancel: Arc<Notify>,
        deadline: Instant,
    },
    PublishCommitted {
        seq: u64,
        tracks: Vec<Track>,
    },
    Subscribe {
        subs: Vec<TrackSubscription>,
        reply: std_mpsc::SyncSender<Result<(), HostError>>,
        cancelled: Arc<AtomicBool>,
        cancel: Arc<Notify>,
        deadline: Instant,
    },
    SendEvent {
        name: String,
        data: Vec<u8>,
        reply: std_mpsc::SyncSender<Result<(), HostError>>,
        cancelled: Arc<AtomicBool>,
        cancel: Arc<Notify>,
        deadline: Instant,
    },
    Mute(bool),
    SetParticipantMuted(String, bool),
    SetCaptureProcessor(Option<Box<dyn AudioProcessor>>),
    TerminalE2ee,
    RemoteClosed,
    Leave,
}

struct DoneSignal {
    done: Mutex<bool>,
    cv: Condvar,
}

impl DoneSignal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            done: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn mark_done(&self) {
        if let Ok(mut d) = self.done.lock() {
            *d = true;
            self.cv.notify_all();
        }
    }

    fn wait(&self) {
        let Ok(mut d) = self.done.lock() else {
            return;
        };
        while !*d {
            match self.cv.wait(d) {
                Ok(next) => d = next,
                Err(_) => return,
            }
        }
    }
}

struct ShutdownGuard {
    events: Arc<EventQueue>,
    tokens: Arc<TokenBroker>,
    rtp_q: Arc<InboundRtpQueue>,
    rtcp_q: Arc<InboundRtcpQueue>,
    done: Arc<DoneSignal>,
    thread_panic_closed: Arc<AtomicBool>,
}

impl Drop for ShutdownGuard {
    fn drop(&mut self) {
        if std::thread::panicking() && !self.thread_panic_closed.swap(true, Ordering::AcqRel) {
            self.events.push_reliable(
                EventPriority::Critical,
                json!({
                    "type": "error",
                    "code": "internal_error",
                    "message": "host worker panicked",
                })
                .to_string(),
            );
            self.events.push_reliable(
                EventPriority::Critical,
                json!({
                    "type": "closed",
                    "code": "internal_error",
                })
                .to_string(),
            );
        }
        self.tokens.close();
        self.rtp_q.close();
        self.rtcp_q.close();
        self.events.close();
        self.done.mark_done();
    }
}

fn run_host_runtime<F: FnOnce(&tokio::runtime::Runtime)>(
    rt: tokio::runtime::Runtime,
    timeout: Duration,
    f: F,
) -> std::thread::Result<()> {
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&rt)));
    rt.shutdown_timeout(timeout);
    res
}

/// Thread-safe Signal v2 client host with lock-free PCM rings, plain Opus codec,
/// RTP packetization/playout, periodic QST1 stats, and a poll-only JSON event queue.
pub struct Host {
    client: SigClient,
    ctl: mpsc::UnboundedSender<Ctl>,
    events: Arc<EventQueue>,
    tokens: Arc<TokenBroker>,
    media_blocked: Arc<AtomicBool>,
    capture_muted: Arc<AtomicBool>,
    muted_participants: Arc<Mutex<HashSet<String>>>,
    has_muted_participants: Arc<AtomicBool>,
    has_snapshot: Arc<AtomicBool>,
    capture: Mutex<rtrb::Producer<f32>>,
    capture_notify: Arc<Notify>,
    capture_dropped_samples: Arc<AtomicU64>,
    render: Mutex<rtrb::Consumer<f32>>,
    render_notify: Arc<Notify>,
    thread: Mutex<Option<JoinHandle<()>>>,
    done: Arc<DoneSignal>,
    left: AtomicBool,
    call_cid: String,
    unified_session_id: String,
    codecs: Vec<CodecId>,
    local_ssrc: u32,
    local_rtx_ssrc: u32,
    #[cfg(test)]
    active_pub_ssrc: Arc<AtomicU32>,
}

impl Host {
    /// Start the host thread using strict TLS verification (`ca_pem`, OS PEM root bundles,
    /// or Android CA certificate directories). Fails closed if no roots are available or if
    /// `cfg.e2ee` is `true`.
    pub fn new(cfg: HostConfig) -> anyhow::Result<Self> {
        if cfg.e2ee {
            anyhow::bail!("e2ee is not supported by the Android audio host");
        }
        parse_connector_target(&cfg.url, WS_PATH)
            .map_err(|e| anyhow::anyhow!("invalid url: {e}"))?;
        if cfg.call_cid.trim().is_empty() {
            anyhow::bail!("call_cid is required");
        }
        let connector = default_connector(&cfg.ca_pem)?;
        Self::new_with_connector(cfg, connector)
    }

    pub(crate) fn new_with_connector(
        cfg: HostConfig,
        connector: Arc<dyn Connector>,
    ) -> anyhow::Result<Self> {
        if cfg.e2ee {
            anyhow::bail!("e2ee is not supported by the Android audio host");
        }
        parse_connector_target(&cfg.url, WS_PATH)
            .map_err(|e| anyhow::anyhow!("invalid url: {e}"))?;
        if cfg.call_cid.trim().is_empty() {
            anyhow::bail!("call_cid is required");
        }
        let bitrate = if cfg.bitrate > 0 {
            cfg.bitrate
        } else {
            DEFAULT_BITRATE
        };
        let codec = OpusCodec::new(bitrate)?;
        let local_ssrc: u32 = rand::random::<u32>().max(1);
        let local_rtx_ssrc: u32 = if cfg.rtx {
            alloc_distinct_rtx_ssrc(local_ssrc)
        } else {
            0
        };
        let events = EventQueue::new();
        let tokens = TokenBroker::new(cfg.initial_token, Arc::clone(&events));
        let media_blocked = Arc::new(AtomicBool::new(false));
        let transport_is_quic = Arc::new(AtomicBool::new(false));
        let capture_muted = Arc::new(AtomicBool::new(false));
        let muted_participants = Arc::new(Mutex::new(HashSet::new()));
        let has_muted_participants = Arc::new(AtomicBool::new(false));
        let inbound_dirty = Arc::new(AtomicBool::new(false));
        let inbound_auth_gen = Arc::new(AtomicU64::new(0));
        let has_snapshot = Arc::new(AtomicBool::new(false));
        let closed_once = Arc::new(AtomicBool::new(false));
        let done = DoneSignal::new();

        let (ctl_tx, ctl_rx) = mpsc::unbounded_channel();
        let listener = Arc::new(HostListener {
            events: Arc::clone(&events),
            ctl: ctl_tx.clone(),
            media_blocked: Arc::clone(&media_blocked),
            transport_is_quic: Arc::clone(&transport_is_quic),
            inbound_dirty: Arc::clone(&inbound_dirty),
            inbound_auth_gen: Arc::clone(&inbound_auth_gen),
            has_snapshot: Arc::clone(&has_snapshot),
            last_epoch: AtomicU32::new(0),
            last_generation: AtomicU32::new(0),
            last_session: Mutex::new(String::new()),
            closed_once: AtomicBool::new(false),
        });
        let codecs = if cfg.publish_audio {
            vec![CodecId::Opus]
        } else {
            Vec::new()
        };
        let mut sig_cfg = SigClientConfig::new(cfg.url, cfg.call_cid.clone(), connector);
        sig_cfg.unified_session_id = cfg.unified_session_id.clone();
        sig_cfg.codecs = codecs.clone();
        sig_cfg.include_metadata = cfg.include_metadata;
        sig_cfg.e2ee = false;
        sig_cfg.tokens = Some(Arc::new(TokenProviderBroker(Arc::clone(&tokens))));
        sig_cfg.listener = Some(listener);
        sig_cfg.token_timeout = DEFAULT_TOKEN_TIMEOUT;
        if cfg.allow_cross_host_migrate {
            let entry_url = sig_cfg.url.clone();
            sig_cfg.migrate_policy = Some(Arc::new(move |target| {
                is_valid_migrate_url(&entry_url, target)
            }));
        }

        let client = SigClient::new(sig_cfg);
        let rtp_q = InboundRtpQueue::new(Arc::clone(&inbound_dirty));
        let rtcp_q = InboundRtcpQueue::new();
        client.set_media_sink(Some(Arc::new(HostMediaSink {
            queue: Arc::clone(&rtp_q),
            rtcp_queue: Arc::clone(&rtcp_q),
        })));

        let (cap_tx, cap_rx) = rtrb::RingBuffer::new(RING);
        let (ren_tx, ren_rx) = rtrb::RingBuffer::new(RING);
        let capture_notify = Arc::new(Notify::new());
        let render_notify = Arc::new(Notify::new());
        let capture_dropped_samples = Arc::new(AtomicU64::new(0));
        let mut audio = AudioPipeline::new(
            codec,
            local_ssrc,
            cfg.publish_audio,
            Arc::clone(&media_blocked),
            Arc::clone(&capture_dropped_samples),
        );
        audio.configure_red_rtx(local_rtx_ssrc, cfg.red, cfg.rtx, transport_is_quic);
        audio.set_inbound_auth_gen(inbound_auth_gen);
        audio.set_muted_participants_store(
            Arc::clone(&muted_participants),
            Arc::clone(&has_muted_participants),
        );
        #[cfg(test)]
        let active_pub_ssrc = Arc::clone(&audio.active_pub_ssrc);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let ev_q = Arc::clone(&events);
        let tok_b = Arc::clone(&tokens);
        let done_sig = Arc::clone(&done);
        let client_for_loop = client.clone();
        let publish_audio = cfg.publish_audio;
        let pub_red = cfg.red;
        let pub_rtx = cfg.rtx;
        let ctl_for_loop = ctl_tx.clone();
        let cap_notify_loop = Arc::clone(&capture_notify);
        let ren_notify_loop = Arc::clone(&render_notify);
        let thread = std::thread::Builder::new()
            .name("piccolo-host".into())
            .spawn(move || {
                let _guard = ShutdownGuard {
                    events: Arc::clone(&ev_q),
                    tokens: Arc::clone(&tok_b),
                    rtp_q: Arc::clone(&rtp_q),
                    rtcp_q: Arc::clone(&rtcp_q),
                    done: Arc::clone(&done_sig),
                    thread_panic_closed: Arc::clone(&closed_once),
                };
                let res = run_host_runtime(rt, RT_SHUTDOWN_TIMEOUT, |rt| {
                    rt.block_on(host_loop(
                        client_for_loop,
                        audio,
                        local_ssrc,
                        local_rtx_ssrc,
                        publish_audio,
                        pub_red,
                        pub_rtx,
                        ctl_for_loop,
                        ctl_rx,
                        rtp_q,
                        rtcp_q,
                        inbound_dirty,
                        cap_rx,
                        cap_notify_loop,
                        ren_tx,
                        ren_notify_loop,
                    ));
                });
                if res.is_err() && !closed_once.swap(true, Ordering::AcqRel) {
                    ev_q.push_reliable(
                        EventPriority::Critical,
                        json!({
                            "type": "error",
                            "code": "internal_error",
                            "message": "host worker panicked",
                        })
                        .to_string(),
                    );
                    ev_q.push_reliable(
                        EventPriority::Critical,
                        json!({
                            "type": "closed",
                            "code": "internal_error",
                        })
                        .to_string(),
                    );
                }
            })?;

        Ok(Self {
            client,
            ctl: ctl_tx,
            events,
            tokens,
            media_blocked,
            capture_muted,
            muted_participants,
            has_muted_participants,
            has_snapshot,
            capture: Mutex::new(cap_tx),
            capture_notify,
            capture_dropped_samples,
            render: Mutex::new(ren_rx),
            render_notify,
            thread: Mutex::new(Some(thread)),
            done,
            left: AtomicBool::new(false),
            call_cid: cfg.call_cid,
            unified_session_id: cfg.unified_session_id,
            codecs,
            local_ssrc,
            local_rtx_ssrc,
            #[cfg(test)]
            active_pub_ssrc,
        })
    }

    /// Local uplink SSRC reserved when `publish_audio` is enabled.
    pub fn local_ssrc(&self) -> u32 {
        self.local_ssrc
    }

    /// Local uplink RTX SSRC (`0` when `rtx` is disabled).
    pub fn local_rtx_ssrc(&self) -> u32 {
        self.local_rtx_ssrc
    }

    /// Returns `true` when the active signaling link supports media flows (`RTP`, `RTCP`, `QST1`)
    /// over QUIC datagrams or TLS/TCP/WSS tunneling, and media has not been blocked by an
    /// unsupported E2EE requirement.
    pub fn media_capable(&self) -> bool {
        !self.media_blocked.load(Ordering::Acquire) && self.client.media_capable()
    }

    /// Start connecting (`Attach(Join)`). Non-blocking; observe progress via [`Self::poll_event`].
    pub fn join(&self) {
        let _ = self.ctl.send(Ctl::Join);
    }

    /// Supply a fresh join JWT in response to a `token_required` event carrying `request_id`.
    /// Passing `request_id == 0` pre-seeds the token before `join()`. Stale or unknown IDs are ignored.
    pub fn supply_token(&self, request_id: u64, jwt: String) {
        self.tokens.supply(request_id, jwt);
    }

    /// Declaratively replace desired uplink tracks from a strict JSON array of track descriptors.
    /// Validation errors never disturb previously committed or default audio publication.
    pub fn publish_json(&self, tracks_json: &str) -> anyhow::Result<()> {
        self.publish_json_timeout(tracks_json, CTL_TIMEOUT)
    }

    pub(crate) fn publish_json_timeout(
        &self,
        tracks_json: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let tracks = parse_tracks_json(tracks_json)
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?;
        validate_publish_tracks(
            &tracks,
            &self.call_cid,
            &self.unified_session_id,
            &self.codecs,
        )
        .map_err(|e| HostError::InvalidArgument(e.to_string()))?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(Notify::new());
        let (tx, rx) = std_mpsc::sync_channel(1);
        self.ctl
            .send(Ctl::Publish {
                tracks,
                reply: tx,
                cancelled: Arc::clone(&cancelled),
                cancel: Arc::clone(&cancel),
                deadline: Instant::now() + timeout,
            })
            .map_err(|_| HostError::State("host closed".into()))?;
        match rx.recv_timeout(timeout) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.into()),
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                cancelled.store(true, Ordering::Release);
                cancel.notify_one();
                Err(HostError::State("publish timed out".into()).into())
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                Err(HostError::State("host closed".into()).into())
            }
        }
    }

    /// Declaratively replace desired subscriptions from a strict JSON array of descriptors.
    /// Numeric-only subscriptions (without `session_id`) are rejected before the first snapshot.
    pub fn subscribe_json(&self, subs_json: &str) -> anyhow::Result<()> {
        self.subscribe_json_timeout(subs_json, CTL_TIMEOUT)
    }

    pub(crate) fn subscribe_json_timeout(
        &self,
        subs_json: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        let subs = parse_subscriptions_json(subs_json)
            .map_err(|e| HostError::InvalidArgument(format!("{e:#}")))?;
        validate_subscriptions(&subs).map_err(|e| HostError::InvalidArgument(e.to_string()))?;
        if !self.has_snapshot.load(Ordering::Acquire)
            && subs.iter().any(|s| s.session_id.is_empty())
        {
            return Err(HostError::InvalidArgument(
                "numeric-only subscription requires an active call snapshot; specify session_id before join"
                    .into(),
            )
            .into());
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(Notify::new());
        let (tx, rx) = std_mpsc::sync_channel(1);
        self.ctl
            .send(Ctl::Subscribe {
                subs,
                reply: tx,
                cancelled: Arc::clone(&cancelled),
                cancel: Arc::clone(&cancel),
                deadline: Instant::now() + timeout,
            })
            .map_err(|_| HostError::State("host closed".into()))?;
        match rx.recv_timeout(timeout) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.into()),
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                cancelled.store(true, Ordering::Release);
                cancel.notify_one();
                Err(HostError::State("subscribe timed out".into()).into())
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                Err(HostError::State("host closed".into()).into())
            }
        }
    }

    /// Send a reliable `CustomEvent` on the ordered signaling stream.
    pub fn send_event(&self, name: &str, data: &[u8]) -> Result<(), HostError> {
        if !validate_custom_event(name, data, true) {
            return Err(HostError::InvalidArgument("invalid custom event".into()));
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(Notify::new());
        let (tx, rx) = std_mpsc::sync_channel(1);
        self.ctl
            .send(Ctl::SendEvent {
                name: name.to_owned(),
                data: data.to_vec(),
                reply: tx,
                cancelled: Arc::clone(&cancelled),
                cancel: Arc::clone(&cancel),
                deadline: Instant::now() + CTL_TIMEOUT,
            })
            .map_err(|_| HostError::State("host closed".into()))?;
        match rx.recv_timeout(CTL_TIMEOUT) {
            Ok(res) => res,
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                cancelled.store(true, Ordering::Release);
                cancel.notify_one();
                Err(HostError::State("send_event timed out".into()))
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                Err(HostError::State("host closed".into()))
            }
        }
    }

    /// Send an unreliable `CustomEvent` on `FLOW_EPHEMERAL`. Returns `Ok(false)` if dropped.
    pub fn send_unreliable_event(&self, name: &str, data: &[u8]) -> Result<bool, HostError> {
        if !validate_custom_event(name, data, false) {
            return Err(HostError::InvalidArgument("invalid custom event".into()));
        }
        self.client
            .send_unreliable_event(name, data)
            .map_err(|e| match e {
                SignalError::Invalid(m) => HostError::InvalidArgument(m.into()),
                other => HostError::State(other.to_string()),
            })
    }

    /// Trigger a make-before-break handover on the active endpoint (Wi-Fi <-> cellular).
    pub fn network_changed(&self) {
        self.client.network_changed();
    }

    /// Mute or unmute uplink audio encoding (advances RTP timeline without sending silence).
    pub fn set_muted(&self, muted: bool) {
        self.capture_muted.store(muted, Ordering::Release);
        let _ = self.ctl.send(Ctl::Mute(muted));
    }

    /// Locally mute or unmute a remote participant by `session_id`.
    /// Drops inbound RTP packets and evicts decoder state independently of `Subscribe`
    /// and survives cross-SFU migration.
    pub fn set_participant_muted(&self, session_id: &str, muted: bool) {
        if session_id.is_empty() {
            return;
        }
        {
            let mut set = self
                .muted_participants
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if muted {
                set.insert(session_id.to_owned());
            } else {
                set.remove(session_id);
            }
            self.has_muted_participants
                .store(!set.is_empty(), Ordering::Release);
        }
        let _ = self
            .ctl
            .send(Ctl::SetParticipantMuted(session_id.to_owned(), muted));
    }

    /// Installs or clears an in-place capture processor (runs before Opus encode).
    pub fn set_capture_processor(&self, processor: Option<Box<dyn AudioProcessor>>) {
        let _ = self.ctl.send(Ctl::SetCaptureProcessor(processor));
    }

    /// Push 48 kHz mono float capture PCM. Returns samples taken (drops excess when full).
    pub fn push_capture(&self, pcm: &[f32]) -> usize {
        let (written, ready) = {
            let Ok(mut p) = self.capture.lock() else {
                self.note_capture_dropped_samples(pcm.len() as u64);
                return 0;
            };
            let muted = self.capture_muted.load(Ordering::Acquire);
            let n = pcm.len().min(p.slots());
            let written = if let Ok(mut c) = p.write_chunk(n) {
                let (a, b) = c.as_mut_slices();
                if muted {
                    a.fill(0.0);
                    b.fill(0.0);
                } else {
                    a.copy_from_slice(&pcm[..a.len()]);
                    b.copy_from_slice(&pcm[a.len()..n]);
                }
                c.commit_all();
                n
            } else {
                0
            };
            let ready = written > 0 && RING - p.slots() >= FRAME_SAMPLES;
            (written, ready)
        };
        if ready {
            self.capture_notify.notify_one();
        }
        let dropped = pcm.len().saturating_sub(written) as u64;
        if dropped > 0 {
            self.note_capture_dropped_samples(dropped);
        }
        written
    }

    /// Record capture samples rejected before entering the ring (e.g. unsubmitted JNI tail).
    pub fn note_capture_dropped_samples(&self, samples: u64) {
        if samples > 0 {
            self.capture_dropped_samples
                .fetch_add(samples, Ordering::Relaxed);
        }
    }

    /// Total capture samples dropped before entering the encode pipeline.
    pub fn capture_dropped_samples(&self) -> u64 {
        self.capture_dropped_samples.load(Ordering::Relaxed)
    }

    /// Pull 48 kHz mono float playout PCM. Fills `out` (zeroing any unfilled tail).
    pub fn pull_render(&self, out: &mut [f32]) -> usize {
        let (n, low) = match self.render.lock() {
            Ok(mut c) => {
                let n = out.len().min(c.slots());
                if let Ok(r) = c.read_chunk(n) {
                    let (a, b) = r.as_slices();
                    out[..a.len()].copy_from_slice(a);
                    out[a.len()..n].copy_from_slice(b);
                    r.commit_all();
                }
                (n, c.slots() < RENDER_AHEAD)
            }
            Err(_) => (0, false),
        };
        if low {
            self.render_notify.notify_one();
        }
        out[n..].fill(0.0);
        n
    }

    /// Send one raw RTP packet on Flow 0 (QUIC datagram or TCP/WSS tunnel).
    pub fn send_rtp(&self, pkt: &[u8]) -> bool {
        if self.media_blocked.load(Ordering::Acquire) {
            return false;
        }
        self.client.send_rtp(pkt)
    }

    /// Send one raw RTCP packet on Flow 1 (QUIC datagram or TCP/WSS tunnel).
    pub fn send_rtcp(&self, pkt: &[u8]) -> bool {
        if self.media_blocked.load(Ordering::Acquire) {
            return false;
        }
        self.client.send_rtcp(pkt)
    }

    /// Resolve an inbound RTP or RTX SSRC + payload type to its full media route JSON (`"null"` if unknown).
    pub fn resolve_ssrc_media_json(&self, ssrc: u32, payload_type: u8) -> String {
        match self.client.resolve_ssrc_media(ssrc, payload_type) {
            Some(r) => json!({
                "participant_id": r.participant_id,
                "track_id": r.track_id,
                "receiver_id": r.receiver_id,
                "layer_index": r.layer_index,
                "is_rtx": r.is_rtx,
                "is_red": r.is_red,
                "track_type": track_type_str(r.track_type),
                "codec": codec_id_str(r.codec),
                "payload_type": r.payload_type,
            })
            .to_string(),
            None => "null".into(),
        }
    }

    /// Resolve an inbound RTP or RTX SSRC to its track route JSON (`"null"` if unknown).
    pub fn resolve_ssrc_json(&self, ssrc: u32) -> String {
        match self.client.resolve_ssrc(ssrc) {
            Some(r) => json!({
                "participant_id": r.participant_id,
                "track_id": r.track_id,
                "receiver_id": r.receiver_id,
                "layer_index": r.layer_index,
                "is_rtx": r.is_rtx,
            })
            .to_string(),
            None => "null".into(),
        }
    }

    /// Current materialized call state snapshot as JSON (non-blocking).
    pub fn snapshot_json(&self) -> String {
        snapshot_to_json(&self.client.snapshot(), self.media_capable())
    }

    /// Next JSON event from the host, waiting up to `timeout`.
    /// Returns `None` on timeout or once closed and all queued reliable events have been drained.
    pub fn poll_event(&self, timeout: Duration) -> Option<String> {
        self.events.poll(timeout)
    }

    /// Gracefully send final `QST1` stats + `Close(LEAVE)`, drain, and wait for the host thread
    /// to terminate. Synchronous and idempotent across concurrent callers.
    pub fn leave(&self) {
        if !self.left.swap(true, Ordering::AcqRel) {
            self.tokens.close();
            let _ = self.ctl.send(Ctl::Leave);
        }
        self.done.wait();
        let t = self.thread.lock().ok().and_then(|mut t| t.take());
        if let Some(t) = t {
            let _ = t.join();
        }
    }

    /// Alias for [`Self::leave`] to satisfy explicit close semantics.
    pub fn close(&self) {
        self.leave();
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.close();
    }
}

// -----------------------------------------------------------------------------
// Host runtime loop
// -----------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn drain_network(
    audio: &mut AudioPipeline,
    client: &SigClient,
    rtp_q: &InboundRtpQueue,
    rtcp_q: &InboundRtcpQueue,
    inbound_dirty: &AtomicBool,
    t0: Instant,
    t: u64,
) {
    let q_gen = rtp_q.active_generation();
    let q_min = rtp_q.min_generation();
    if q_gen > audio.generation {
        if q_min > 0 && q_min < q_gen && client.is_draining() {
            audio.on_hitless_handover(q_min, q_gen);
        } else {
            audio.on_generation_changed(q_gen);
        }
    } else if audio.draining_gen != 0 && !client.is_draining() {
        audio.draining_gen = 0;
        rtp_q.tighten_min_generation(audio.generation);
    }
    if inbound_dirty.swap(false, Ordering::AcqRel) {
        audio.reconcile_inbound(client, t);
    }
    while let Some(pkt) = rtp_q.pop() {
        audio.ingest_rtp(pkt, client, t0, t);
    }
    while let Some((gen, rtcp_pkt)) = rtcp_q.pop() {
        audio.ingest_rtcp(gen, &rtcp_pkt, client, t);
    }
}

fn drain_capture(
    audio: &mut AudioPipeline,
    client: &SigClient,
    capture: &mut rtrb::Consumer<f32>,
    frame: &mut [f32],
    last_capture_ms: &mut Option<u64>,
    t: u64,
) {
    // Drop stale capture backlog beyond MAX_CAPTURE_BACKLOG_SAMPLES.
    let mut dropped_backlog_frames = 0u64;
    while capture.slots() > MAX_CAPTURE_BACKLOG_SAMPLES {
        if let Ok(c) = capture.read_chunk(FRAME_SAMPLES) {
            c.commit_all();
            audio.capture_drops = audio.capture_drops.saturating_add(1);
            audio.packetizer.skip_frame();
            dropped_backlog_frames = dropped_backlog_frames.saturating_add(1);
        } else {
            break;
        }
    }
    // RFC 3550 §5.1 capture-pause timestamp continuity: advance the RTP
    // timestamp across pauses >= 60 ms so receiver delay estimators do not
    // treat local mic stalls / startup waits as network jitter spikes.
    if !audio.publish_audio {
        *last_capture_ms = None;
    } else if client.media_capable() && capture.slots() >= FRAME_SAMPLES {
        if let Some(prev_ms) = *last_capture_ms {
            let buffered_ms =
                ((capture.slots() / FRAME_SAMPLES) as u64 + dropped_backlog_frames) * FRAME_MS;
            let missing_ms = t.saturating_sub(prev_ms).saturating_sub(buffered_ms);
            if missing_ms >= 60 {
                let skipped = (missing_ms / FRAME_MS).min(500);
                for _ in 0..skipped {
                    audio.packetizer.skip_frame();
                }
                audio.clear_red_history();
                audio.in_dtx_silence = false;
            }
        }
    }
    // Bound capture processing per wake to avoid burst sends and loop starvation.
    let mut sent_this_tick = 0usize;
    while sent_this_tick < MAX_CAPTURE_FRAMES_PER_TICK && capture.slots() >= FRAME_SAMPLES {
        if let Ok(c) = capture.read_chunk(FRAME_SAMPLES) {
            let (a, b) = c.as_slices();
            frame[..a.len()].copy_from_slice(a);
            frame[a.len()..].copy_from_slice(b);
            c.commit_all();
        }
        audio.capture_frame(frame, client, t);
        sent_this_tick += 1;
    }
    if sent_this_tick > 0 {
        *last_capture_ms = Some(t);
    }
}

fn refill_render(audio: &mut AudioPipeline, render: &mut rtrb::Producer<f32>, t: u64) {
    // Keep render ring at RENDER_AHEAD (10 ms) and replenish immediately on demand.
    while RING - render.slots() < RENDER_AHEAD && render.slots() >= FRAME_SAMPLES {
        let out = audio.render_frame(t);
        if let Ok(mut c) = render.write_chunk(FRAME_SAMPLES) {
            let (a, b) = c.as_mut_slices();
            let k = a.len();
            a.copy_from_slice(&out[..k]);
            b.copy_from_slice(&out[k..]);
            c.commit_all();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn host_loop(
    client: SigClient,
    mut audio: AudioPipeline,
    local_ssrc: u32,
    local_rtx_ssrc: u32,
    publish_audio: bool,
    pub_red: bool,
    pub_rtx: bool,
    ctl_tx: mpsc::UnboundedSender<Ctl>,
    mut ctl: mpsc::UnboundedReceiver<Ctl>,
    rtp_q: Arc<InboundRtpQueue>,
    rtcp_q: Arc<InboundRtcpQueue>,
    inbound_dirty: Arc<AtomicBool>,
    mut capture: rtrb::Consumer<f32>,
    capture_notify: Arc<Notify>,
    mut render: rtrb::Producer<f32>,
    render_notify: Arc<Notify>,
) {
    let t0 = Instant::now();
    let now_ms = || t0.elapsed().as_millis() as u64;
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut frame = vec![0f32; FRAME_SAMPLES];
    let mut last_capture_ms: Option<u64> = None;
    let mut joined = false;
    let mut explicit_publish = false;
    let mut published_tracks: Option<Vec<Track>> = None;
    let mut next_pub_seq = 1u64;
    let mut latest_explicit_pub_seq = 0u64;
    let mut last_mute_seq = 0u64;
    let mut mute_pub_sent_seq = 0u64;
    let latest_pub_seq = Arc::new(AtomicU64::new(0));
    let (mute_pub_tx, mut mute_pub_rx) =
        tokio::sync::watch::channel::<Option<(u64, Vec<Track>)>>(None);
    let mute_pub_client = client.clone();
    let mute_pub_seq = Arc::clone(&latest_pub_seq);
    let mute_pub_task = tokio::spawn(async move {
        while mute_pub_rx.changed().await.is_ok() {
            let pending = mute_pub_rx.borrow_and_update().clone();
            if let Some((seq, tracks)) = pending {
                if mute_pub_seq.load(Ordering::Acquire) == seq {
                    let _ = mute_pub_client.publish(tracks).await;
                }
            }
        }
    });
    let mut join_task: Option<tokio::task::JoinHandle<Result<(), SignalError>>> = None;
    let mut leaving = false;
    let mut e2ee_fatal = false;

    loop {
        if leaving || rtp_q.is_closed() {
            break;
        }
        let rtp_notified = rtp_q.notify.notified();
        let capture_notified = capture_notify.notified();
        let render_notified = render_notify.notified();
        tokio::select! {
            biased;
            c = ctl.recv() => match c {
                Some(Ctl::Join) => {
                    if !joined {
                        joined = true;
                        if publish_audio && !explicit_publish {
                            let default_tracks = vec![default_audio_track(
                                local_ssrc,
                                local_rtx_ssrc,
                                pub_red,
                                pub_rtx,
                                audio.muted,
                            )];
                            if client.publish(default_tracks.clone()).await.is_ok() {
                                audio.apply_publication(&default_tracks);
                                published_tracks = Some(default_tracks);
                            }
                        }
                        let c2 = client.clone();
                        join_task = Some(tokio::spawn(async move {
                            c2.join().await
                        }));
                    }
                }
                Some(Ctl::Publish {
                    tracks,
                    reply,
                    cancelled,
                    cancel,
                    deadline,
                }) => {
                    if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                        continue;
                    }
                    let seq = next_pub_seq;
                    next_pub_seq = next_pub_seq.saturating_add(1);
                    if !joined {
                        let res = client.publish(tracks.clone()).await;
                        match res {
                            Ok(()) => {
                                latest_explicit_pub_seq = seq;
                                latest_pub_seq.store(seq, Ordering::Release);
                                explicit_publish = true;
                                published_tracks = Some(tracks.clone());
                                audio.apply_publication(&tracks);
                                let _ = reply.try_send(Ok(()));
                            }
                            Err(SignalError::Invalid(m)) => {
                                let _ = reply.try_send(Err(HostError::InvalidArgument(m.into())));
                            }
                            Err(e) => {
                                if !matches!(e, SignalError::ClientClosed) {
                                    // SigClient::publish commits desired tracks before writing.
                                    latest_explicit_pub_seq = seq;
                                    latest_pub_seq.store(seq, Ordering::Release);
                                    explicit_publish = true;
                                    published_tracks = Some(tracks.clone());
                                    audio.apply_publication(&tracks);
                                }
                                let _ = reply.try_send(Err(HostError::State(e.to_string())));
                            }
                        }
                    } else {
                        let c2 = client.clone();
                        let ctl2 = ctl_tx.clone();
                        tokio::spawn(async move {
                            if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                                return;
                            }
                            let pub_started = Arc::new(AtomicBool::new(false));
                            let started_flag = Arc::clone(&pub_started);
                            let pub_fut = std::future::poll_fn({
                                let mut fut = Box::pin(c2.publish(tracks.clone()));
                                move |cx| {
                                    started_flag.store(true, Ordering::Release);
                                    fut.as_mut().poll(cx)
                                }
                            });
                            let outcome = tokio::select! {
                                biased;
                                _ = cancel.notified() => None,
                                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => None,
                                r = pub_fut => Some(r),
                            };
                            match outcome {
                                Some(Ok(())) => {
                                    let _ = ctl2.send(Ctl::PublishCommitted { seq, tracks });
                                    let _ = reply.try_send(Ok(()));
                                }
                                Some(Err(e)) => {
                                    // SigClient::publish commits desired tracks before writing;
                                    // keep encoder/SSRC aligned for reconnect unless client closed.
                                    if !matches!(e, SignalError::ClientClosed) {
                                        let _ = ctl2.send(Ctl::PublishCommitted { seq, tracks });
                                    }
                                    let err = match e {
                                        SignalError::Invalid(m) => {
                                            HostError::InvalidArgument(m.into())
                                        }
                                        other => HostError::State(other.to_string()),
                                    };
                                    let _ = reply.try_send(Err(err));
                                }
                                None => {
                                    // Cancelled/timed out: if poll started, SigClient already committed
                                    // desired tracks synchronously before its first .await.
                                    if pub_started.load(Ordering::Acquire)
                                        && c2.state() != ClientState::Closed
                                    {
                                        let _ = ctl2.send(Ctl::PublishCommitted { seq, tracks });
                                    }
                                    let _ = reply.try_send(Err(HostError::State(
                                        "publish timed out".into(),
                                    )));
                                }
                            }
                        });
                    }
                }
                Some(Ctl::PublishCommitted { seq, mut tracks }) => {
                    if seq >= latest_explicit_pub_seq {
                        latest_explicit_pub_seq = seq;
                        explicit_publish = true;
                        let mute_in_flight = last_mute_seq > seq;
                        let mut needs_republish = false;
                        if mute_in_flight {
                            for t in tracks.iter_mut() {
                                if t.track_type == TrackType::Audio && t.muted != audio.muted {
                                    t.muted = audio.muted;
                                    needs_republish = true;
                                }
                            }
                        }
                        published_tracks = Some(tracks.clone());
                        audio.apply_publication(&tracks);
                        if needs_republish || mute_pub_sent_seq > seq {
                            let repub_seq = next_pub_seq;
                            next_pub_seq = next_pub_seq.saturating_add(1);
                            latest_pub_seq.store(repub_seq, Ordering::Release);
                            mute_pub_sent_seq = repub_seq;
                            let _ = mute_pub_tx.send(Some((repub_seq, tracks)));
                        }
                    }
                }
                Some(Ctl::Subscribe {
                    subs,
                    reply,
                    cancelled,
                    cancel,
                    deadline,
                }) => {
                    if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                        continue;
                    }
                    if !joined {
                        let res = client.subscribe(subs).await.map_err(|e| match e {
                            SignalError::Invalid(m) => HostError::InvalidArgument(m.into()),
                            other => HostError::State(other.to_string()),
                        });
                        let _ = reply.try_send(res);
                    } else {
                        let c2 = client.clone();
                        tokio::spawn(async move {
                            if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                                return;
                            }
                            let outcome = tokio::select! {
                                biased;
                                _ = cancel.notified() => None,
                                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => None,
                                r = c2.subscribe(subs) => Some(r),
                            };
                            match outcome {
                                Some(Ok(())) => {
                                    let _ = reply.try_send(Ok(()));
                                }
                                Some(Err(e)) => {
                                    let err = match e {
                                        SignalError::Invalid(m) => {
                                            HostError::InvalidArgument(m.into())
                                        }
                                        other => HostError::State(other.to_string()),
                                    };
                                    let _ = reply.try_send(Err(err));
                                }
                                None => {
                                    let _ = reply.try_send(Err(HostError::State(
                                        "subscribe timed out".into(),
                                    )));
                                }
                            }
                        });
                    }
                }
                Some(Ctl::SendEvent {
                    name,
                    data,
                    reply,
                    cancelled,
                    cancel,
                    deadline,
                }) => {
                    if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                        continue;
                    }
                    let c2 = client.clone();
                    tokio::spawn(async move {
                        if cancelled.load(Ordering::Acquire) || Instant::now() >= deadline {
                            return;
                        }
                        let outcome = tokio::select! {
                            biased;
                            _ = cancel.notified() => None,
                            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => None,
                            r = c2.send_event(&name, &data) => Some(r),
                        };
                        let res = match outcome {
                            Some(Ok(())) => Ok(()),
                            Some(Err(SignalError::Invalid(m))) => {
                                Err(HostError::InvalidArgument(m.into()))
                            }
                            Some(Err(other)) => Err(HostError::State(other.to_string())),
                            None => Err(HostError::State("send_event timed out".into())),
                        };
                        let _ = reply.try_send(res);
                    });
                }
                Some(Ctl::Mute(m)) => {
                    let prev_muted = audio.muted;
                    audio.muted = m;
                    if prev_muted != m {
                        let mseq = next_pub_seq;
                        next_pub_seq = next_pub_seq.saturating_add(1);
                        last_mute_seq = mseq;
                    }
                    if let Some(ref mut tracks) = published_tracks {
                        let mut changed = false;
                        for t in tracks.iter_mut() {
                            if t.track_type == TrackType::Audio && t.muted != m {
                                t.muted = m;
                                changed = true;
                            }
                        }
                        if changed {
                            audio.track_muted = m;
                            let seq = next_pub_seq;
                            next_pub_seq = next_pub_seq.saturating_add(1);
                            latest_pub_seq.store(seq, Ordering::Release);
                            let updated = tracks.clone();
                            if !joined {
                                let _ = client.publish(updated).await;
                            } else {
                                mute_pub_sent_seq = seq;
                                let _ = mute_pub_tx.send(Some((seq, updated)));
                            }
                        }
                    }
                }
                Some(Ctl::SetParticipantMuted(session_id, muted)) => {
                    if muted {
                        audio.evict_muted_session(&session_id);
                    }
                }
                Some(Ctl::SetCaptureProcessor(processor)) => {
                    audio.set_capture_processor(processor);
                }
                Some(Ctl::TerminalE2ee) => {
                    e2ee_fatal = true;
                    leaving = true;
                }
                Some(Ctl::RemoteClosed) | Some(Ctl::Leave) | None => {
                    leaving = true;
                }
            },
            res = async {
                match join_task.as_mut() {
                    Some(h) => h.await,
                    None => std::future::pending().await,
                }
            }, if join_task.is_some() => {
                join_task = None;
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) | Err(_) => {
                        if client.state() == ClientState::Closed {
                            leaving = true;
                        }
                    }
                }
            }
            _ = tick.tick(), if joined => {
                if client.state() == ClientState::Closed {
                    leaving = true;
                    continue;
                }
                let t = now_ms();
                drain_network(&mut audio, &client, &rtp_q, &rtcp_q, &inbound_dirty, t0, t);
                if ctl.is_empty() {
                    drain_capture(&mut audio, &client, &mut capture, &mut frame, &mut last_capture_ms, t);
                } else {
                    capture_notify.notify_one();
                }
                refill_render(&mut audio, &mut render, t);
                audio.maybe_send_stats(t, &client);
            }
            _ = rtp_notified => {
                let t = now_ms();
                drain_network(&mut audio, &client, &rtp_q, &rtcp_q, &inbound_dirty, t0, t);
            }
            _ = capture_notified, if joined => {
                if client.state() == ClientState::Closed {
                    leaving = true;
                    continue;
                }
                let t = now_ms();
                if ctl.is_empty() {
                    drain_capture(&mut audio, &client, &mut capture, &mut frame, &mut last_capture_ms, t);
                } else {
                    capture_notify.notify_one();
                }
            }
            _ = render_notified, if joined => {
                if client.state() == ClientState::Closed {
                    leaving = true;
                    continue;
                }
                let t = now_ms();
                drain_network(&mut audio, &client, &rtp_q, &rtcp_q, &inbound_dirty, t0, t);
                refill_render(&mut audio, &mut render, t);
            }
        }
    }

    drop(mute_pub_tx);
    mute_pub_task.abort();
    if let Some(t) = join_task.take() {
        t.abort();
    }
    let final_stats = if e2ee_fatal {
        None
    } else {
        audio.final_stats()
    };
    let borrowed = final_stats
        .as_ref()
        .map(|(seq, tracks, health)| (*seq, tracks.as_slice(), *health));
    let _ = client.leave(borrowed).await;
    audio.close_decoders();
}

fn default_audio_track(ssrc: u32, rtx_ssrc: u32, red: bool, rtx: bool, muted: bool) -> Track {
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
            dtx: true,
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
fn base64_encode(input: &[u8]) -> String {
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
fn load_pem_from_dir(dir: &Path, out: &mut Vec<u8>) -> usize {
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

fn default_connector(ca_pem: &[u8]) -> anyhow::Result<Arc<dyn Connector>> {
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

fn close_code_str(code: CloseCode) -> &'static str {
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

fn track_type_str(tt: TrackType) -> &'static str {
    match tt {
        TrackType::Unspecified => "unspecified",
        TrackType::Audio => "audio",
        TrackType::Video => "video",
        TrackType::ScreenShare => "screen_share",
        TrackType::ScreenShareAudio => "screen_share_audio",
        TrackType::Unknown(_) => "unknown",
    }
}

fn parse_track_type(v: Option<&Value>) -> anyhow::Result<TrackType> {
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

fn codec_id_str(c: CodecId) -> &'static str {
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

fn parse_codec_id(v: Option<&Value>) -> anyhow::Result<CodecId> {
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

fn grants_to_json(g: &CallGrants) -> Value {
    json!({
        "can_publish_audio": g.can_publish_audio,
        "can_publish_video": g.can_publish_video,
        "can_screenshare": g.can_screenshare,
    })
}

fn publish_option_to_json(o: &PublishOption) -> Value {
    json!({
        "track_type": track_type_str(o.track_type),
        "codec": codec_id_str(o.codec),
        "max_bitrate_bps": o.max_bitrate_bps,
        "max_width": o.max_width,
        "max_height": o.max_height,
        "max_fps": o.max_fps,
        "paused": o.paused,
        "layers": o.layers.iter().map(|l| json!({
            "rid": l.rid,
            "active": l.active,
            "max_bitrate_bps": l.max_bitrate_bps,
        })).collect::<Vec<_>>(),
        "degradation_preference": o.degradation_preference,
        "track_id": o.track_id,
    })
}

fn remote_mute_to_json(m: &RemoteMute) -> Value {
    json!({
        "track_id": m.track_id,
        "reason": m.reason.to_u32(),
    })
}

fn inbound_tracks_to_json(it: &InboundTracks) -> Value {
    json!({
        "is_snapshot": it.is_snapshot,
        "tracks": it.tracks.iter().map(|t| json!({
            "receiver_id": t.receiver_id,
            "participant_id": t.participant_id,
            "track_id": t.track_id,
            "paused": t.paused,
            "ssrc": t.ssrc,
            "rtx_ssrc": t.rtx_ssrc,
        })).collect::<Vec<_>>(),
        "removed_receiver_ids": it.removed_receiver_ids,
    })
}

fn session_update_to_json(d: &SessionUpdate) -> Value {
    json!({
        "grants": d.grants.as_ref().map(grants_to_json),
        "publish_options": d.publish_options.as_ref().map(|l| {
            l.publish_options.iter().map(publish_option_to_json).collect::<Vec<_>>()
        }),
        "remote_mutes": d.remote_mutes.iter().map(remote_mute_to_json).collect::<Vec<_>>(),
        "inbound_tracks": d.inbound_tracks.as_ref().map(inbound_tracks_to_json),
        // Never expose raw resume_token bytes in event JSON.
        "has_resume_token": !d.resume_token.is_empty(),
        "resume_ttl_seconds": d.resume_ttl_seconds,
    })
}

fn track_to_json(t: &Track) -> Value {
    json!({
        "track_id": t.track_id,
        "track_type": track_type_str(t.track_type),
        "muted": t.muted,
        "paused": t.paused,
        "encodings": t.encodings.iter().map(|e| json!({
            "codec": codec_id_str(e.codec),
            "payload_type": e.payload_type,
            "rtx_payload_type": e.rtx_payload_type,
            "red_payload_type": e.red_payload_type,
            "clock_rate": e.clock_rate,
            "channels": e.channels,
            "dtx": e.dtx,
            "fmtp": e.fmtp,
        })).collect::<Vec<_>>(),
        "layers": t.layers.iter().map(|l| json!({
            "ssrc": l.ssrc,
            "rtx_ssrc": l.rtx_ssrc,
            "rid": l.rid,
            "width": l.width,
            "height": l.height,
            "fps": l.fps,
            "max_bitrate_bps": l.max_bitrate_bps,
            "inactive": l.inactive,
        })).collect::<Vec<_>>(),
    })
}

fn participant_to_json(p: &ParticipantView) -> Value {
    json!({
        "participant_id": p.participant_id,
        "backstage": p.backstage,
        "user_id": p.user_id,
        "session_id": p.session_id,
        "tracks": p.tracks.as_ref().map(|tl| tl.iter().map(track_to_json).collect::<Vec<_>>()),
        "metadata": p.metadata.as_ref().map(|m| json!({
            "name": m.name,
            "image": m.image,
            "roles": m.roles,
            "custom_b64": base64_encode(&m.custom),
            "joined_at_offset_seconds": m.joined_at_offset_seconds,
        })),
    })
}

fn snapshot_to_json(s: &CallSnapshot, media_capable: bool) -> String {
    json!({
        "epoch": s.epoch,
        "version": s.version,
        "truncated": s.truncated,
        "total": s.total,
        "anonymous": s.anonymous,
        "pins": s.pins,
        "media_capable": media_capable,
        "participants": s.participants.iter().map(|p| participant_to_json(p)).collect::<Vec<_>>(),
    })
    .to_string()
}

fn reject_unknown_keys(
    obj: &Map<String, Value>,
    allowed: &[&str],
    ctx: &str,
) -> anyhow::Result<()> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            anyhow::bail!("unknown field '{key}' in {ctx}");
        }
    }
    Ok(())
}

fn strict_u32(obj: &Map<String, Value>, key: &str) -> anyhow::Result<u32> {
    let Some(v) = obj.get(key) else {
        return Ok(0);
    };
    let Some(n) = v.as_u64() else {
        anyhow::bail!("field '{key}' must be a non-negative integer");
    };
    u32::try_from(n).map_err(|_| anyhow::anyhow!("field '{key}' overflows u32: {n}"))
}

fn strict_bool(obj: &Map<String, Value>, key: &str) -> anyhow::Result<bool> {
    let Some(v) = obj.get(key) else {
        return Ok(false);
    };
    v.as_bool()
        .ok_or_else(|| anyhow::anyhow!("field '{key}' must be a boolean"))
}

fn strict_str(obj: &Map<String, Value>, key: &str) -> anyhow::Result<String> {
    let Some(v) = obj.get(key) else {
        return Ok(String::new());
    };
    v.as_str()
        .map(String::from)
        .ok_or_else(|| anyhow::anyhow!("field '{key}' must be a string"))
}

fn strict_array<'a>(
    obj: &'a Map<String, Value>,
    key: &str,
) -> anyhow::Result<Option<&'a Vec<Value>>> {
    let Some(v) = obj.get(key) else {
        return Ok(None);
    };
    v.as_array()
        .map(Some)
        .ok_or_else(|| anyhow::anyhow!("field '{key}' must be an array"))
}

fn parse_tracks_json(tracks_json: &str) -> anyhow::Result<Vec<Track>> {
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

    let val: Value = serde_json::from_str(tracks_json)?;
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

fn parse_subscriptions_json(subs_json: &str) -> anyhow::Result<Vec<TrackSubscription>> {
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
    let val: Value = serde_json::from_str(subs_json)?;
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

// -----------------------------------------------------------------------------
// Unit & integration tests
// -----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use media_signal::proto::{
        AttachMode, Attached, CallState, Close, GoAwayReason, InboundTrack, Migrate, Participant,
        ParticipantCount, SfuEvent, SfuRequest, TrackList,
    };
    use media_signal::transport::{ReliableLink, ReliableReader, ReliableWriter};

    struct MockReader {
        rx: mpsc::UnboundedReceiver<Result<Vec<u8>, SignalError>>,
    }

    impl ReliableReader for MockReader {
        fn read_frame<'a>(
            &'a mut self,
            dst: &'a mut Vec<u8>,
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                match self.rx.recv().await {
                    Some(Ok(bytes)) => {
                        dst.clear();
                        dst.extend_from_slice(&bytes);
                        Ok(())
                    }
                    Some(Err(e)) => Err(e),
                    None => Err(SignalError::Eof),
                }
            })
        }
    }

    struct MockWriter {
        tx: mpsc::UnboundedSender<SfuRequest>,
    }

    impl ReliableWriter for MockWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                let req = SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty req"))?;
                self.tx.send(req).map_err(|_| SignalError::Eof)
            })
        }

        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    struct MockServer {
        req_rx: mpsc::UnboundedReceiver<SfuRequest>,
        ev_tx: mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>,
    }

    impl MockServer {
        fn send(&self, ev: &SfuEvent) {
            let mut buf = Vec::new();
            ev.encode_frame_into(&mut buf).unwrap();
            let _ = self.ev_tx.send(Ok(buf));
        }
    }

    struct MockConnector {
        links: Mutex<VecDeque<(String, ReliableLink)>>,
        seen: Mutex<Vec<String>>,
    }

    impl MockConnector {
        fn new() -> Self {
            Self {
                links: Mutex::new(VecDeque::new()),
                seen: Mutex::new(Vec::new()),
            }
        }

        fn push(&self, expected_url: &str) -> MockServer {
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let (req_tx, req_rx) = mpsc::unbounded_channel();
            let link = ReliableLink {
                transport: "mock",
                reader: Box::new(MockReader { rx: ev_rx }),
                writer: Box::new(MockWriter { tx: req_tx }),
            };
            self.links
                .lock()
                .unwrap()
                .push_back((expected_url.to_string(), link));
            MockServer { req_rx, ev_tx }
        }

        fn seen(&self) -> Vec<String> {
            self.seen.lock().unwrap().clone()
        }
    }

    impl Connector for MockConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<
            'a,
            Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>,
        > {
            Box::pin(async move {
                self.seen.lock().unwrap().push(target.to_string());
                match self.links.lock().unwrap().pop_front() {
                    Some((expected, link)) => {
                        assert_eq!(target, expected);
                        Ok((link, None))
                    }
                    None => Err(SignalError::Unavailable("no mock link".into())),
                }
            })
        }
    }

    fn wait_event<F>(host: &Host, timeout: Duration, mut pred: F) -> Value
    where
        F: FnMut(&Value) -> bool,
    {
        let end = Instant::now() + timeout;
        let mut seen = Vec::new();
        while Instant::now() < end {
            if let Some(raw) = host.poll_event(Duration::from_millis(25)) {
                let v: Value = serde_json::from_str(&raw).unwrap();
                if pred(&v) {
                    return v;
                }
                seen.push(raw);
            }
        }
        panic!("timed out waiting for event; seen: {seen:?}");
    }

    fn wait_req(rx: &mut mpsc::UnboundedReceiver<SfuRequest>) -> SfuRequest {
        let end = Instant::now() + Duration::from_secs(3);
        loop {
            match rx.try_recv() {
                Ok(r) => return r,
                Err(mpsc::error::TryRecvError::Empty) => {
                    assert!(Instant::now() < end, "timed out waiting for SfuRequest");
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(mpsc::error::TryRecvError::Disconnected) => panic!("mock server disconnected"),
            }
        }
    }

    fn test_cfg(url: &str, initial_token: Option<&str>) -> HostConfig {
        HostConfig {
            url: url.into(),
            call_cid: "default:android-test".into(),
            unified_session_id: "us-1".into(),
            initial_token: initial_token.map(String::from),
            ca_pem: Vec::new(),
            include_metadata: false,
            e2ee: false,
            publish_audio: true,
            bitrate: 24_000,
            red: true,
            rtx: true,
            allow_cross_host_migrate: false,
        }
    }

    fn attach_ok(
        srv: &MockServer,
        epoch: u32,
        session_id: &str,
        resume_tok: &[u8],
        e2ee_enabled: bool,
        inbound_tracks: Option<InboundTracks>,
    ) {
        srv.send(&SfuEvent::Attached(Attached {
            session_id: session_id.into(),
            resume_token: resume_tok.to_vec(),
            resume_ttl_seconds: 60,
            self_participant_id: 1,
            epoch,
            started_at_unix: 100,
            e2ee_enabled,
            session_update: Some(SessionUpdate {
                resume_token: resume_tok.to_vec(),
                resume_ttl_seconds: 60,
                inbound_tracks,
                ..Default::default()
            }),
        }));
    }

    fn snapshot_with_peer(
        srv: &MockServer,
        epoch: u32,
        version: u32,
        pid: u32,
        sid: &str,
        track_id: u32,
    ) {
        srv.send(&SfuEvent::CallState(CallState {
            epoch,
            version,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: 2,
                anonymous: 0,
            }),
            participants: vec![Participant {
                participant_id: pid,
                user_id: "peer-user-1".into(),
                session_id: sid.into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id,
                        track_type: TrackType::Video,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
    }

    fn snapshot_empty(srv: &MockServer, epoch: u32, version: u32) {
        srv.send(&SfuEvent::CallState(CallState {
            epoch,
            version,
            is_snapshot: true,
            participant_count: Some(ParticipantCount {
                total: 1,
                anonymous: 0,
            }),
            participants: vec![],
            ..Default::default()
        }));
    }

    // Minimal QST1 wire decoder matching crates/media-protocol/src/framing.rs for tests.
    fn test_put_varint(v: u64, out: &mut Vec<u8>) {
        if v <= 63 {
            out.push(v as u8);
        } else if v <= 16_383 {
            out.extend_from_slice(&((v as u16) | 0x4000).to_be_bytes());
        } else if v <= 1_073_741_823 {
            out.extend_from_slice(&((v as u32) | 0x8000_0000).to_be_bytes());
        } else {
            out.extend_from_slice(&(v | 0xc000_0000_0000_0000).to_be_bytes());
        }
    }

    fn test_get_varint(b: &[u8]) -> Result<(u64, usize), &'static str> {
        let first = *b.first().ok_or("eof")?;
        let len = 1usize << (first >> 6);
        if b.len() < len {
            return Err("short");
        }
        let mut v = (first & 0x3f) as u64;
        for &byte in &b[1..len] {
            v = (v << 8) | byte as u64;
        }
        Ok((v, len))
    }

    fn test_qst1_roundtrip(
        seq: u64,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) -> Result<Vec<TrackRxStats>, &'static str> {
        if tracks.len() > MAX_STATS_TRACKS {
            return Err("too many tracks");
        }
        let has_ext = health.max_glitch_ms > 0 || health.uplink_drops > 0;
        let mut buf = Vec::new();
        buf.push((1u8 << 4) | if has_ext { 0x02 } else { 0x00 });
        test_put_varint(seq, &mut buf);
        buf.push(tracks.len() as u8);
        for t in tracks {
            if t.concealed_ms > t.played_ms {
                return Err("concealed_ms > played_ms");
            }
            for v in [
                t.track_id as u64,
                t.source_epoch as u64,
                t.played_ms as u64,
                t.concealed_ms as u64,
                t.underruns as u64,
                t.buffer_ms as u64,
                t.packets_lost as u64,
                t.packets_recovered as u64,
            ] {
                test_put_varint(v, &mut buf);
            }
        }
        if has_ext {
            let ext_len =
                varint_len(health.max_glitch_ms as u64) + varint_len(health.uplink_drops as u64);
            test_put_varint(1, &mut buf);
            test_put_varint(ext_len as u64, &mut buf);
            test_put_varint(health.max_glitch_ms as u64, &mut buf);
            test_put_varint(health.uplink_drops as u64, &mut buf);
        }
        if buf.len() > MAX_STATS_FRAME {
            return Err("frame too long");
        }
        // Decode & enforce unique track_id (receiver_id).
        let (dec_seq, n) = test_get_varint(&buf[1..])?;
        assert_eq!(dec_seq, seq);
        let mut rem = &buf[1 + n..];
        let count = *rem.first().ok_or("eof")? as usize;
        if count > MAX_STATS_TRACKS {
            return Err("too many tracks");
        }
        rem = &rem[1..];
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let mut vals = [0u32; 8];
            for slot in &mut vals {
                let (v, k) = test_get_varint(rem)?;
                *slot = u32::try_from(v).map_err(|_| "overflow")?;
                rem = &rem[k..];
            }
            if out.iter().any(|p: &TrackRxStats| p.track_id == vals[0]) {
                return Err("duplicate receiver_id");
            }
            out.push(TrackRxStats {
                track_id: vals[0],
                source_epoch: vals[1],
                played_ms: vals[2],
                concealed_ms: vals[3],
                underruns: vals[4],
                buffer_ms: vals[5],
                packets_lost: vals[6],
                packets_recovered: vals[7],
            });
        }
        Ok(out)
    }

    fn make_opus_packet(enc: &mut OpusCodec) -> Vec<u8> {
        let pcm: Vec<f32> = (0..FRAME_SAMPLES)
            .map(|s| {
                0.25 * (2.0 * std::f32::consts::PI * 440.0 * s as f32 / SAMPLE_RATE as f32).sin()
            })
            .collect();
        let mut buf = vec![0u8; 1276];
        let n = enc.encode(&pcm, &mut buf).unwrap();
        buf.truncate(n);
        buf
    }

    struct StaticToken(&'static str);

    impl TokenProvider for StaticToken {
        fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
            let tok = self.0.as_bytes().to_vec();
            Box::pin(async move { Ok(tok) })
        }
    }

    fn test_sig_client(url: &str, call_cid: &str, conn: Arc<MockConnector>) -> SigClient {
        let mut cfg = SigClientConfig::new(url, call_cid, conn);
        cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
        cfg.migrate_policy = Some(Arc::new(|_| true));
        SigClient::new(cfg)
    }

    async fn attach_inbound_and_state_async(
        client: &SigClient,
        conn: &MockConnector,
        url: &str,
        epoch: u32,
        participants: Vec<Participant>,
        inbound: Vec<InboundTrack>,
    ) -> MockServer {
        let mut srv = conn.push(url);
        let c = client.clone();
        let j = tokio::spawn(async move { c.join().await });
        let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
            .await
            .expect("timed out waiting for Attach")
            .expect("mock server disconnected");
        attach_ok(
            &srv,
            epoch,
            "self-s",
            b"res",
            false,
            Some(InboundTracks {
                is_snapshot: true,
                tracks: inbound,
                removed_receiver_ids: vec![],
            }),
        );
        j.await.unwrap().unwrap();
        let expected_ver = if participants.is_empty() { 0 } else { 1 };
        if !participants.is_empty() {
            srv.send(&SfuEvent::CallState(CallState {
                epoch,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: participants.len() as u32 + 1,
                    anonymous: 0,
                }),
                participants,
                ..Default::default()
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while client.snapshot().version < expected_ver {
            assert!(Instant::now() < deadline, "timed out waiting for snapshot");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        srv
    }

    #[test]
    fn rtp_encode_decode_roundtrip_and_padding_ext() {
        let payload = [1u8, 2, 3, 4, 5];
        let pkt = encode_rtp(OPUS_PT, true, 0x1234, 0xdead_beef, 0x0a0b_0c0d, &payload);
        let (pt, seq, ts, ssrc, dec) = decode_rtp(&pkt).unwrap();
        assert_eq!(pt, OPUS_PT);
        assert_eq!(seq, 0x1234);
        assert_eq!(ts, 0xdead_beef);
        assert_eq!(ssrc, 0x0a0b_0c0d);
        assert_eq!(dec, payload);

        let mut ext_pkt = vec![
            0xb1, OPUS_PT, 0, 7, 0, 0, 3, 0xc0, 0, 0, 0, 42, 0, 0, 0, 99, 0xbe, 0xde, 0, 1, 1, 2,
            3, 4, 0xaa, 0xbb, 0x00, 0x02,
        ];
        let (_, seq, ts, ssrc, dec) = decode_rtp(&ext_pkt).unwrap();
        assert_eq!((seq, ts, ssrc, dec), (7, 960, 42, &[0xaa, 0xbb][..]));
        ext_pkt.truncate(8);
        assert!(decode_rtp(&ext_pkt).is_none());
    }

    #[test]
    fn rejects_invalid_config_e2ee_and_bad_ca() {
        let mut c = test_cfg("", None);
        assert!(Host::new(c.clone()).is_err());
        // Unsupported scheme rejected by parse_connector_target.
        c.url = "https://127.0.0.1:4433".into();
        assert!(Host::new(c.clone()).is_err());
        // e2ee: true rejected in both Host::new and new_with_connector.
        c.url = "wss://127.0.0.1:4433".into();
        c.e2ee = true;
        assert!(Host::new(c.clone()).is_err());
        assert!(Host::new_with_connector(c.clone(), Arc::new(MockConnector::new())).is_err());
        c.e2ee = false;
        c.call_cid = "".into();
        assert!(Host::new(c.clone()).is_err());
        c.call_cid = "default:call".into();
        c.ca_pem = b"not-a-valid-pem".to_vec();
        assert!(Host::new(c.clone()).is_err());
        if let Ok(ca) = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../dev/certs/ca.pem"
        )) {
            c.ca_pem = ca;
            let host = Host::new(c).unwrap();
            host.close();
        }
    }

    #[test]
    fn android_ca_dir_loads_valid_pems_and_fails_closed_when_empty() {
        let tmp = std::env::temp_dir().join(format!("qa-ca-dir-test-{}", rand::random::<u64>()));
        std::fs::create_dir_all(&tmp).unwrap();
        let mut empty_out = Vec::new();
        assert_eq!(load_pem_from_dir(&tmp, &mut empty_out), 0);
        assert!(empty_out.is_empty());

        std::fs::write(tmp.join("garbage.0"), b"not a pem").unwrap();
        if let Ok(ca) = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../dev/certs/ca.pem"
        )) {
            std::fs::write(tmp.join("10531352.0"), &ca).unwrap();
            let mut out = Vec::new();
            assert_eq!(load_pem_from_dir(&tmp, &mut out), 1);
            assert!(roots_from_pem(&out).is_ok());
        }
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn e2ee_enabled_in_attached_emits_error_and_closes() {
        let conn = Arc::new(MockConnector::new());
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        host.join();
        let _ = wait_req(&mut srv.req_rx);
        attach_ok(&srv, 1, "self-e2ee", b"tok", true, None);
        let err = wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "error" && v["code"] == "e2ee_unsupported"
        });
        assert_eq!(err["code"], "e2ee_unsupported");
        let _closed = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "closed");
        assert!(!host.media_capable());
        host.close();
    }

    #[test]
    fn terminal_close_exits_worker_cleanly_without_spin() {
        let conn = Arc::new(MockConnector::new());
        let mut srv = conn.push("wss://sfu.example:4433");
        let host =
            Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("bad-jwt")), conn)
                .unwrap();
        host.join();
        let _ = wait_req(&mut srv.req_rx);
        srv.send(&SfuEvent::Close(Close {
            code: CloseCode::Unauthorized,
        }));
        let closed = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "closed");
        assert_eq!(closed["code"], "unauthorized");

        // Host worker should terminate on its own without calling leave()/close().
        let start = Instant::now();
        while !*host.done.done.lock().unwrap() {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "worker thread did not exit cleanly after terminal close"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(host.poll_event(Duration::from_millis(50)).is_none());
        host.close();
    }

    #[test]
    fn true_1rtt_migration_with_populated_inbound_and_zero_followup_subscribe() {
        let conn = Arc::new(MockConnector::new());
        let mut srv1 = conn.push("wss://sfu1.example:4433");
        let mut srv2 = conn.push("wss://sfu2.example:4433");

        let mut cfg = test_cfg("wss://sfu1.example:4433", Some("jwt-initial"));
        cfg.allow_cross_host_migrate = true;
        let host = Host::new_with_connector(cfg, conn.clone()).unwrap();

        host.subscribe_json(r#"[{"session_id":"peer-sess-1","track_type":"video","rid":"q"}]"#)
            .unwrap();
        host.join();

        let SfuRequest::Attach(att1) = wait_req(&mut srv1.req_rx) else {
            panic!("expected Attach");
        };
        assert_eq!(att1.generation, 1);
        assert_eq!(
            att1.subscribe.as_ref().unwrap().subscriptions[0].session_id,
            "peer-sess-1"
        );
        assert!(matches!(att1.mode, Some(AttachMode::Join(_))));
        let active = att1.active_tracks.as_deref().unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].layers[0].ssrc, host.local_ssrc());

        attach_ok(
            &srv1,
            1,
            "self-sess-1",
            b"secret-resume-1",
            false,
            Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 9,
                    participant_id: 42,
                    track_id: 7,
                    paused: false,
                    ssrc: 0x1122_3344,
                    rtx_ssrc: 0x5566_7788,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        let att_ev = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
        assert_eq!(att_ev["url"], "wss://sfu1.example:4433");
        assert_eq!(att_ev["transport"], "mock");
        assert_eq!(att_ev["media_capable"], false);
        assert!(!att_ev.to_string().contains("secret-resume-1"));

        snapshot_with_peer(&srv1, 1, 1, 42, "peer-sess-1", 7);
        wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "state_delta"
        });

        let route: Value =
            serde_json::from_str(&host.resolve_ssrc_media_json(0x1122_3344, OPUS_PT)).unwrap();
        assert_eq!(route["participant_id"], 42);
        assert_eq!(route["track_id"], 7);
        assert_eq!(route["receiver_id"], 9);

        // Cross-SFU migrate with changed participant/track/receiver/SSRC IDs.
        srv1.send(&SfuEvent::Migrate(Migrate {
            url: "wss://sfu2.example:4433".into(),
            resume_token: b"mig-resume-2".to_vec(),
            deadline_ms: 2_000,
            reason: GoAwayReason::ShuttingDown,
        }));
        let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
            panic!("expected Attach on sfu2");
        };
        assert_eq!(att2.generation, 2);
        assert!(matches!(att2.mode, Some(AttachMode::Resume(_))));
        assert_eq!(
            att2.subscribe.as_ref().unwrap().subscriptions[0].session_id,
            "peer-sess-1"
        );

        // Target SFU returns populated InboundTracks directly in Attached with NEW IDs.
        attach_ok(
            &srv2,
            2,
            "self-sess-1",
            b"resume-after-mig",
            false,
            Some(InboundTracks {
                is_snapshot: true,
                tracks: vec![InboundTrack {
                    receiver_id: 99,
                    participant_id: 77,
                    track_id: 14,
                    paused: false,
                    ssrc: 0x9988_7766,
                    rtx_ssrc: 0,
                }],
                removed_receiver_ids: vec![],
            }),
        );
        wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "attached" && v["generation"] == 2
        });
        snapshot_with_peer(&srv2, 2, 1, 77, "peer-sess-1", 14);
        wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "state_delta" && v["epoch"] == 2
        });

        // Verify ZERO follow-up Subscribe was sent after 1-RTT reconciliation!
        std::thread::sleep(Duration::from_millis(80));
        while let Ok(req) = srv2.req_rx.try_recv() {
            assert!(
                !matches!(req, SfuRequest::Subscribe(_)),
                "unexpected redundant follow-up Subscribe after 1-RTT Attach.subscribe: {req:?}"
            );
        }

        let r2: Value = serde_json::from_str(&host.resolve_ssrc_json(0x9988_7766)).unwrap();
        assert_eq!(r2["participant_id"], 77);
        assert_eq!(r2["track_id"], 14);
        assert_eq!(r2["receiver_id"], 99);
        assert_eq!(
            conn.seen(),
            vec!["wss://sfu1.example:4433", "wss://sfu2.example:4433"]
        );

        host.leave();
        host.leave();
        host.close();
    }

    #[test]
    fn late_arriving_publisher_survives_empty_snapshot_and_migrates_in_1rtt() {
        let conn = Arc::new(MockConnector::new());
        let mut srv1 = conn.push("wss://sfu1.example:4433");
        let mut srv2 = conn.push("wss://sfu2.example:4433");

        let mut cfg = test_cfg("wss://sfu1.example:4433", Some("jwt"));
        cfg.allow_cross_host_migrate = true;
        let host = Host::new_with_connector(cfg, conn).unwrap();
        host.subscribe_json(r#"[{"session_id":"late-peer","track_type":"video"}]"#)
            .unwrap();
        host.join();
        let _ = wait_req(&mut srv1.req_rx);
        attach_ok(&srv1, 1, "self-1", b"r1", false, None);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Snapshot arrives WITHOUT late-peer.
        snapshot_empty(&srv1, 1, 1);
        wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "state_delta" && v["is_snapshot"] == true
        });

        // Delta introduces late-peer.
        srv1.send(&SfuEvent::CallState(CallState {
            epoch: 1,
            version: 2,
            is_snapshot: false,
            participants: vec![Participant {
                participant_id: 55,
                user_id: "late".into(),
                session_id: "late-peer".into(),
                tracks: Some(TrackList {
                    tracks: vec![Track {
                        track_id: 3,
                        track_type: TrackType::Video,
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }],
            ..Default::default()
        }));
        wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "state_delta" && v["version"] == 2
        });

        // Migrate -> Attach.subscribe must still carry late-peer!
        srv1.send(&SfuEvent::Migrate(Migrate {
            url: "wss://sfu2.example:4433".into(),
            resume_token: b"r2".to_vec(),
            deadline_ms: 2_000,
            reason: GoAwayReason::ShuttingDown,
        }));
        let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
            panic!("expected Attach 2");
        };
        let subs = &att2.subscribe.as_ref().unwrap().subscriptions;
        assert_eq!(subs.len(), 1, "late-arriving publisher intent must survive");
        assert_eq!(subs[0].session_id, "late-peer");
        host.close();
    }

    #[test]
    fn failed_publish_does_not_suppress_default_audio_publication() {
        let conn = Arc::new(MockConnector::new());
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        assert!(host.publish_json(r#"[{"track_id":0}]"#).is_err());
        host.join();
        let SfuRequest::Attach(att) = wait_req(&mut srv.req_rx) else {
            panic!("expected Attach");
        };
        let active = att.active_tracks.as_deref().unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].layers[0].ssrc, host.local_ssrc());
        host.close();
    }

    #[test]
    fn request_id_token_broker_ignores_stale_req_id_and_cancels_waiters() {
        let conn = Arc::new(MockConnector::new());
        let mut srv1 = conn.push("wss://sfu.example:4433");
        let mut srv2 = conn.push("wss://sfu.example:4433");

        let host =
            Host::new_with_connector(test_cfg("wss://sfu.example:4433", None), conn).unwrap();
        host.join();

        let tr1 = wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "token_required"
        });
        let req1 = tr1["request_id"].as_u64().unwrap();
        assert!(req1 >= 1);
        // Stale/wrong request_id must be ignored without satisfying req1.
        host.supply_token(req1 + 99, "wrong-jwt".into());
        assert_eq!(host.tokens.pending_count(), 1);
        host.supply_token(req1, "fresh-jwt-1".into());

        let SfuRequest::Attach(att1) = wait_req(&mut srv1.req_rx) else {
            panic!("expected Attach 1");
        };
        let Some(AttachMode::Join(j1)) = att1.mode else {
            panic!("expected Join 1");
        };
        assert_eq!(j1.token, b"fresh-jwt-1");
        attach_ok(&srv1, 1, "s1", b"r1", false, None);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Second request_id must be strictly greater; old req1 is ignored.
        srv1.send(&SfuEvent::Close(Close {
            code: CloseCode::ResumeExpired,
        }));
        let tr2 = wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "token_required"
        });
        let req2 = tr2["request_id"].as_u64().unwrap();
        assert!(req2 > req1);
        host.supply_token(req1, "stale-jwt".into());
        assert_eq!(host.tokens.pending_count(), 1);
        host.supply_token(req2, "fresh-jwt-2".into());

        let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
            panic!("expected Attach 2");
        };
        let Some(AttachMode::Join(j2)) = att2.mode else {
            panic!("expected Join 2");
        };
        assert_eq!(j2.token, b"fresh-jwt-2");
        host.close();
        assert_eq!(host.tokens.pending_count(), 0);
    }

    #[test]
    fn sequential_100_speaker_rotations_stay_bounded_and_latest_audible() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu.example:4433", "default:rot100", conn.clone());
            let srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![],
                vec![],
            )
            .await;
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);

            for i in 1u32..=100 {
                let ssrc = 10_000 + i;
                let rid = i;
                srv.send(&SfuEvent::SessionUpdate(SessionUpdate {
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: rid,
                            participant_id: i,
                            track_id: 1,
                            paused: false,
                            ssrc,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }));
                let deadline = Instant::now() + Duration::from_secs(1);
                while client.resolve_ssrc(ssrc).is_none() {
                    assert!(
                        Instant::now() < deadline,
                        "binding for speaker {i} timed out"
                    );
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                audio.reconcile_inbound(&client, i as u64 * 100);
                assert!(
                    audio.rx_tracks.len() <= MAX_RX_TRACKS,
                    "decoder count exceeded {MAX_RX_TRACKS} at speaker {i}"
                );
                for f in 0..3u16 {
                    audio.ingest_rtp(
                        InboundRtp::from_parts(
                            client.generation(),
                            t0 + Duration::from_millis(i as u64 * 100 + f as u64 * 20),
                            96, // canonical SFU Opus PT
                            f,
                            f as u32 * FRAME_SAMPLES as u32,
                            ssrc,
                            opus_pkt.clone(),
                        ),
                        &client,
                        t0,
                        i as u64 * 100 + f as u64 * 20,
                    );
                }
                if i == 100 {
                    let mut energy = 0.0f32;
                    for f in 0..4u64 {
                        let out = audio.render_frame(i as u64 * 100 + 60 + f * 20);
                        energy += out.iter().map(|s| s * s).sum::<f32>();
                    }
                    assert!(energy > 0.05, "speaker #100 must be audible, got {energy}");
                }
            }
            assert_eq!(audio.rx_tracks.len(), 1);
            assert!(audio.rx_tracks.contains_key(&10_100));
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn generation_fencing_drops_stale_rtp_and_resets_decoders() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client =
                test_sig_client("wss://sfu.example:4433", "default:genfence", conn.clone());
            let _srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![],
                vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: 7777,
                    rtx_ssrc: 0,
                }],
            )
            .await;
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);

            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 7777, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            assert_eq!(audio.rx_tracks.len(), 1);

            audio.on_generation_changed(2);
            assert!(audio.rx_tracks.is_empty());
            assert_eq!(audio.generation, 2);

            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 1, FRAME_SAMPLES as u32, 7777, opus_pkt),
                &client,
                t0,
                20,
            );
            assert!(audio.rx_tracks.is_empty());

            let dirty = Arc::new(AtomicBool::new(false));
            let q = InboundRtpQueue::new(dirty);
            q.push(InboundRtp::from_parts(1, t0, 96, 0, 0, 1, vec![1, 2, 3]));
            assert_eq!(q.len(), 1);
            q.on_generation(2);
            assert_eq!(q.len(), 0);
            q.push(InboundRtp::from_parts(1, t0, 96, 1, 960, 1, vec![1, 2, 3]));
            assert_eq!(q.len(), 0);
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn pt_96_and_111_accepted_mismatched_pt_rejected_and_qst1_roundtrips() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu.example:4433", "default:pt-qst1", conn.clone());
            // Two publishers BOTH with publisher track_id = 1, distinct receiver_ids 10 and 20!
            let _srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![
                    Participant {
                        participant_id: 2,
                        user_id: "u2".into(),
                        session_id: "p2".into(),
                        tracks: Some(TrackList {
                            tracks: vec![Track {
                                track_id: 1,
                                track_type: TrackType::Audio,
                                ..Default::default()
                            }],
                        }),
                        ..Default::default()
                    },
                    Participant {
                        participant_id: 3,
                        user_id: "u3".into(),
                        session_id: "p3".into(),
                        tracks: Some(TrackList {
                            tracks: vec![Track {
                                track_id: 1,
                                track_type: TrackType::Audio,
                                ..Default::default()
                            }],
                        }),
                        ..Default::default()
                    },
                ],
                vec![
                    InboundTrack {
                        receiver_id: 10,
                        participant_id: 2,
                        track_id: 1,
                        paused: false,
                        ssrc: 2001,
                        rtx_ssrc: 2002,
                    },
                    InboundTrack {
                        receiver_id: 20,
                        participant_id: 3,
                        track_id: 1,
                        paused: false,
                        ssrc: 3001,
                        rtx_ssrc: 0,
                    },
                ],
            )
            .await;
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);

            // Mismatched PT (98) and truncated RTX packet on SSRC 2002 rejected.
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 98, 0, 0, 2001, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 96, 0, 0, 2002, vec![0x00]),
                &client,
                t0,
                0,
            );
            assert!(audio.rx_tracks.is_empty());

            // PT 96 and PT 111 both accepted.
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 96, 0, 0, 2001, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 3001, opus_pkt),
                &client,
                t0,
                0,
            );
            assert_eq!(audio.rx_tracks.len(), 2);

            let tr = audio.rx_tracks.get_mut(&2001).unwrap();
            tr.note_played();
            tr.note_concealed(true);
            tr.note_concealed(false);
            assert_eq!(tr.played_ms, 60);
            assert_eq!(tr.concealed_ms, 40);
            tr.note_fec_recovered();
            assert_eq!(tr.played_ms, 80);
            assert_eq!(tr.concealed_ms, 40);
            assert_eq!(tr.packets_lost, 2);
            assert_eq!(tr.packets_recovered, 1);
            assert_eq!(tr.underruns, 1);

            let (tracks, health) = audio.stats_snapshot(1);
            assert_eq!(tracks.len(), 2);
            let decoded = test_qst1_roundtrip(1, &tracks, health).expect("QST1 must round-trip");
            assert_eq!(decoded[0].track_id, 10);
            assert_eq!(decoded[1].track_id, 20);
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn publish_controls_audio_sender_and_qst1_caps_at_16() {
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 1001, false, blocked, Arc::new(AtomicU64::new(0)));
        assert!(!audio.publish_audio);

        // Publishing audio enables sender with committed SSRC and PT.
        audio.apply_publication(&[Track {
            track_id: 3,
            track_type: TrackType::Audio,
            muted: false,
            paused: false,
            encodings: vec![Encoding {
                codec: CodecId::Opus,
                payload_type: 96,
                ..Default::default()
            }],
            layers: vec![Layer {
                ssrc: 0x4242,
                ..Default::default()
            }],
        }]);
        assert!(audio.publish_audio);
        assert_eq!(audio.packetizer.ssrc, 0x4242);
        assert_eq!(audio.packetizer.payload_type, 96);

        // Publishing empty list disables sender.
        audio.apply_publication(&[]);
        assert!(!audio.publish_audio);

        // 20 tracks in rx_tracks still emit <= 16 unique receiver_ids accepted by QST1.
        for i in 1u32..=20 {
            let mut tr = RxTrackState::new(100 + i, i, 1, 1, i as u64);
            tr.note_played();
            audio.rx_tracks.insert(5000 + i, tr);
        }
        let (tracks, health) = audio.stats_snapshot(1);
        assert_eq!(tracks.len(), MAX_STATS_TRACKS);
        let decoded = test_qst1_roundtrip(1, &tracks, health).expect("QST1 <= 16 must pass");
        assert_eq!(decoded.len(), MAX_STATS_TRACKS);
    }

    #[test]
    fn strict_json_validation_and_prejoin_numeric_rejection() {
        let conn = Arc::new(MockConnector::new());
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        let mut out = [1f32; 480];
        assert_eq!(host.pull_render(&mut out), 0);
        assert!(out.iter().all(|&x| x == 0.0));
        assert_eq!(host.push_capture(&[0.25; 480]), 480);
        assert_eq!(host.push_capture(&vec![0.0; RING]), RING - 480);

        // Overflowing u32 (4294967297) rejected, not truncated to 1.
        assert!(host.publish_json(r#"[{"track_id":4294967297}]"#).is_err());
        // Unknown / misspelled field rejected.
        assert!(host.publish_json(r#"[{"trck_id":1}]"#).is_err());
        // Wrong type rejected.
        assert!(host.publish_json(r#"[{"track_id":"1"}]"#).is_err());
        assert!(host
            .publish_json(r#"[{"track_id":1,"encodings":{}}]"#)
            .is_err());
        // Numeric-only pre-join subscription rejected cleanly before snapshot.
        assert!(host
            .subscribe_json(r#"[{"participant_id":42,"track_id":1}]"#)
            .is_err());

        // Valid publish / session-based subscribe succeed.
        host.publish_json(
            r#"[{"track_id":1,"track_type":"audio","encodings":[{"codec":"opus","payload_type":111,"clock_rate":48000,"channels":1,"dtx":true}],"layers":[{"ssrc":42}]}]"#,
        )
        .unwrap();
        host.subscribe_json(r#"[{"session_id":"peer-1","track_type":"video"}]"#)
            .unwrap();
        host.set_muted(true);
        host.close();
    }

    #[test]
    fn event_queue_drains_closed_then_returns_none() {
        let q = EventQueue::new();
        q.push_reliable(
            EventPriority::Critical,
            r#"{"type":"closed","code":"leave"}"#.into(),
        );
        q.close();
        let first = q.poll(Duration::from_millis(50)).unwrap();
        assert!(first.contains("\"closed\""));
        assert!(q.poll(Duration::from_millis(50)).is_none());
    }

    #[test]
    fn opus_duration_and_silence_helpers() {
        assert!(opus_silence(&[]));
        assert!(opus_silence(&[0xf8]));
        assert!(opus_silence(&[0xf8, 0xff, 0xfe]));
        assert!(!opus_silence(&[0xf8, 0x01, 0x02, 0x03]));
        // config 3 -> 60 ms = 2880 samples (code 0 = 1 frame).
        assert_eq!(opus_packet_samples(&[3 << 3]), Some(2880));
        // config 1 -> 20 ms = 960 samples.
        assert_eq!(opus_packet_samples(&[1 << 3]), Some(960));
        // config 0 -> 10 ms = 480 samples.
        assert_eq!(opus_packet_samples(&[0]), Some(480));
        // Wraparound headroom keeps earlier packet ordered before wrapped packet.
        let mut ts = TsUnwrapper::default();
        let e1 = ts.unwrap(5);
        let e0 = ts.unwrap(u32::MAX - 954);
        assert!(e0 < e1, "expected wrapped earlier ts {e0} < {e1}");
        let mut seq = SeqUnwrapper::default();
        let s1 = seq.unwrap(2);
        let s0 = seq.unwrap(u16::MAX - 1);
        assert!(s0 < s1, "expected wrapped earlier seq {s0} < {s1}");
    }

    #[test]
    fn failed_handover_preserves_committed_generation_and_downlink() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu1.example:4433", "default:failho", conn.clone());
            let srv1 = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu1.example:4433",
                1,
                vec![],
                vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: 7777,
                    rtx_ssrc: 0,
                }],
            )
            .await;
            assert_eq!(client.generation(), 1);
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);

            // Trigger migrate to sfu2, but do NOT push a mock link for sfu2 so handover fails & rolls back.
            srv1.send(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu2.example:4433".into(),
                resume_token: b"mig-fail".to_vec(),
                deadline_ms: 500,
                reason: GoAwayReason::ShuttingDown,
            }));
            let deadline = Instant::now() + Duration::from_secs(2);
            while conn.seen().len() < 2 {
                assert!(Instant::now() < deadline, "handover attempt never fired");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;

            // Committed generation MUST still be 1 after failed handover!
            assert_eq!(client.generation(), 1);
            audio.reconcile_inbound(&client, 20);
            assert_eq!(audio.generation, 1);

            // RTP from the retained generation-1 link must still be accepted.
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(20),
                    111,
                    1,
                    FRAME_SAMPLES as u32,
                    7777,
                    opus_pkt,
                ),
                &client,
                t0,
                20,
            );
            assert!(audio.rx_tracks.contains_key(&7777));
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn inherited_ssrc_bindings_survive_reconcile_and_prune_on_state_removal() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client =
                test_sig_client("wss://sfu.example:4433", "default:inherited", conn.clone());
            // InboundTrack has ssrc == 0 -> inherits publisher layer ssrc 4444.
            let srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![Participant {
                    participant_id: 2,
                    user_id: "u2".into(),
                    session_id: "p2".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 5,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 4444,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                vec![InboundTrack {
                    receiver_id: 15,
                    participant_id: 2,
                    track_id: 5,
                    paused: false,
                    ssrc: 0,
                    rtx_ssrc: 0,
                }],
            )
            .await;
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);
            audio.reconcile_inbound(&client, 0);
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 4444, opus_pkt),
                &client,
                t0,
                0,
            );
            audio.rx_tracks.get_mut(&4444).unwrap().note_played();
            let epoch_before = audio.rx_tracks.get(&4444).unwrap().source_epoch;

            // Reconciling must preserve the inherited ssrc == 0 binding and its counters.
            audio.reconcile_inbound(&client, 20);
            let tr = audio
                .rx_tracks
                .get(&4444)
                .expect("inherited binding must survive reconcile");
            assert_eq!(tr.source_epoch, epoch_before);
            assert_eq!(tr.played_ms, 20);

            // Removing participant 2 via CallState delta must clear the inherited decoder on reconcile.
            srv.send(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 2,
                is_snapshot: false,
                removed_participant_ids: vec![2],
                ..Default::default()
            }));
            let deadline = Instant::now() + Duration::from_secs(1);
            while client.snapshot().version < 2 {
                assert!(Instant::now() < deadline, "state delta not applied");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            audio.reconcile_inbound(&client, 40);
            assert!(
                !audio.rx_tracks.contains_key(&4444),
                "removed participant's inherited decoder must be pruned"
            );
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn paused_receiver_drops_rtp_without_reopening_decoder() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu.example:4433", "default:paused", conn.clone());
            let _srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![],
                vec![InboundTrack {
                    receiver_id: 9,
                    participant_id: 2,
                    track_id: 1,
                    paused: true,
                    ssrc: 8888,
                    rtx_ssrc: 0,
                }],
            )
            .await;
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);
            audio.reconcile_inbound(&client, 0);
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 8888, opus_pkt),
                &client,
                t0,
                0,
            );
            assert!(
                !audio.rx_tracks.contains_key(&8888),
                "paused receiver must not reopen decoder on RTP ingress"
            );
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn on_state_delta_marks_inbound_dirty() {
        let events = EventQueue::new();
        let (ctl_tx, _ctl_rx) = mpsc::unbounded_channel();
        let dirty = Arc::new(AtomicBool::new(false));
        let listener = HostListener {
            events,
            ctl: ctl_tx,
            media_blocked: Arc::new(AtomicBool::new(false)),
            transport_is_quic: Arc::new(AtomicBool::new(false)),
            inbound_dirty: Arc::clone(&dirty),
            inbound_auth_gen: Arc::new(AtomicU64::new(0)),
            has_snapshot: Arc::new(AtomicBool::new(false)),
            last_epoch: AtomicU32::new(1),
            last_generation: AtomicU32::new(0),
            last_session: Mutex::new("s1".into()),
            closed_once: AtomicBool::new(false),
        };
        listener.on_state_delta(StateDelta {
            epoch: 1,
            version: 2,
            is_snapshot: false,
            truncated: false,
            total: 1,
            anonymous: 0,
            pins_changed: false,
            pins: vec![],
            upserted: vec![],
            removed: vec![42],
        });
        assert!(dirty.load(Ordering::Acquire));
    }

    #[test]
    fn variable_opus_durations_10ms_40ms_60ms_decode_without_skip_or_loss() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Test 10 ms (480), 40 ms (1920), and 60 ms (2880) packets by encoding/feeding
            // valid Opus packets of each duration via libopus (via media_lite_host isn't needed
            // for multi-frame TOC; construct valid RFC 6716 code-3/code-1/code-0 packets from
            // real 20 ms encoded frames for 40 ms and 60 ms, and test 10 ms TOC directly).
            let mut enc = OpusCodec::new(24_000).unwrap();
            let base20 = make_opus_packet(&mut enc);
            // Wrap 2x 20 ms frames into a single 40 ms code-1 (CBR 2-frame) packet:
            // keep config/stereo bits (top 6 bits), set code bits = 1 (equal size).
            let mut pkt40 = Vec::with_capacity(1 + base20.len() * 2);
            pkt40.push((base20[0] & !0x03) | 0x01);
            pkt40.extend_from_slice(&base20[1..]);
            pkt40.extend_from_slice(&base20[1..]);
            assert_eq!(opus_packet_samples(&pkt40), Some(1920));

            // Wrap 3x 20 ms frames into a single 60 ms code-3 CBR packet (count = 3).
            let mut pkt60 = Vec::with_capacity(2 + base20.len() * 3);
            pkt60.push((base20[0] & !0x03) | 0x03);
            pkt60.push(0x03); // CBR, 3 frames
            pkt60.extend_from_slice(&base20[1..]);
            pkt60.extend_from_slice(&base20[1..]);
            pkt60.extend_from_slice(&base20[1..]);
            assert_eq!(opus_packet_samples(&pkt60), Some(2880));

            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu.example:4433", "default:vardur", conn.clone());
            let _srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![],
                vec![
                    InboundTrack {
                        receiver_id: 1,
                        participant_id: 2,
                        track_id: 1,
                        paused: false,
                        ssrc: 6040,
                        rtx_ssrc: 0,
                    },
                    InboundTrack {
                        receiver_id: 2,
                        participant_id: 3,
                        track_id: 1,
                        paused: false,
                        ssrc: 6060,
                        rtx_ssrc: 0,
                    },
                    InboundTrack {
                        receiver_id: 3,
                        participant_id: 4,
                        track_id: 1,
                        paused: false,
                        ssrc: 6010,
                        rtx_ssrc: 0,
                    },
                ],
            )
            .await;
            let t0 = Instant::now();

            // 40 ms packets (2 packets = 80 ms = 4 x 20 ms output frames, zero loss).
            for i in 0..2u16 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        1,
                        t0 + Duration::from_millis(i as u64 * 40),
                        111,
                        i,
                        i as u32 * 1920,
                        6040,
                        pkt40.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 40,
                );
            }
            // 60 ms packets (2 packets = 120 ms = 6 x 20 ms output frames, zero loss).
            for i in 0..2u16 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        1,
                        t0 + Duration::from_millis(i as u64 * 60),
                        111,
                        i,
                        i as u32 * 2880,
                        6060,
                        pkt60.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 60,
                );
            }
            // 10 ms packets (8 packets = 80 ms = 4 x 20 ms output frames, zero loss).
            let pkt10 = vec![0x00u8, 0x01, 0x02];
            assert_eq!(opus_packet_samples(&pkt10), Some(480));
            for i in 0..8u16 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        1,
                        t0 + Duration::from_millis(i as u64 * 10),
                        111,
                        i,
                        i as u32 * 480,
                        6010,
                        pkt10.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 10,
                );
            }

            let mut total_energy = 0.0f32;
            for tick in 0..4u64 {
                let out = audio.render_frame(40 + tick * 20);
                total_energy += out.iter().map(|s| s * s).sum::<f32>();
            }
            assert!(
                total_energy > 0.05,
                "40ms/60ms decoded audio must be audible, got {total_energy}"
            );
            let tr40 = audio.rx_tracks.get(&6040).unwrap();
            assert_eq!(tr40.packets_lost, 0, "40ms packets must not trigger loss");
            assert_eq!(tr40.played_ms, 80);
            let tr60 = audio.rx_tracks.get(&6060).unwrap();
            assert_eq!(tr60.packets_lost, 0, "60ms packets must not trigger loss");
            assert_eq!(tr60.played_ms, 80);
            // 10 ms track must step by 480 samples and consume all 8 packets without skipping!
            let tr10 = audio.rx_tracks.get(&6010).unwrap();
            assert_eq!(
                tr10.var_jitter.as_ref().unwrap().next_ts,
                Some((1u64 << 32) + 8 * 480),
                "all eight 10ms packets (8 * 480 = 3840 samples) must be consumed in order"
            );
            assert_eq!(tr10.played_ms, 80);
            assert_eq!(tr10.packets_lost, 0);
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn publish_write_failure_syncs_ssrc_for_reconnect_and_maps_error_types() {
        struct FailWriteConnector {
            links: Mutex<VecDeque<ReliableLink>>,
        }
        struct FailOnceWriter {
            fail_next: Arc<AtomicBool>,
            tx: mpsc::UnboundedSender<SfuRequest>,
        }
        impl ReliableWriter for FailOnceWriter {
            fn write_frame<'a>(
                &'a mut self,
                frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async move {
                    if self.fail_next.swap(false, Ordering::AcqRel) {
                        return Err(SignalError::Unavailable("simulated write failure".into()));
                    }
                    let req =
                        SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty req"))?;
                    self.tx.send(req).map_err(|_| SignalError::Eof)
                })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }
        impl Connector for FailWriteConnector {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<
                'a,
                Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>,
            > {
                Box::pin(async move {
                    self.links
                        .lock()
                        .unwrap()
                        .pop_front()
                        .map(|l| (l, None))
                        .ok_or_else(|| SignalError::Unavailable("no link".into()))
                })
            }
        }

        let (ev_tx1, ev_rx1) = mpsc::unbounded_channel();
        let (req_tx1, req_rx1) = mpsc::unbounded_channel();
        let fail_flag = Arc::new(AtomicBool::new(false));
        let link1 = ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx1 }),
            writer: Box::new(FailOnceWriter {
                fail_next: Arc::clone(&fail_flag),
                tx: req_tx1,
            }),
        };
        let (ev_tx2, ev_rx2) = mpsc::unbounded_channel();
        let (req_tx2, req_rx2) = mpsc::unbounded_channel();
        let link2 = ReliableLink {
            transport: "mock",
            reader: Box::new(MockReader { rx: ev_rx2 }),
            writer: Box::new(MockWriter { tx: req_tx2 }),
        };
        let conn = Arc::new(FailWriteConnector {
            links: Mutex::new(VecDeque::from([link1, link2])),
        });
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        let mut srv1 = MockServer {
            req_rx: req_rx1,
            ev_tx: ev_tx1,
        };
        let mut srv2 = MockServer {
            req_rx: req_rx2,
            ev_tx: ev_tx2,
        };
        host.join();
        let _ = wait_req(&mut srv1.req_rx);
        attach_ok(&srv1, 1, "s1", b"r1", false, None);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Validation failure maps to InvalidArgument.
        let val_err = host.publish_json(r#"[{"track_id":0}]"#).unwrap_err();
        assert!(matches!(
            val_err.downcast_ref::<HostError>(),
            Some(HostError::InvalidArgument(_))
        ));

        // Write failure maps to State error (IllegalStateException in JNI), AND reconnect
        // advertises the newly committed SSRC 0x55aa.
        fail_flag.store(true, Ordering::Release);
        let pub_err = host
            .publish_json(
                r#"[{"track_id":2,"track_type":"audio","encodings":[{"codec":"opus","payload_type":111,"clock_rate":48000,"channels":1,"dtx":true}],"layers":[{"ssrc":21930}]}]"#,
            )
            .unwrap_err();
        assert!(matches!(
            pub_err.downcast_ref::<HostError>(),
            Some(HostError::State(_))
        ));

        let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
            panic!("expected reconnect Attach");
        };
        let active2 = att2.active_tracks.as_deref().unwrap();
        assert_eq!(active2.len(), 1);
        assert_eq!(active2[0].track_id, 2);
        assert_eq!(active2[0].layers[0].ssrc, 21930);
        let deadline = Instant::now() + Duration::from_secs(1);
        while host.active_pub_ssrc.load(Ordering::Acquire) != 21930 {
            assert!(
                Instant::now() < deadline,
                "encoder packetizer SSRC must match committed reconnect SSRC 21930, got {}",
                host.active_pub_ssrc.load(Ordering::Acquire)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        host.close();
    }

    #[test]
    fn control_timeout_cancels_and_returns_state_error() {
        struct StallConnector {
            link: Mutex<Option<ReliableLink>>,
        }
        struct StallWriter {
            first: bool,
            tx: mpsc::UnboundedSender<SfuRequest>,
        }
        impl ReliableWriter for StallWriter {
            fn write_frame<'a>(
                &'a mut self,
                frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                let first = self.first;
                self.first = false;
                let tx = self.tx.clone();
                let owned = frame.to_vec();
                Box::pin(async move {
                    if !first {
                        std::future::pending::<()>().await;
                    }
                    let req =
                        SfuRequest::decode(&owned)?.ok_or(SignalError::Invalid("empty req"))?;
                    tx.send(req).map_err(|_| SignalError::Eof)
                })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }
        impl Connector for StallConnector {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<
                'a,
                Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>,
            > {
                Box::pin(async move {
                    self.link
                        .lock()
                        .unwrap()
                        .take()
                        .map(|l| (l, None))
                        .ok_or_else(|| SignalError::Unavailable("stalled".into()))
                })
            }
        }
        let (ev_tx, ev_rx) = mpsc::unbounded_channel();
        let (req_tx, mut req_rx) = mpsc::unbounded_channel();
        let conn = Arc::new(StallConnector {
            link: Mutex::new(Some(ReliableLink {
                transport: "mock",
                reader: Box::new(MockReader { rx: ev_rx }),
                writer: Box::new(StallWriter {
                    first: true,
                    tx: req_tx,
                }),
            })),
        });
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        let srv = MockServer {
            req_rx: mpsc::unbounded_channel().1,
            ev_tx,
        };
        host.join();
        let _ = wait_req(&mut req_rx);
        attach_ok(&srv, 1, "s1", b"r1", false, None);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
        // Seed peer-1 in the call snapshot so Subscribe writes immediately to the stalled writer.
        snapshot_with_peer(&srv, 1, 1, 42, "peer-1", 7);
        wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "state_delta" && v["is_snapshot"] == true
        });

        let err = host
            .subscribe_json_timeout(
                r#"[{"session_id":"peer-1","track_type":"video"}]"#,
                Duration::from_millis(80),
            )
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<HostError>(),
            Some(HostError::State(_))
        ));
        host.close();
    }

    #[test]
    fn capture_ring_drops_surface_in_qst1_uplink_drops() {
        let conn = Arc::new(MockConnector::new());
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        // Fill the ring completely, then push 480 more samples that must be dropped & counted.
        assert_eq!(host.push_capture(&vec![0.1; RING]), RING);
        assert_eq!(host.push_capture(&vec![0.2; 480]), 0);
        assert_eq!(host.capture_dropped_samples.load(Ordering::Relaxed), 480);
        host.note_capture_dropped_samples(960);
        assert_eq!(host.capture_dropped_samples.load(Ordering::Relaxed), 1440);

        let dec = OpusCodec::new(24_000).unwrap();
        let mut audio = AudioPipeline::new(
            dec,
            1001,
            true,
            Arc::new(AtomicBool::new(false)),
            Arc::clone(&host.capture_dropped_samples),
        );
        let (_, health) = audio.stats_snapshot(1);
        assert_eq!(health.uplink_drops, 2); // ceil(1440 / 960) == 2
        host.close();
    }

    struct TunnelMockServer {
        req_rx: mpsc::UnboundedReceiver<SfuRequest>,
        media_rx: mpsc::UnboundedReceiver<Vec<u8>>,
        ev_tx: mpsc::UnboundedSender<Result<Vec<u8>, SignalError>>,
    }

    impl TunnelMockServer {
        fn send_event(&self, ev: &SfuEvent) {
            let mut buf = Vec::new();
            ev.encode_frame_into(&mut buf).unwrap();
            let _ = self.ev_tx.send(Ok(buf));
        }

        fn send_flow(&self, flow: u8, payload: &[u8]) {
            let mut frame = Vec::with_capacity(1 + payload.len());
            frame.push(flow);
            frame.extend_from_slice(payload);
            let _ = self.ev_tx.send(Ok(frame));
        }
    }

    struct TunnelMockWriter {
        req_tx: mpsc::UnboundedSender<SfuRequest>,
        media_tx: mpsc::UnboundedSender<Vec<u8>>,
    }

    impl ReliableWriter for TunnelMockWriter {
        fn write_frame<'a>(
            &'a mut self,
            frame: &'a [u8],
        ) -> BoxFuture<'a, Result<(), SignalError>> {
            Box::pin(async move {
                if !frame.is_empty() && frame[0] < 0x08 {
                    self.media_tx
                        .send(frame.to_vec())
                        .map_err(|_| SignalError::Eof)
                } else {
                    let req =
                        SfuRequest::decode(frame)?.ok_or(SignalError::Invalid("empty req"))?;
                    self.req_tx.send(req).map_err(|_| SignalError::Eof)
                }
            })
        }

        fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
            Box::pin(async {})
        }
    }

    struct TunnelMockConnector {
        transport: &'static str,
        links: Mutex<VecDeque<(String, ReliableLink)>>,
    }

    impl TunnelMockConnector {
        fn new(transport: &'static str) -> Self {
            Self {
                transport,
                links: Mutex::new(VecDeque::new()),
            }
        }

        fn push(&self, expected_url: &str) -> TunnelMockServer {
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let (req_tx, req_rx) = mpsc::unbounded_channel();
            let (media_tx, media_rx) = mpsc::unbounded_channel();
            let link = ReliableLink {
                transport: self.transport,
                reader: Box::new(MockReader { rx: ev_rx }),
                writer: Box::new(TunnelMockWriter { req_tx, media_tx }),
            };
            self.links
                .lock()
                .unwrap()
                .push_back((expected_url.to_string(), link));
            TunnelMockServer {
                req_rx,
                media_rx,
                ev_tx,
            }
        }
    }

    impl Connector for TunnelMockConnector {
        fn connect<'a>(
            &'a self,
            target: &'a str,
        ) -> BoxFuture<
            'a,
            Result<(ReliableLink, Option<Arc<media_signal::QuicMediaConn>>), SignalError>,
        > {
            Box::pin(async move {
                match self.links.lock().unwrap().pop_front() {
                    Some((expected, link)) => {
                        assert_eq!(target, expected);
                        // Return `None` for QuicMediaConn so media-signal wraps tcp/ws in TunnelMediaConn.
                        Ok((link, None))
                    }
                    None => Err(SignalError::Unavailable("no tunnel mock link".into())),
                }
            })
        }
    }

    fn attach_ok_tunnel(srv: &TunnelMockServer, remote_ssrc: u32) {
        srv.send_event(&SfuEvent::Attached(Attached {
            session_id: "self-tunnel".into(),
            resume_token: b"res-tunnel".to_vec(),
            resume_ttl_seconds: 60,
            self_participant_id: 1,
            epoch: 1,
            started_at_unix: 100,
            e2ee_enabled: false,
            session_update: Some(SessionUpdate {
                resume_token: b"res-tunnel".to_vec(),
                resume_ttl_seconds: 60,
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 7,
                        participant_id: 2,
                        track_id: 1,
                        paused: false,
                        ssrc: remote_ssrc,
                        rtx_ssrc: 0,
                    }],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }),
        }));
    }

    fn assert_tunnel_media_roundtrip(transport: &'static str, url: &str) {
        let conn = Arc::new(TunnelMockConnector::new(transport));
        let mut srv = conn.push(url);
        let host = Host::new_with_connector(test_cfg(url, Some("jwt-tunnel")), conn).unwrap();
        host.join();

        let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
            panic!("expected Attach");
        };
        let remote_ssrc = 0x2233_4455;
        attach_ok_tunnel(&srv, remote_ssrc);

        let att_ev = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");
        assert_eq!(att_ev["transport"], transport);
        assert_eq!(att_ev["media_capable"], true);
        assert!(host.media_capable());
        let snap: Value = serde_json::from_str(&host.snapshot_json()).unwrap();
        assert_eq!(snap["media_capable"], true);

        // No media_unavailable error should be emitted on tunneled TCP/WSS.
        while let Some(raw) = host.poll_event(Duration::from_millis(20)) {
            let v: Value = serde_json::from_str(&raw).unwrap();
            assert!(
                !(v["type"] == "error" && v["code"] == "media_unavailable"),
                "unexpected media_unavailable error on {transport}: {v}"
            );
        }

        // Uplink: push 480 Hz tone into capture ring -> encoded Opus RTP sent on FLOW_RTP (0).
        let uplink_pcm: Vec<f32> = (0..FRAME_SAMPLES * 2)
            .map(|s| {
                0.25 * (2.0 * std::f32::consts::PI * 480.0 * s as f32 / SAMPLE_RATE as f32).sin()
            })
            .collect();
        assert_eq!(host.push_capture(&uplink_pcm), uplink_pcm.len());

        // Downlink: send 4 frames of Opus RTP prefixed with FLOW_RTP (0) over the tunnel.
        let mut enc = OpusCodec::new(24_000).unwrap();
        let opus_pkt = make_opus_packet(&mut enc);
        for i in 0..4u16 {
            let rtp = encode_rtp(
                OPUS_PT,
                i == 0,
                i,
                i as u32 * FRAME_SAMPLES as u32,
                remote_ssrc,
                &opus_pkt,
            );
            srv.send_flow(media_signal::FLOW_RTP as u8, &rtp);
        }

        // Verify inbound Opus RTP decoded through TunnelMediaConn -> AudioPipeline -> pull_render.
        let mut render_buf = vec![0f32; FRAME_SAMPLES];
        let mut total_energy = 0.0f32;
        let render_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < render_deadline && total_energy <= 0.05 {
            let n = host.pull_render(&mut render_buf);
            if n > 0 {
                total_energy += render_buf[..n].iter().map(|s| s * s).sum::<f32>();
            }
            if total_energy <= 0.05 {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(
            total_energy > 0.05,
            "inbound tunneled Opus RTP on {transport} must produce audible PCM, got energy={total_energy}"
        );

        // Verify uplink Opus RTP (FLOW_RTP) and periodic QST1 stats (FLOW_STATS) arrive.
        let mut saw_rtp = false;
        let mut saw_stats = false;
        let media_deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < media_deadline && !(saw_rtp && saw_stats) {
            match srv.media_rx.try_recv() {
                Ok(frame) => {
                    assert!(!frame.is_empty());
                    match frame[0] as u64 {
                        media_signal::FLOW_RTP => {
                            let (pt, _, _, ssrc, payload) =
                                decode_rtp(&frame[1..]).expect("valid tunneled uplink RTP");
                            assert_eq!(pt, OPUS_PT);
                            assert_eq!(ssrc, host.local_ssrc());
                            assert!(!payload.is_empty());
                            saw_rtp = true;
                        }
                        media_signal::FLOW_STATS => {
                            let stats_payload = &frame[1..];
                            assert!(
                                !stats_payload.is_empty() && (stats_payload[0] >> 4) == 1,
                                "expected QST1 v1 frame header, got {:?}",
                                stats_payload.first()
                            );
                            let (seq, seq_len) =
                                test_get_varint(&stats_payload[1..]).expect("valid QST1 seq");
                            assert!(seq >= 1);
                            let rem = &stats_payload[1 + seq_len..];
                            let count = *rem.first().expect("QST1 track count") as usize;
                            assert!(count >= 1, "expected rx track in QST1 stats");
                            let (rid, _) = test_get_varint(&rem[1..]).expect("valid receiver_id");
                            assert_eq!(rid, 7);
                            saw_stats = true;
                        }
                        media_signal::FLOW_RTCP => {
                            // Periodic RTCP Receiver Report emitted on the 1 s tick.
                        }
                        other => panic!("unexpected tunneled flow id {other}"),
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    panic!("tunnel mock writer disconnected before seeing RTP+QST1");
                }
            }
        }
        assert!(saw_rtp, "expected uplink FLOW_RTP frame on {transport}");
        assert!(
            saw_stats,
            "expected periodic FLOW_STATS QST1 frame on {transport}"
        );

        host.close();
    }

    #[test]
    fn tunneled_tcp_reports_media_capable_and_carries_rtp_and_qst1() {
        assert_tunnel_media_roundtrip("tcp", "wss://sfu.example:4433");
    }

    #[test]
    fn tunneled_ws_reports_media_capable_and_carries_rtp_and_qst1() {
        assert_tunnel_media_roundtrip("ws", "wss://sfu.example:4433");
    }

    #[test]
    fn custom_event_reliable_and_unreliable_roundtrip_and_bounds() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(&[0xfb, 0xff, 0xfe]), "+//+");

        let conn = Arc::new(TunnelMockConnector::new("tcp"));
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();

        // Bounds validation before attach.
        let long_name = "a".repeat(media_signal::MAX_CUSTOM_EVENT_NAME + 1);
        let rel_too_big = vec![0x5au8; media_signal::MAX_CUSTOM_EVENT_DATA + 1];
        let unrel_too_big = vec![0x5au8; media_signal::MAX_UNRELIABLE_CUSTOM_EVENT_DATA + 1];
        assert!(matches!(
            host.send_event("", b"x"),
            Err(HostError::InvalidArgument(_))
        ));
        assert!(matches!(
            host.send_event(&long_name, b"x"),
            Err(HostError::InvalidArgument(_))
        ));
        assert!(matches!(
            host.send_event("ok", &rel_too_big),
            Err(HostError::InvalidArgument(_))
        ));
        assert!(matches!(
            host.send_unreliable_event("", b"x"),
            Err(HostError::InvalidArgument(_))
        ));
        assert!(matches!(
            host.send_unreliable_event(&long_name, b"x"),
            Err(HostError::InvalidArgument(_))
        ));
        assert!(matches!(
            host.send_unreliable_event("ok", &unrel_too_big),
            Err(HostError::InvalidArgument(_))
        ));
        // Valid bounds fail with State before attach.
        assert!(matches!(
            host.send_event("ok", b"x"),
            Err(HostError::State(_))
        ));
        assert!(matches!(
            host.send_unreliable_event("ok", b"x"),
            Err(HostError::State(_))
        ));

        host.join();
        let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
            panic!("expected Attach");
        };
        attach_ok_tunnel(&srv, 0x1122_3344);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Send reliable custom event.
        host.send_event("chat.msg", b"foo").unwrap();
        match wait_req(&mut srv.req_rx) {
            SfuRequest::CustomEvent(ev) => {
                assert_eq!(ev.name, "chat.msg");
                assert_eq!(ev.data, b"foo");
            }
            other => panic!("expected reliable CustomEvent, got {other:?}"),
        }

        // Send unreliable custom event (max allowed 1100 bytes).
        let unrel_payload = vec![0x42u8; media_signal::MAX_UNRELIABLE_CUSTOM_EVENT_DATA];
        assert!(host
            .send_unreliable_event("cursor", &unrel_payload)
            .unwrap());
        let deadline = Instant::now() + Duration::from_secs(2);
        let frame = loop {
            match srv.media_rx.try_recv() {
                Ok(f) if f.first() == Some(&(media_signal::FLOW_EPHEMERAL as u8)) => break f,
                Ok(_) => continue,
                Err(mpsc::error::TryRecvError::Empty) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                other => panic!("expected FLOW_EPHEMERAL custom event, got {other:?}"),
            }
        };
        let ev = media_signal::proto::decode_custom_event(&frame[1..], false).unwrap();
        assert_eq!(ev.name, "cursor");
        assert_eq!(ev.data, unrel_payload);

        // Receive reliable custom event with JSON-escaped name and binary data.
        let special_name = "quote\"slash\\nl\n";
        srv.send_event(&SfuEvent::CustomEvent(CustomEvent {
            name: special_name.into(),
            data: vec![0xfb, 0xff, 0xfe],
        }));
        let rel_ev = wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "custom_event" && v["name"] == special_name
        });
        assert_eq!(rel_ev["data_b64"], "+//+"); // base64([0xfb, 0xff, 0xfe])

        // Receive unreliable custom event on FLOW_EPHEMERAL.
        let mut eph_payload = Vec::new();
        media_signal::proto::encode_custom_event_payload_into(
            "ping",
            b"fo",
            false,
            &mut eph_payload,
        )
        .unwrap();
        srv.send_flow(media_signal::FLOW_EPHEMERAL as u8, &eph_payload);
        let eph_ev = wait_event(&host, Duration::from_secs(2), |v| {
            v["type"] == "custom_event" && v["name"] == "ping"
        });
        assert_eq!(eph_ev["data_b64"], "Zm8=");

        host.close();
    }

    #[test]
    fn concurrent_events_network_changed_and_leave() {
        let conn = Arc::new(TunnelMockConnector::new("tcp"));
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Arc::new(
            Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
                .unwrap(),
        );
        host.join();
        let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
            panic!("expected Attach");
        };
        attach_ok_tunnel(&srv, 0x1122_3344);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        let mut handles = Vec::new();
        for i in 0..4 {
            let h = Arc::clone(&host);
            handles.push(std::thread::spawn(move || {
                for j in 0..10 {
                    let payload = format!("rel-{i}-{j}");
                    match h.send_event("ev.rel", payload.as_bytes()) {
                        Ok(()) | Err(HostError::State(_)) => {}
                        Err(e) => panic!("unexpected reliable event error: {e}"),
                    }
                }
            }));
        }
        for i in 0..4 {
            let h = Arc::clone(&host);
            handles.push(std::thread::spawn(move || {
                for j in 0..10 {
                    let payload = format!("unrel-{i}-{j}");
                    match h.send_unreliable_event("ev.unrel", payload.as_bytes()) {
                        Ok(_) | Err(HostError::State(_)) => {}
                        Err(e) => panic!("unexpected unreliable event error: {e}"),
                    }
                }
            }));
        }
        {
            let h = Arc::clone(&host);
            handles.push(std::thread::spawn(move || {
                for _ in 0..5 {
                    h.network_changed();
                    std::thread::yield_now();
                }
            }));
        }
        {
            let h = Arc::clone(&host);
            handles.push(std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(10));
                h.leave();
            }));
        }

        for t in handles {
            t.join().expect("concurrent worker thread panicked");
        }

        // Host worker must terminate cleanly after concurrent leave.
        let start = Instant::now();
        while !*host.done.done.lock().unwrap() {
            assert!(
                start.elapsed() < Duration::from_secs(2),
                "worker thread did not exit after concurrent leave"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // Drain reliable events emitted during handover/leave; queue must terminate cleanly.
        let mut saw_closed = false;
        while let Some(raw) = host.poll_event(Duration::from_millis(50)) {
            let v: Value = serde_json::from_str(&raw).unwrap();
            if v["type"] == "closed" {
                saw_closed = true;
            }
        }
        assert!(saw_closed, "expected terminal closed event after leave");
        assert!(host.poll_event(Duration::from_millis(50)).is_none());
        host.leave(); // idempotent
    }

    #[test]
    fn a1_muted_samples_are_zeroed_before_capture_ring_and_decode_to_silence() {
        let conn = Arc::new(TunnelMockConnector::new("tcp"));
        let mut srv = conn.push("wss://sfu.example:4433");

        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        host.join();

        let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) else {
            panic!("expected Attach");
        };
        attach_ok_tunnel(&srv, 9001);
        let _att = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Push 480 loud tone samples while muted, then unmute and push 480 silent samples.
        let tone: Vec<f32> = (0..480)
            .map(|i| 0.6 * (2.0 * std::f32::consts::PI * 440.0 * i as f32 / 48_000.0).sin())
            .collect();
        host.set_muted(true);
        assert_eq!(host.push_capture(&tone), 480);
        host.set_muted(false);
        assert_eq!(host.push_capture(&[0.0f32; 480]), 480);

        let rtp_deadline = Instant::now() + Duration::from_secs(2);
        let rtp_payload = loop {
            match srv.media_rx.try_recv() {
                Ok(frame) if !frame.is_empty() && frame[0] as u64 == media_signal::FLOW_RTP => {
                    if let Some((_, _, _, _, payload)) = decode_rtp(&frame[1..]) {
                        break payload.to_vec();
                    }
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(5)),
            }
            assert!(
                Instant::now() < rtp_deadline,
                "expected transmitted Opus packet after unmute"
            );
        };

        let mut dec = OpusCodec::new(24_000).unwrap();
        dec.open(1);
        let mut decoded = vec![0f32; FRAME_SAMPLES];
        if !opus_silence(&rtp_payload) {
            assert!(dec.decode(1, Some(&rtp_payload), &mut decoded));
            let rms = (decoded.iter().map(|s| s * s).sum::<f32>() / decoded.len() as f32).sqrt();
            assert!(
                rms < 0.005,
                "muted tone leaked into unmuted transmitted frame (rms={rms})"
            );
        }
        host.close();
        drop(srv);
    }

    #[test]
    fn a2_republish_same_ssrc_preserves_seq_and_ts_across_pt_and_track_id_change() {
        let dec = OpusCodec::new(24_000).unwrap();
        let blocked = Arc::new(AtomicBool::new(false));
        let mut audio = AudioPipeline::new(dec, 0x5555, true, blocked, Arc::new(AtomicU64::new(0)));

        let pub_track = |track_id: u32, pt: u32, ssrc: u32| {
            vec![Track {
                track_id,
                track_type: TrackType::Audio,
                muted: false,
                paused: false,
                encodings: vec![Encoding {
                    codec: CodecId::Opus,
                    payload_type: pt,
                    ..Default::default()
                }],
                layers: vec![Layer {
                    ssrc,
                    ..Default::default()
                }],
            }]
        };

        audio.apply_publication(&pub_track(1, 96, 0x5555));
        assert_eq!(audio.packetizer.payload_type, 96);
        for _ in 0..3 {
            audio.packetizer.commit(60, false);
        }
        let before = audio.packetizer.next_header();
        let epoch_before = audio.packetizer.source_epoch;

        // Change PT 96 -> PT 111 with same SSRC and track_id: seq/ts must stay contiguous.
        audio.apply_publication(&pub_track(1, 111, 0x5555));
        let after_pt = audio.packetizer.next_header();
        assert_eq!(after_pt.ssrc, 0x5555);
        assert_eq!(after_pt.payload_type, 111);
        assert_eq!(after_pt.sequence, before.sequence);
        assert_eq!(after_pt.timestamp, before.timestamp);
        assert_eq!(audio.packetizer.source_epoch, epoch_before);

        // Change track_id 1 -> 2 with same SSRC: seq/ts still preserved, epoch bumps.
        audio.packetizer.commit(60, false);
        let before_tid = audio.packetizer.next_header();
        audio.apply_publication(&pub_track(2, 96, 0x5555));
        let after_tid = audio.packetizer.next_header();
        assert_eq!(after_tid.ssrc, 0x5555);
        assert_eq!(after_tid.payload_type, 96);
        assert_eq!(after_tid.sequence, before_tid.sequence);
        assert_eq!(after_tid.timestamp, before_tid.timestamp);
        assert_ne!(audio.packetizer.source_epoch, epoch_before);
    }

    #[test]
    fn a3_run_host_runtime_does_not_hang_on_slow_blocking_task_or_panic() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let start = Instant::now();
        let res = run_host_runtime(rt, Duration::from_millis(100), |rt| {
            rt.block_on(async {
                let _stuck = tokio::task::spawn_blocking(|| {
                    std::thread::sleep(Duration::from_secs(5));
                });
                tokio::task::yield_now().await;
            });
        });
        assert!(res.is_ok());
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "runtime shutdown hung on blocking task: {:?}",
            start.elapsed()
        );

        let rt_panic = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let start_panic = Instant::now();
        let res_panic = run_host_runtime(rt_panic, Duration::from_millis(100), |rt| {
            rt.block_on(async {
                let _stuck = tokio::task::spawn_blocking(|| {
                    std::thread::sleep(Duration::from_secs(5));
                });
                tokio::task::yield_now().await;
                panic!("simulated host panic");
            });
        });
        assert!(res_panic.is_err());
        assert!(
            start_panic.elapsed() < Duration::from_secs(1),
            "runtime shutdown hung after panic: {:?}",
            start_panic.elapsed()
        );
    }

    #[test]
    fn a4_authoritative_inbound_rejects_fallback_receiver_id_zero_even_when_empty() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let opus_pkt = make_opus_packet(&mut enc);
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let auth_gen = Arc::new(AtomicU64::new(0));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            audio.set_inbound_auth_gen(Arc::clone(&auth_gen));

            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu.example:4433", "default:a4-auth", conn.clone());
            // CallState advertises SSRC 7777, and InboundTracks initially binds it as inherited.
            let srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![Participant {
                    participant_id: 2,
                    user_id: "u2".into(),
                    session_id: "p2".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 5,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 7777,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                vec![InboundTrack {
                    receiver_id: 99,
                    participant_id: 2,
                    track_id: 5,
                    paused: false,
                    ssrc: 0,
                    rtx_ssrc: 0,
                }],
            )
            .await;

            let t0 = Instant::now();
            audio.reconcile_inbound(&client, 0);
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 7777, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            assert!(audio.rx_tracks.contains_key(&7777));

            // Remove the inherited receiver binding via an authoritative empty snapshot.
            srv.send(&SfuEvent::SessionUpdate(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }));
            let deadline = Instant::now() + Duration::from_secs(1);
            while !client.inbound_tracks().is_empty() {
                assert!(Instant::now() < deadline, "empty InboundTracks not applied");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            audio.reconcile_inbound(&client, 20);
            assert!(!audio.rx_tracks.contains_key(&7777));

            // A fallback CallState route with receiver_id == 0 must NOT reopen the decoder.
            let drops_before = audio.unrouted_drops;
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(20),
                    111,
                    1,
                    960,
                    7777,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                20,
            );
            assert!(!audio.rx_tracks.contains_key(&7777));
            assert_eq!(audio.unrouted_drops, drops_before + 1);

            // Also verify a fresh pipeline that ONLY saw an empty authoritative snapshot rejects fallback.
            let dec2 = OpusCodec::new(24_000).unwrap();
            let mut audio2 = AudioPipeline::new(
                dec2,
                1002,
                true,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            let auth_gen2 = Arc::new(AtomicU64::new(1 + 1)); // generation 1 authoritative snapshot
            audio2.set_inbound_auth_gen(auth_gen2);
            audio2.reconcile_inbound(&client, 40);
            assert!(audio2.has_seen_inbound);
            audio2.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(40),
                    111,
                    2,
                    1920,
                    7777,
                    opus_pkt,
                ),
                &client,
                t0,
                40,
            );
            assert!(!audio2.rx_tracks.contains_key(&7777));
            assert_eq!(audio2.unrouted_drops, 1);

            audio.close_decoders();
            audio2.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn a5_20ms_followed_by_40ms_transfers_queued_packet_into_var_jitter() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let pkt20 = make_opus_packet(&mut enc);
            let base20 = make_opus_packet(&mut enc);
            assert_eq!(opus_packet_samples(&pkt20), Some(960));
            let mut pkt40 = Vec::with_capacity(1 + base20.len() * 2);
            pkt40.push((base20[0] & !0x03) | 0x01);
            pkt40.extend_from_slice(&base20[1..]);
            pkt40.extend_from_slice(&base20[1..]);
            assert_eq!(opus_packet_samples(&pkt40), Some(1920));

            let dec = OpusCodec::new(24_000).unwrap();
            let mut audio = AudioPipeline::new(
                dec,
                1001,
                true,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client("wss://sfu.example:4433", "default:a5-var", conn.clone());
            let _srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu.example:4433",
                1,
                vec![],
                vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: 8020,
                    rtx_ssrc: 0,
                }],
            )
            .await;

            let t0 = Instant::now();
            // Push 20ms packet first (before playout starts), then 40ms packet.
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 8020, pkt20),
                &client,
                t0,
                0,
            );
            assert!(audio.rx_tracks.get(&8020).unwrap().var_jitter.is_none());
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0 + Duration::from_millis(20), 111, 1, 960, 8020, pkt40),
                &client,
                t0,
                20,
            );
            let vj = audio
                .rx_tracks
                .get(&8020)
                .unwrap()
                .var_jitter
                .as_ref()
                .expect("40ms packet must promote track to VarJitter");
            assert_eq!(
                vj.buf.len(),
                2,
                "queued 20ms packet must be transferred into VarJitter, not stranded"
            );
            assert_eq!(vj.buffered_samples(), 2880);

            // Render all 60 ms (3 x 20 ms frames) with zero loss.
            let mut played = 0;
            for tick in 0..3u64 {
                let out = audio.render_frame(40 + tick * 20);
                let energy: f32 = out.iter().map(|s| s * s).sum();
                assert!(energy.is_finite());
                played += 1;
            }
            let tr = audio.rx_tracks.get(&8020).unwrap();
            assert_eq!(played, 3);
            assert_eq!(tr.played_ms, 60);
            assert_eq!(tr.packets_lost, 0);
            assert_eq!(
                tr.var_jitter.as_ref().unwrap().next_ts,
                Some((1u64 << 32) + 2880)
            );
            audio.close_decoders();
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn a6_var_jitter_trims_excess_duration_after_stall_and_reanchors_near_target() {
        let mut enc = OpusCodec::new(24_000).unwrap();
        let base20 = make_opus_packet(&mut enc);
        let mut pkt40 = Vec::with_capacity(1 + base20.len() * 2);
        pkt40.push((base20[0] & !0x03) | 0x01);
        pkt40.extend_from_slice(&base20[1..]);
        pkt40.extend_from_slice(&base20[1..]);
        assert_eq!(opus_packet_samples(&pkt40), Some(1920));

        let mut vj = VarJitter::new(1920);
        let mut dec = OpusCodec::new(24_000).unwrap();
        dec.open(42);
        let mut scratch = vec![0f32; MAX_OPUS_PACKET_SAMPLES];
        let mut out = vec![0f32; FRAME_SAMPLES];

        // Prime playout with first 2 packets (80 ms).
        for i in 0..2u64 {
            vj.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * 1920,
                    samples: 1920,
                    payload: pkt40.clone(),
                    dtx: false,
                },
                i * 40,
            );
        }
        assert!(matches!(
            vj.render_20ms(40, 42, &mut dec, &mut scratch, &mut out),
            VarPlayout::Played
        ));

        // Simulate a 1-second stall: 25 x 40 ms packets arrive without rendering.
        for i in 2..27u64 {
            vj.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * 1920,
                    samples: 1920,
                    payload: pkt40.clone(),
                    dtx: false,
                },
                1000,
            );
        }
        let max_expected_ms =
            (VAR_JITTER_MAX_BUFFERED_SAMPLES / (SAMPLE_RATE as usize / 1000)) as u32;
        assert!(
            vj.level_ms() <= max_expected_ms,
            "expected VarJitter to bound stall backlog (<={max_expected_ms} ms), got {} ms",
            vj.level_ms()
        );
        // Playout must have re-anchored forward past the stale stall packets.
        let anchored_ts = vj.next_ts.expect("next_ts must stay anchored");
        assert!(
            anchored_ts >= 17 * 1920,
            "expected re-anchor forward after stall, got ts={anchored_ts}"
        );

        // Resume arriving/rendering cleanly; crossing the cap re-anchors near target delay.
        for i in 27..30u64 {
            vj.push(
                VarPacket {
                    ext_seq: i,
                    timestamp: i * 1920,
                    samples: 1920,
                    payload: pkt40.clone(),
                    dtx: false,
                },
                1000 + (i - 26) * 40,
            );
        }
        assert!(
            vj.level_ms() <= (VAR_JITTER_TARGET_DELAY_MS + 120) as u32,
            "expected re-anchor near target delay after crossing cap, got {} ms",
            vj.level_ms()
        );
        assert!(matches!(
            vj.render_20ms(1120, 42, &mut dec, &mut scratch, &mut out),
            VarPlayout::Played
        ));
    }

    #[test]
    fn a7_apply_publication_propagates_explicit_dtx_false_and_true() {
        let dec = OpusCodec::new(24_000).unwrap();
        let mut audio = AudioPipeline::new(
            dec,
            0x7777,
            true,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        assert!(audio.codec.dtx_enabled());

        let pub_with_dtx = |dtx: bool| {
            vec![Track {
                track_id: 1,
                track_type: TrackType::Audio,
                muted: false,
                paused: false,
                encodings: vec![Encoding {
                    codec: CodecId::Opus,
                    payload_type: 111,
                    dtx,
                    ..Default::default()
                }],
                layers: vec![Layer {
                    ssrc: 0x7777,
                    ..Default::default()
                }],
            }]
        };

        audio.apply_publication(&pub_with_dtx(false));
        assert!(!audio.pub_dtx);
        assert!(
            !audio.codec.dtx_enabled(),
            "explicit dtx=false must disable encoder DTX"
        );

        audio.apply_publication(&pub_with_dtx(true));
        assert!(audio.pub_dtx);
        assert!(
            audio.codec.dtx_enabled(),
            "explicit dtx=true must re-enable encoder DTX"
        );
    }

    #[test]
    fn hitless_handover_preserves_decoder_and_zero_plc_across_ssrc_change() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(MockConnector::new());
            let client =
                test_sig_client("wss://sfu-a.example:4433", "default:hitless", conn.clone());
            let _srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu-a.example:4433",
                1,
                vec![Participant {
                    participant_id: 2,
                    user_id: "bob".into(),
                    session_id: "bob-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x1111,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                vec![InboundTrack {
                    receiver_id: 1,
                    participant_id: 2,
                    track_id: 7,
                    paused: false,
                    ssrc: 0x1111,
                    rtx_ssrc: 0,
                }],
            )
            .await;

            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);
            for i in 0u16..3 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        1,
                        t0 + Duration::from_millis(i as u64 * 20),
                        111,
                        i,
                        i as u32 * FRAME_SAMPLES as u32,
                        0x1111,
                        opus_pkt.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 20,
                );
            }
            assert_eq!(audio.rx_tracks.len(), 1);
            let epoch_before = audio.rx_tracks.get(&0x1111).unwrap().source_epoch;

            // Hitless handover to gen 2 on sfu-b: same remote session_id, new participant_id=9, new ssrc=0x2222.
            audio.on_hitless_handover(1, 2);
            let mut srv2 = conn.push("wss://sfu-b.example:4433");
            _srv.send(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-b.example:4433".into(),
                resume_token: b"res2".to_vec(),
                deadline_ms: 2000,
                reason: GoAwayReason::Rebalance,
            }));
            let _ = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
                .await
                .expect("timed out waiting for resume Attach")
                .expect("mock server disconnected");
            attach_ok(
                &srv2,
                2,
                "self-s",
                b"res2",
                false,
                Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 42,
                        participant_id: 9,
                        track_id: 7,
                        paused: false,
                        ssrc: 0x2222,
                        rtx_ssrc: 0,
                    }],
                    removed_receiver_ids: vec![],
                }),
            );
            srv2.send(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 9,
                    user_id: "bob".into(),
                    session_id: "bob-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x2222,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.snapshot().epoch != 2 || client.snapshot().participants.is_empty() {
                assert!(Instant::now() < dl, "timed out waiting for sfu-b snapshot");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }

            // Overlapping duplicate frame 2 + new frames 3..5 on ssrc 0x2222 & gen 2.
            for i in 2u16..6 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        2,
                        t0 + Duration::from_millis(i as u64 * 20),
                        111,
                        i,
                        i as u32 * FRAME_SAMPLES as u32,
                        0x2222,
                        opus_pkt.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 20,
                );
            }
            assert_eq!(
                audio.rx_tracks.len(),
                1,
                "must keep single logical track decoder"
            );
            let tr = audio.rx_tracks.get(&0x1111).unwrap();
            assert_eq!(
                tr.source_epoch, epoch_before,
                "source_epoch must remain unchanged across hitless handover"
            );

            // Interleave a late gen=1 draining packet AFTER sfu-b snapshot replaced sfu-a:
            // decoder must survive and active binding metadata must not rewind to pid=2.
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(120),
                    111,
                    1,
                    FRAME_SAMPLES as u32,
                    0x1111,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                120,
            );
            assert_eq!(audio.rx_tracks.len(), 1);
            let tr_after = audio.rx_tracks.get(&0x1111).unwrap();
            assert_eq!(tr_after.source_epoch, epoch_before);
            assert_eq!(
                tr_after.participant_id, 9,
                "late draining packet must not rewind participant_id"
            );
            assert_eq!(
                tr_after.receiver_id, 42,
                "late draining packet must not rewind receiver_id"
            );

            // Render the 5 compressed/aligned frames (6 packets compressed down toward
            // target_ms=40 yields < 6 full 20 ms slots without extra incoming packets).
            for tick in 0u64..5 {
                let _ = audio.render_frame(40 + tick * 20);
            }
            let tr = audio.rx_tracks.get(&0x1111).unwrap();
            assert_eq!(tr.concealed_ms, 0);
            assert_eq!(tr.underruns, 0);
            assert_eq!(tr.packets_lost, 0);
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn reconcile_resets_decoder_on_different_session_same_track_id_and_draining_ignores_new_pause()
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu-a.example:4433", "default:rebind", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            cfg.handover_overlap = Duration::from_millis(400);
            cfg.migrate_policy = Some(Arc::new(|_| true));
            let client = SigClient::new(cfg);
            let mut srv1 = conn.push("wss://sfu-a.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv1.req_rx.recv())
                .await
                .expect("timed out waiting for Attach")
                .expect("mock server disconnected");
            srv1.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 1,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 1,
                            participant_id: 2,
                            track_id: 7,
                            paused: false,
                            ssrc: 0x1111,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            srv1.send_event(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 2,
                    user_id: "bob".into(),
                    session_id: "bob-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x1111,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            join.await.unwrap().unwrap();
            let dl = Instant::now() + Duration::from_secs(2);
            while client.snapshot().participants.len() != 1 {
                assert!(
                    Instant::now() < dl,
                    "timed out waiting for initial snapshot"
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }

            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 1, 0, 0x1111, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            let bob_epoch = audio.rx_tracks.get(&0x1111).unwrap().source_epoch;

            // Move to gen=2 where receiver_id=1 is PAUSED for a different track;
            // draining gen=1 packet on 0x1111 must NOT be dropped as paused!
            let mut srv2 = conn.push("wss://sfu-b.example:4433");
            srv1.send_event(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-b.example:4433".into(),
                resume_token: b"res2".to_vec(),
                deadline_ms: 2000,
                reason: GoAwayReason::Rebalance,
            }));
            let _ = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            srv2.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res2".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 2,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res2".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 1,
                            participant_id: 3,
                            track_id: 7,
                            paused: true,
                            ssrc: 0x9999,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.generation() != 2 {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(
                client.is_draining(),
                "media-capable tunnel handover must keep previous link draining"
            );
            audio.on_hitless_handover(1, 2);
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    1,
                    t0 + Duration::from_millis(20),
                    111,
                    2,
                    FRAME_SAMPLES as u32,
                    0x1111,
                    opus_pkt,
                ),
                &client,
                t0,
                20,
            );
            assert_eq!(
                audio
                    .rx_tracks
                    .get(&0x1111)
                    .unwrap()
                    .jitter
                    .buffered_packet((1u64 << 32) + FRAME_SAMPLES as u64)
                    .map(|p| p.ext_seq as u16),
                Some(2),
                "draining gen=1 packet must not be dropped by paused receiver_id=1 on new SFU"
            );

            // Reassign SSRC 0x1111 to Carol (different session_id, same track_id=7):
            // reconcile_inbound MUST reset the decoder and advance source_epoch.
            srv2.send_event(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 3,
                    user_id: "carol".into(),
                    session_id: "carol-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x1111,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            srv2.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 5,
                        participant_id: 3,
                        track_id: 7,
                        paused: false,
                        ssrc: 0x1111,
                        rtx_ssrc: 0,
                    }],
                    removed_receiver_ids: vec![],
                }),
                ..Default::default()
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.inbound_track(5).is_none() || client.snapshot().participants.is_empty() {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            audio.reconcile_inbound(&client, 40);
            let tr = audio.rx_tracks.get(&0x1111).unwrap();
            assert_ne!(
                tr.source_epoch, bob_epoch,
                "reassigning SSRC to a different session with same track_id must reset decoder"
            );
            assert_eq!(tr.session_key, "carol-sess-1");
            assert_eq!(tr.participant_id, 3);
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn reconcile_preserves_decoder_while_draining_and_stale_ssrc_alias_isolates_speakers() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let mut audio =
                AudioPipeline::new(dec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu-a.example:4433", "default:alias", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            cfg.handover_overlap = Duration::from_millis(400);
            cfg.migrate_policy = Some(Arc::new(|_| true));
            let client = SigClient::new(cfg);
            let mut srv1 = conn.push("wss://sfu-a.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv1.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            srv1.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 1,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 1,
                            participant_id: 2,
                            track_id: 7,
                            paused: false,
                            ssrc: 0x1111,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            srv1.send_event(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 2,
                    user_id: "bob".into(),
                    session_id: "bob-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x1111,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            join.await.unwrap().unwrap();
            let dl = Instant::now() + Duration::from_secs(2);
            while client.snapshot().participants.len() != 1 {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, 111, 0, 0, 0x1111, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            let bob_epoch = audio.rx_tracks.get(&0x1111).unwrap().source_epoch;

            // Handover to epoch=2 with NEW InboundTracks BEFORE CallState(epoch=2) lands:
            // reconcile_inbound MUST preserve Bob's decoder and enter draining handover mode.
            let mut srv2 = conn.push("wss://sfu-b.example:4433");
            srv1.send_event(&SfuEvent::Migrate(Migrate {
                url: "wss://sfu-b.example:4433".into(),
                resume_token: b"res2".to_vec(),
                deadline_ms: 2000,
                reason: GoAwayReason::Rebalance,
            }));
            let _ = tokio::time::timeout(Duration::from_secs(2), srv2.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            srv2.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res2".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 2,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res2".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 42,
                            participant_id: 9,
                            track_id: 7,
                            paused: false,
                            ssrc: 0x2222,
                            rtx_ssrc: 0,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.generation() != 2 {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(client.is_draining());
            audio.reconcile_inbound(&client, 20);
            assert_eq!(audio.draining_gen, 1);
            assert_eq!(
                audio.rx_tracks.get(&0x1111).map(|t| t.source_epoch),
                Some(bob_epoch),
                "reconcile_inbound during draining before CallState(epoch=2) must preserve Bob's decoder"
            );

            // Seed stale alias 0x2222 -> 0x1111, then send Carol on 0x2222:
            // Bob's decoder at 0x1111 MUST survive untouched.
            audio.ssrc_alias.insert(0x2222, 0x1111);
            srv2.send_event(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 9,
                    user_id: "carol".into(),
                    session_id: "carol-sess-1".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 7,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: 111,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: 0x2222,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.snapshot().participants.is_empty() {
                assert!(Instant::now() < dl);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            audio.ingest_rtp(
                InboundRtp::from_parts(2, t0 + Duration::from_millis(40), 111, 0, 0, 0x2222, opus_pkt),
                &client,
                t0,
                40,
            );
            assert_eq!(audio.rx_tracks.get(&0x1111).unwrap().source_epoch, bob_epoch);
            assert_eq!(audio.rx_tracks.get(&0x1111).unwrap().session_key, "bob-sess-1");
            assert_eq!(audio.rx_tracks.get(&0x2222).unwrap().session_key, "carol-sess-1");
            assert!(!audio.ssrc_alias.contains_key(&0x2222));
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn host_capture_processor_order_and_bypass() {
        struct RecordingProcessor {
            events: Arc<Mutex<Vec<&'static str>>>,
            gain: f32,
        }
        impl AudioProcessor for RecordingProcessor {
            fn feed_render(&mut self, _pcm: &[f32]) {
                self.events.lock().unwrap().push("render");
            }
            fn process_capture(&mut self, pcm: &mut [f32]) {
                self.events.lock().unwrap().push("capture");
                for s in pcm {
                    *s *= self.gain;
                }
            }
        }

        // Verify Host control method runs cleanly without panics.
        let host = Host::new(test_cfg("wss://127.0.0.1:1/signal/v2", Some("tok"))).unwrap();
        host.set_capture_processor(None);
        host.close();

        // Verify render feeds before capture and processor modifies PCM before Opus encode.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let events = Arc::new(Mutex::new(Vec::new()));
            let blocked = Arc::new(AtomicBool::new(false));
            let codec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let mut audio =
                AudioPipeline::new(codec, 1001, true, blocked, Arc::new(AtomicU64::new(0)));
            audio.set_capture_processor(Some(Box::new(RecordingProcessor {
                events: Arc::clone(&events),
                gain: 0.0,
            })));
            assert!(audio.capture_processor.is_some());

            let _ = audio.render_frame(20);
            let tone: Vec<f32> = (0..FRAME_SAMPLES)
                .map(|i| (i as f32 * 0.1).sin() * 0.5)
                .collect();
            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu-a.example:4433", "default:proc", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            let client = SigClient::new(cfg);
            let mut srv = conn.push("wss://sfu-a.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            srv.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 1,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: None,
            }));
            join.await.unwrap().unwrap();
            audio.capture_frame(&tone, &client, 1_000);
            assert_eq!(*events.lock().unwrap(), vec!["render", "capture"]);

            // Clearing bypasses the processor cleanly.
            audio.set_capture_processor(None);
            assert!(audio.capture_processor.is_none());
            audio.capture_frame(&tone, &client, 1_020);
            assert_eq!(*events.lock().unwrap(), vec!["render", "capture"]);
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn red_rtx_defaults_and_opt_out_advertise_expected_track() {
        let def = HostConfig::default();
        assert!(def.red);
        assert!(def.rtx);

        // Default on: Host advertises PT 63 (RED), PT 97 (RTX), and distinct rtx_ssrc != ssrc.
        let conn = Arc::new(MockConnector::new());
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        assert_ne!(host.local_rtx_ssrc(), 0);
        assert_ne!(host.local_rtx_ssrc(), host.local_ssrc());
        host.join();
        let SfuRequest::Attach(att) = wait_req(&mut srv.req_rx) else {
            panic!("expected Attach");
        };
        let active = att.active_tracks.as_deref().unwrap();
        assert_eq!(
            active[0].encodings[0].red_payload_type,
            RED_PAYLOAD_TYPE as u32
        );
        assert_eq!(
            active[0].encodings[0].rtx_payload_type,
            RTX_PAYLOAD_TYPE as u32
        );
        assert_eq!(active[0].encodings[0].fmtp, OPUS_FMTP);
        assert_eq!(active[0].layers[0].ssrc, host.local_ssrc());
        assert_eq!(active[0].layers[0].rtx_ssrc, host.local_rtx_ssrc());
        host.close();

        // Explicit opt-out: advertises 0 for red/rtx PTs and rtx_ssrc.
        let conn2 = Arc::new(MockConnector::new());
        let mut srv2 = conn2.push("wss://sfu.example:4433");
        let mut off_cfg = test_cfg("wss://sfu.example:4433", Some("jwt"));
        off_cfg.red = false;
        off_cfg.rtx = false;
        let host2 = Host::new_with_connector(off_cfg, conn2).unwrap();
        assert_eq!(host2.local_rtx_ssrc(), 0);
        host2.join();
        let SfuRequest::Attach(att2) = wait_req(&mut srv2.req_rx) else {
            panic!("expected Attach");
        };
        let active2 = att2.active_tracks.as_deref().unwrap();
        assert_eq!(active2[0].encodings[0].red_payload_type, 0);
        assert_eq!(active2[0].encodings[0].rtx_payload_type, 0);
        assert_eq!(active2[0].layers[0].rtx_ssrc, 0);
        host2.close();
    }

    #[test]
    fn tx_quic_only_red_and_nack_triggers_rfc4588_rtx_retransmit() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let enc = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let is_quic = Arc::new(AtomicBool::new(false));
            let primary_ssrc = 0x1111_2222u32;
            let rtx_ssrc = 0x3333_4444u32;
            let mut audio = AudioPipeline::new(
                enc,
                primary_ssrc,
                true,
                blocked,
                Arc::new(AtomicU64::new(0)),
            );
            audio.configure_red_rtx(rtx_ssrc, true, true, Arc::clone(&is_quic));

            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu.example:4433", "default:red-rtx", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            let client = SigClient::new(cfg);
            let mut srv = conn.push("wss://sfu.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            attach_ok_tunnel(&srv, 9001);
            join.await.unwrap().unwrap();

            let tone: Vec<f32> = (0..FRAME_SAMPLES)
                .map(|i| (i as f32 * 0.08).sin() * 0.4)
                .collect();

            // Non-QUIC (WS/TCP): RED is skipped, plain Opus PT 111 is emitted.
            audio.capture_frame(&tone, &client, 1_000);
            audio.capture_frame(&tone, &client, 1_020);
            let raw0 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let raw1 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let (f0, pkt0) = (raw0[0] as u64, &raw0[1..]);
            let (f1, pkt1) = (raw1[0] as u64, &raw1[1..]);
            assert_eq!((f0, f1), (media_signal::FLOW_RTP, media_signal::FLOW_RTP));
            let (pt0, seq0, ts0, ssrc0, _) = decode_rtp(pkt0).unwrap();
            let (pt1, seq1, _, ssrc1, _) = decode_rtp(pkt1).unwrap();
            assert_eq!((pt0, ssrc0), (OPUS_PT, primary_ssrc));
            assert_eq!((pt1, ssrc1), (OPUS_PT, primary_ssrc));
            assert_eq!(seq1, seq0.wrapping_add(1));
            assert_eq!(audio.tx_red_sent, 0);

            // Flip to QUIC transport with clean link: plain Opus PT 111 (adaptive RED depth 0).
            is_quic.store(true, Ordering::Release);
            audio.capture_frame(&tone, &client, 1_040);
            let raw2 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let (f2, pkt2) = (raw2[0] as u64, &raw2[1..]);
            assert_eq!(f2, media_signal::FLOW_RTP);
            let (pt2, _, _, ssrc2, _) = decode_rtp(pkt2).unwrap();
            assert_eq!((pt2, ssrc2), (OPUS_PT, primary_ssrc));
            assert_eq!(audio.tx_red_sent, 0);

            // NACK targeting wrong SSRC is ignored.
            let mut wrong_nack = Vec::new();
            write_nack_compound(99, 0xdead_beef, &[seq0], &mut wrong_nack);
            audio.ingest_rtcp(1, &wrong_nack, &client, 1_060);
            assert_eq!(audio.tx_rtx_sent, 0);
            assert_eq!(audio.adaptive_red.depth(1_060), 0);

            // Single NACK targeting primary SSRC ramps RED to depth 1 and emits RTX.
            let rtx_seq_start = audio.rtx_seq;
            let mut nack1 = Vec::new();
            write_nack_compound(99, primary_ssrc, &[seq0], &mut nack1);
            audio.ingest_rtcp(1, &nack1, &client, 1_100);
            assert_eq!(audio.tx_rtx_sent, 1);

            let raw_r0 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let (fr0, rtx0) = (raw_r0[0] as u64, &raw_r0[1..]);
            assert_eq!(fr0, media_signal::FLOW_RTP);
            let (h0, osn0, pay0) = unwrap_rtx(rtx0).unwrap();
            assert_eq!(h0.payload_type, RTX_PAYLOAD_TYPE);
            assert_eq!(h0.ssrc, rtx_ssrc);
            assert_eq!(h0.sequence, rtx_seq_start);
            assert_eq!(h0.timestamp, ts0);
            assert_eq!(osn0, seq0);
            assert_eq!(pay0, decode_rtp(pkt0).unwrap().4);

            // Next frame on QUIC now packs RED depth 1 (n-1 only).
            audio.capture_frame(&tone, &client, 1_120);
            let raw3 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let blocks1 = unpack_red(&raw3[1..]).expect("depth 1 must emit RED PT 63");
            assert_eq!(blocks1.header.payload_type, RED_PAYLOAD_TYPE);
            assert_eq!(blocks1.redundant_count, 1);
            assert_eq!(audio.tx_red_sent, 1);

            // Burst NACK of 3 unique unseen seqs (seq1, seq2, seq3) escalates RED to depth 3.
            let seq2 = seq1.wrapping_add(1);
            audio.capture_frame(&tone, &client, 1_140);
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let mut nack = Vec::new();
            write_nack_compound(
                99,
                primary_ssrc,
                &[seq1, seq2, seq2.wrapping_add(1)],
                &mut nack,
            );
            audio.ingest_rtcp(1, &nack, &client, 1_200);
            assert_eq!(audio.tx_rtx_sent, 4);
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let raw_r1 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let (fr1, rtx1) = (raw_r1[0] as u64, &raw_r1[1..]);
            assert_eq!(fr1, media_signal::FLOW_RTP);
            let (h1, osn1, _) = unwrap_rtx(rtx1).unwrap();
            assert_eq!(h1.payload_type, RTX_PAYLOAD_TYPE);
            assert_eq!(h1.ssrc, rtx_ssrc);
            assert_eq!(osn1, seq2);

            audio.capture_frame(&tone, &client, 1_220);
            let raw4 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let blocks3 = unpack_red(&raw4[1..]).expect("depth 3 must pack 3 prior frames");
            assert_eq!(blocks3.redundant_count, 3);
            let red3: Vec<_> = blocks3.redundant_blocks().collect();
            assert_eq!(red3[0].0, 3);
            assert_eq!(red3[0].1.ts_offset, (3 * FRAME_SAMPLES) as u16);
            assert_eq!(red3[1].0, 2);
            assert_eq!(red3[1].1.ts_offset, (2 * FRAME_SAMPLES) as u16);
            assert_eq!(red3[2].0, 1);
            assert_eq!(red3[2].1.ts_offset, FRAME_SAMPLES as u16);

            // Independent tier decay: burst tiers expire at +4 s (depth 1), tier 1 at +6 s (plain Opus).
            audio.capture_frame(&tone, &client, 5_200);
            let raw5 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(unpack_red(&raw5[1..]).unwrap().redundant_count, 1);
            audio.capture_frame(&tone, &client, 7_200);
            let raw6 = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(decode_rtp(&raw6[1..]).unwrap().0, OPUS_PT);

            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn inbound_rtx_and_red_work_when_publish_false_and_config_disabled_without_resetting_primary() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut enc = OpusCodec::new(24_000).unwrap();
            let dec = OpusCodec::new(24_000).unwrap();
            let blocked = Arc::new(AtomicBool::new(false));
            let is_quic = Arc::new(AtomicBool::new(true));
            let mut audio = AudioPipeline::new(
                dec,
                5001,
                false, // publish_audio == false
                blocked,
                Arc::new(AtomicU64::new(0)),
            );
            audio.configure_red_rtx(0, false, false, Arc::clone(&is_quic));

            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu.example:4433", "default:rx-rec", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            let client = SigClient::new(cfg);
            let mut srv = conn.push("wss://sfu.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
                .await
                .unwrap()
                .unwrap();

            let primary_ssrc = 2001u32;
            let rtx_ssrc = 2002u32;
            srv.send_event(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"res".to_vec(),
                resume_ttl_seconds: 60,
                self_participant_id: 1,
                epoch: 1,
                started_at_unix: 100,
                e2ee_enabled: false,
                session_update: Some(SessionUpdate {
                    resume_token: b"res".to_vec(),
                    resume_ttl_seconds: 60,
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 10,
                            participant_id: 2,
                            track_id: 1,
                            paused: false,
                            ssrc: primary_ssrc,
                            rtx_ssrc,
                        }],
                        removed_receiver_ids: vec![],
                    }),
                    ..Default::default()
                }),
            }));
            srv.send_event(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                participant_count: Some(ParticipantCount {
                    total: 2,
                    anonymous: 0,
                }),
                participants: vec![Participant {
                    participant_id: 2,
                    user_id: "peer".into(),
                    session_id: "peer-s".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: OPUS_PT as u32,
                                rtx_payload_type: RTX_PAYLOAD_TYPE as u32,
                                red_payload_type: RED_PAYLOAD_TYPE as u32,
                                clock_rate: SAMPLE_RATE,
                                channels: 1,
                                dtx: true,
                                fmtp: String::new(),
                            }],
                            layers: vec![Layer {
                                ssrc: primary_ssrc,
                                rtx_ssrc,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            join.await.unwrap().unwrap();
            let end = Instant::now() + Duration::from_secs(2);
            while client.snapshot().participants.is_empty() && Instant::now() < end {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }

            let t0 = Instant::now();
            let opus_pkt = make_opus_packet(&mut enc);

            // Receive primary seq 0, skip seq 1, receive primary seq 2.
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, OPUS_PT, 0, 0, primary_ssrc, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            let orig_epoch = audio.rx_tracks.get(&primary_ssrc).unwrap().source_epoch;
            // Receive seq 2 at t=40 (single-packet gap held off until t=55), then check NACK at t=60.
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, OPUS_PT, 2, 1920, primary_ssrc, opus_pkt.clone()),
                &client,
                t0,
                40,
            );
            {
                let tr = audio.rx_tracks.get_mut(&primary_ssrc).unwrap();
                let mut nack_buf = Vec::new();
                AudioPipeline::maybe_emit_nack(
                    &mut nack_buf,
                    audio.active_pub_ssrc.load(Ordering::Relaxed),
                    tr,
                    primary_ssrc,
                    (2, (1u64 << 32) + 1920),
                    60,
                    &client,
                );
            }

            // On QUIC, gap 0->2 must emit RTCP Generic NACK targeting primary_ssrc (never rtx_ssrc).
            let raw_rtcp = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let (flow, rtcp_pkt) = (raw_rtcp[0] as u64, &raw_rtcp[1..]);
            assert_eq!(flow, media_signal::FLOW_RTCP);
            let mut nacked = Vec::new();
            for_each_nack(rtcp_pkt, |media, seq| nacked.push((media, seq)));
            assert_eq!(nacked, vec![(primary_ssrc, 1)]);

            // Deliver seq 1 via RFC 4588 RTX on rtx_ssrc: must NOT key rx_tracks by rtx_ssrc
            // and must NOT reset primary decoder's source_epoch.
            let mut rtx_wire = [0u8; 256];
            let rtx_len = pack_rtx_into(
                RTX_PAYLOAD_TYPE,
                false,
                500,
                960,
                rtx_ssrc,
                1,
                &opus_pkt,
                &mut rtx_wire,
            )
            .unwrap();
            audio.ingest_rtp(
                InboundRtp::from_wire(1, t0, rtx_wire[..rtx_len].to_vec()),
                &client,
                t0,
                50,
            );
            assert_eq!(audio.rx_tracks.len(), 1);
            assert!(!audio.rx_tracks.contains_key(&rtx_ssrc));
            let tr = audio.rx_tracks.get(&primary_ssrc).unwrap();
            assert_eq!(tr.source_epoch, orig_epoch);
            assert!(tr.jitter.has(960 + (1u64 << 32)));
            assert_eq!(audio.rx_rtx_recovered, 1);
            assert_eq!(tr.packets_recovered, 1);

            // Skip seq 3 and seq 4, deliver 2-block RED packet seq 5 containing (3, 4, 5).
            let mut red_wire = [0u8; 512];
            let red_len = pack_red_multi_into(
                RED_PAYLOAD_TYPE,
                OPUS_PT,
                false,
                5,
                4800,
                primary_ssrc,
                &[(2880, &opus_pkt), (3840, &opus_pkt)],
                &opus_pkt,
                &mut red_wire,
            )
            .unwrap();
            audio.ingest_rtp(
                InboundRtp::from_wire(1, t0, red_wire[..red_len].to_vec()),
                &client,
                t0,
                100,
            );
            let tr = audio.rx_tracks.get(&primary_ssrc).unwrap();
            assert!(tr.jitter.has(2880 + (1u64 << 32)));
            assert!(tr.jitter.has(3840 + (1u64 << 32)));
            assert!(tr.jitter.has(4800 + (1u64 << 32)));
            assert_eq!(audio.rx_red_recovered, 2);
            assert_eq!(tr.packets_recovered, 3);

            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn rtcp_rr_fraction_lost_adapts_opus_loss_hint_even_without_rtx() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let primary_ssrc = 0x4444_5555u32;
            let mut audio = AudioPipeline::new(
                enc,
                primary_ssrc,
                true,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            audio.configure_red_rtx(0, true, false, Arc::new(AtomicBool::new(true)));
            assert_eq!(audio.codec.expected_loss_pct(), BASE_LOSS_HINT_PCT);

            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut cfg =
                SigClientConfig::new("wss://sfu.example:4433", "default:rr-fec", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("test-jwt")));
            let client = SigClient::new(cfg);
            let mut srv = conn.push("wss://sfu.example:4433");
            let c = client.clone();
            let join = tokio::spawn(async move { c.join().await });
            let _ = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            attach_ok_tunnel(&srv, 9001);
            join.await.unwrap().unwrap();

            // Build RTCP RR (PT=201, RC=1, len=7 -> 32 bytes) reporting 40% loss (102/256).
            let mut rr = Vec::with_capacity(32);
            rr.extend_from_slice(&[0x81, 201, 0, 7]);
            rr.extend_from_slice(&0x9999u32.to_be_bytes());
            rr.extend_from_slice(&primary_ssrc.to_be_bytes());
            rr.extend_from_slice(&[102, 0, 0, 5]);
            rr.extend_from_slice(&[0u8; 16]);
            // With RED active on QUIC, RR escalates AdaptiveRed and suppresses duplicate LBRR.
            audio.ingest_rtcp(1, &rr, &client, 1_000);
            assert_eq!(audio.adaptive_red.depth(1_000), 3);
            assert_eq!(audio.codec.expected_loss_pct(), 0);
            assert!(audio.loss_hint_pct > BASE_LOSS_HINT_PCT);

            // With RED off (e.g. non-QUIC fallback), RR fraction_lost drives Opus LBRR hint directly.
            audio.configure_red_rtx(0, false, false, Arc::new(AtomicBool::new(false)));
            audio.ingest_rtcp(1, &rr, &client, 1_020);
            assert!(
                audio.codec.expected_loss_pct() > BASE_LOSS_HINT_PCT,
                "expected RTCP RR fraction_lost to raise loss hint when RED is off, got {}",
                audio.codec.expected_loss_pct()
            );

            // Feed clean RR (0% loss) repeatedly: hint decays back to BASE_LOSS_HINT_PCT.
            rr[12] = 0;
            for i in 0..20 {
                audio.ingest_rtcp(1, &rr, &client, 1_100 + i * 20);
            }
            assert_eq!(audio.codec.expected_loss_pct(), BASE_LOSS_HINT_PCT);

            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn adaptive_jitter_floor_decays_after_clean_interval() {
        let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
        let mut audio = AudioPipeline::new(
            dec,
            0x1234,
            false,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let mut tr = RxTrackState::new(1, 2, 3, 1, 0);
        tr.last_nack_ms = 1_000;
        tr.last_floor_decay_ms = 1_000;
        tr.active_floor_ms = 80;
        tr.jitter.set_floor_ms(80);
        audio.rx_tracks.insert(0x5555, tr);

        // Before 1s clean window: unchanged.
        audio.render_frame(1_500);
        assert_eq!(audio.rx_tracks[&0x5555].active_floor_ms, 80);

        // At 1s clean window: steps down 20 ms -> 60 ms.
        audio.render_frame(2_000);
        assert_eq!(audio.rx_tracks[&0x5555].active_floor_ms, 60);

        // Next 3 clean seconds decay to 0.
        audio.render_frame(3_000);
        audio.render_frame(4_000);
        audio.render_frame(5_000);
        assert_eq!(audio.rx_tracks[&0x5555].active_floor_ms, 0);
    }

    #[test]
    fn maybe_emit_nack_prunes_stale_seqs_behind_playout() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let connector = Arc::new(MockConnector::new());
            let mut cfg = SigClientConfig::new("mock://sfu", "default:call", connector.clone());
            cfg.tokens = Some(Arc::new(StaticToken("jwt")));
            let client = SigClient::new(cfg);

            let mut tr = RxTrackState::new(1, 2, 3, 1, 0);
            tr.primary_ssrc = 0x1234_5678;
            // Push frames 0..3 and play through frame 2 so frames <= 2 are behind playout.
            for seq in 0u16..3 {
                let ts = (seq as u64) * (FRAME_SAMPLES as u64);
                tr.jitter.push(
                    Packet {
                        ext_seq: seq as u64,
                        timestamp: ts,
                        payload: vec![0xf8, 0xff, 0xfe],
                        dtx: false,
                    },
                    (seq as u64) * 20,
                );
            }
            for t in 0u64..8 {
                let _ = tr.jitter.pop(t * 20);
            }
            // Record gap seq 1..2 (stale, behind playout) against ref (seq 3, ts 3*960).
            tr.nack.record(0, 0);
            tr.nack.record(3, 60);
            let mut nack_buf = Vec::new();
            // Advance +20 ms so the single-packet gap clears the 15 ms reorder wait and is pruned.
            AudioPipeline::maybe_emit_nack(
                &mut nack_buf,
                0xdead_beef,
                &mut tr,
                0x1234_5678,
                (3, 3 * (FRAME_SAMPLES as u64)),
                80,
                &client,
            );
            assert!(
                nack_buf.is_empty(),
                "stale seqs behind jb playout must be pruned"
            );
            let mut remaining = [0u16; NACK_MAX_BATCH];
            assert_eq!(tr.nack.collect_nacks(200, &mut remaining), 0);
        });
    }

    #[test]
    fn maybe_emit_nack_emits_after_push_rx_frame_and_render_with_64bit_ext_ts() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut srv = conn.push("wss://sfu.example:4433");
            let mut cfg =
                SigClientConfig::new("wss://sfu.example:4433", "default:nack-64", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("jwt")));
            let client = SigClient::new(cfg);
            let c2 = client.clone();
            let join = tokio::spawn(async move { c2.join().await });
            let req = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let SfuRequest::Attach(_) = req else {
                panic!("expected Attach");
            };
            attach_ok_tunnel(&srv, 9101);
            join.await.unwrap().unwrap();

            let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let mut enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let opus_pkt = make_opus_packet(&mut enc);
            let mut audio = AudioPipeline::new(
                dec,
                0x1111,
                false,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            let media_ssrc = 0x2222_3333u32;
            audio.codec.open(media_ssrc);
            let mut tr = RxTrackState::new(1, 2, 1, 1, 0);
            tr.primary_ssrc = media_ssrc;
            audio.rx_tracks.insert(media_ssrc, tr);

            // Push frames 0..3 incrementally and render so jitter.next_ts advances past
            // (1u64 << 32) while frame 3 remains ahead of playout.
            for seq in 0u16..3 {
                let tr = audio.rx_tracks.get_mut(&media_ssrc).unwrap();
                tr.nack.record(seq, (seq as u64) * 20);
                let _ = AudioPipeline::push_rx_frame(
                    tr,
                    seq,
                    (seq as u32) * (FRAME_SAMPLES as u32),
                    &opus_pkt,
                    FRAME_SAMPLES,
                    (seq as u64) * 20,
                    RxFrameKind::Primary,
                );
                audio.render_frame((seq as u64) * 20);
            }
            let tr = audio.rx_tracks.get_mut(&media_ssrc).unwrap();
            assert!(
                tr.jitter.wants((1u64 << 32) + 3 * (FRAME_SAMPLES as u64)),
                "frame 3 must still be ahead of playout"
            );
            // Skip seq 3 and receive seq 4 -> gap must NOT be pruned against >= 2^32 next_ts.
            tr.nack.record(4, 60);
            let (_, ref_ext_ts) = AudioPipeline::push_rx_frame(
                tr,
                4,
                4 * (FRAME_SAMPLES as u32),
                &opus_pkt,
                FRAME_SAMPLES,
                60,
                RxFrameKind::Primary,
            );
            let mut nack_buf = Vec::new();
            // Advance +20 ms so the single-packet gap clears the 15 ms reorder holdoff.
            AudioPipeline::maybe_emit_nack(
                &mut nack_buf,
                0x1111,
                tr,
                media_ssrc,
                (4, ref_ext_ts),
                80,
                &client,
            );
            assert!(!nack_buf.is_empty(), "expected NACK compound packet");
            let mut nacked = Vec::new();
            for_each_nack(&nack_buf, |media, seq| nacked.push((media, seq)));
            assert_eq!(nacked, vec![(media_ssrc, 3)]);
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn nack_targets_new_ssrc_after_handover_rebind() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let conn = Arc::new(TunnelMockConnector::new("ws"));
            let mut srv = conn.push("wss://sfu.example:4433");
            let mut cfg =
                SigClientConfig::new("wss://sfu.example:4433", "default:rebind", conn.clone());
            cfg.tokens = Some(Arc::new(StaticToken("jwt")));
            let client = SigClient::new(cfg);
            let c2 = client.clone();
            let join = tokio::spawn(async move { c2.join().await });
            let req = tokio::time::timeout(Duration::from_secs(2), srv.req_rx.recv())
                .await
                .unwrap()
                .unwrap();
            let SfuRequest::Attach(_) = req else {
                panic!("expected Attach");
            };
            attach_ok_tunnel(&srv, 9102);
            join.await.unwrap().unwrap();

            let old_ssrc = 0xaaaa_1111u32;
            let new_ssrc = 0xbbbb_2222u32;
            srv.send_event(&SfuEvent::CallState(CallState {
                epoch: 1,
                version: 1,
                is_snapshot: true,
                participants: vec![Participant {
                    participant_id: 2,
                    user_id: "user-remote".into(),
                    session_id: "sess-remote".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: OPUS_PT as u32,
                                clock_rate: SAMPLE_RATE,
                                channels: 1,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: old_ssrc,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            srv.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 10,
                        participant_id: 2,
                        track_id: 1,
                        paused: false,
                        ssrc: old_ssrc,
                        rtx_ssrc: 0,
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }));
            let deadline = Instant::now() + Duration::from_secs(2);
            while (client.snapshot().participants.is_empty()
                || client.resolve_ssrc_media(old_ssrc, OPUS_PT).is_none())
                && Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(client.resolve_ssrc_media(old_ssrc, OPUS_PT).is_some());

            let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let mut enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let opus_pkt = make_opus_packet(&mut enc);
            let mut audio = AudioPipeline::new(
                dec,
                0x9999,
                false,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            audio.transport_is_quic.store(true, Ordering::Release);
            let t0 = Instant::now();
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, OPUS_PT, 0, 0, old_ssrc, opus_pkt.clone()),
                &client,
                t0,
                0,
            );
            assert_eq!(audio.rx_tracks[&old_ssrc].primary_ssrc, old_ssrc);

            // Simulate handover: same logical track (sess-remote, track 1) moves to new_ssrc.
            srv.send_event(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participants: vec![Participant {
                    participant_id: 3,
                    user_id: "user-remote".into(),
                    session_id: "sess-remote".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: OPUS_PT as u32,
                                clock_rate: SAMPLE_RATE,
                                channels: 1,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: new_ssrc,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            srv.send_event(&SfuEvent::SessionUpdate(SessionUpdate {
                inbound_tracks: Some(InboundTracks {
                    is_snapshot: true,
                    tracks: vec![InboundTrack {
                        receiver_id: 11,
                        participant_id: 3,
                        track_id: 1,
                        paused: false,
                        ssrc: new_ssrc,
                        rtx_ssrc: 0,
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }));
            let deadline = Instant::now() + Duration::from_secs(2);
            while (client.snapshot().epoch < 2
                || client.resolve_ssrc_media(new_ssrc, OPUS_PT).is_none())
                && Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(client.resolve_ssrc_media(new_ssrc, OPUS_PT).is_some());

            audio.reconcile_inbound(&client, 20);
            assert_eq!(audio.rx_tracks[&old_ssrc].primary_ssrc, new_ssrc);

            // Skip seq 1 on new_ssrc, deliver seq 2 then seq 3 -> NACK must target new_ssrc, not old_ssrc.
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, OPUS_PT, 2, 1920, new_ssrc, opus_pkt.clone()),
                &client,
                t0,
                40,
            );
            audio.ingest_rtp(
                InboundRtp::from_parts(1, t0, OPUS_PT, 3, 2880, new_ssrc, opus_pkt),
                &client,
                t0,
                60,
            );
            let raw_rtcp = tokio::time::timeout(Duration::from_secs(2), srv.media_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(raw_rtcp[0] as u64, media_signal::FLOW_RTCP);
            let mut nacked = Vec::new();
            for_each_nack(&raw_rtcp[1..], |media, seq| nacked.push((media, seq)));
            assert_eq!(nacked, vec![(new_ssrc, 1)]);
            let _ = client.leave(None).await;
        });
    }

    #[test]
    fn start_muted_publishes_muted_true_and_toggle_republishes() {
        let conn = Arc::new(TunnelMockConnector::new("tcp"));
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        host.set_muted(true);
        host.join();

        let first_pub = loop {
            match wait_req(&mut srv.req_rx) {
                SfuRequest::Publish(p) => break p.tracks,
                SfuRequest::Attach(a) => {
                    attach_ok_tunnel(&srv, 9103);
                    if let Some(tracks) = a.active_tracks {
                        if !tracks.is_empty() {
                            break tracks;
                        }
                    }
                }
                _ => {}
            }
        };
        assert_eq!(first_pub.len(), 1);
        assert!(
            first_pub[0].muted,
            "startMuted=true must publish muted=true"
        );

        let _att = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Toggling mute off must republish muted=false.
        host.set_muted(false);
        let second_pub = loop {
            if let SfuRequest::Publish(p) = wait_req(&mut srv.req_rx) {
                break p.tracks;
            }
        };
        assert_eq!(second_pub.len(), 1);
        assert!(!second_pub[0].muted, "unmute must republish muted=false");
        host.close();
    }

    #[test]
    fn mute_toggle_during_explicit_publish_preserves_tracks_and_applies_mute() {
        let conn = Arc::new(TunnelMockConnector::new("tcp"));
        let mut srv = conn.push("wss://sfu.example:4433");
        let host = Host::new_with_connector(test_cfg("wss://sfu.example:4433", Some("jwt")), conn)
            .unwrap();
        host.join();

        loop {
            if let SfuRequest::Attach(_) = wait_req(&mut srv.req_rx) {
                attach_ok_tunnel(&srv, 9104);
                break;
            }
        }
        let _att = wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        // Publish explicit tracks with a distinctive custom SSRC while toggling mute concurrently.
        let custom_ssrc = 0x55AA_1234u32;
        let pub_json = format!(
            r#"[{{"track_id":7,"track_type":"audio","muted":false,"encodings":[{{"codec":"opus","payload_type":111,"clock_rate":48000,"channels":1,"dtx":true}}],"layers":[{{"ssrc":{custom_ssrc}}}]}}]"#
        );
        host.publish_json(&pub_json).unwrap();
        host.set_muted(true);

        // Drain publishes until the server converges on the explicit track with muted=true.
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut last_tracks = Vec::new();
        while Instant::now() < deadline {
            match srv.req_rx.try_recv() {
                Ok(SfuRequest::Publish(p)) => {
                    last_tracks = p.tracks;
                    if last_tracks.len() == 1
                        && last_tracks[0].track_id == 7
                        && last_tracks[0]
                            .layers
                            .first()
                            .is_some_and(|l| l.ssrc == custom_ssrc)
                        && last_tracks[0].muted
                    {
                        break;
                    }
                }
                Ok(_) => {}
                Err(mpsc::error::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(mpsc::error::TryRecvError::Disconnected) => break,
            }
        }
        assert_eq!(last_tracks.len(), 1);
        assert_eq!(last_tracks[0].track_id, 7);
        assert_eq!(last_tracks[0].layers[0].ssrc, custom_ssrc);
        assert!(
            last_tracks[0].muted,
            "concurrent mute toggle must be applied to explicit publish tracks"
        );
        host.close();
    }

    #[test]
    fn cross_host_migrate_blocked_by_default_and_opt_in_blocks_ws_downgrade() {
        // Default allow_cross_host_migrate = false blocks cross-host Migrate before dialing.
        let conn = Arc::new(MockConnector::new());
        let mut srv1 = conn.push("wss://sfu1.example:4433");
        let host = Host::new_with_connector(
            test_cfg("wss://sfu1.example:4433", Some("jwt")),
            conn.clone(),
        )
        .unwrap();
        host.join();
        let _ = wait_req(&mut srv1.req_rx);
        attach_ok(&srv1, 1, "self-1", b"r1", false, None);
        wait_event(&host, Duration::from_secs(2), |v| v["type"] == "attached");

        srv1.send(&SfuEvent::Migrate(Migrate {
            url: "wss://evil.example:4433".into(),
            resume_token: b"mig-blocked".to_vec(),
            deadline_ms: 500,
            reason: GoAwayReason::Rebalance,
        }));
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(conn.seen(), vec!["wss://sfu1.example:4433"]);
        host.close();

        // Opt-in allow_cross_host_migrate = true still rejects plaintext ws:// downgrades.
        let conn2 = Arc::new(MockConnector::new());
        let mut srv_a = conn2.push("wss://sfu1.example:4433");
        let mut cfg = test_cfg("wss://sfu1.example:4433", Some("jwt"));
        cfg.allow_cross_host_migrate = true;
        let host2 = Host::new_with_connector(cfg, conn2.clone()).unwrap();
        host2.join();
        let _ = wait_req(&mut srv_a.req_rx);
        attach_ok(&srv_a, 1, "self-2", b"r2", false, None);
        wait_event(&host2, Duration::from_secs(2), |v| v["type"] == "attached");

        srv_a.send(&SfuEvent::Migrate(Migrate {
            url: "ws://evil.example:4433".into(),
            resume_token: b"mig-ws".to_vec(),
            deadline_ms: 500,
            reason: GoAwayReason::Rebalance,
        }));
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(conn2.seen(), vec!["wss://sfu1.example:4433"]);
        host2.close();
    }

    #[test]
    fn local_participant_mute_drops_rtp_evicts_decoder_and_survives_migration() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let conn = Arc::new(MockConnector::new());
            let client = test_sig_client(
                "wss://sfu1.example:4433",
                "default:local-mute",
                conn.clone(),
            );
            let bob_ssrc = 0x4444_1111u32;
            let srv = attach_inbound_and_state_async(
                &client,
                &conn,
                "wss://sfu1.example:4433",
                1,
                vec![Participant {
                    participant_id: 2,
                    user_id: "bob".into(),
                    session_id: "sess-bob".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: OPUS_PT as u32,
                                clock_rate: SAMPLE_RATE,
                                channels: 1,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: bob_ssrc,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                vec![InboundTrack {
                    receiver_id: 10,
                    participant_id: 2,
                    track_id: 1,
                    paused: false,
                    ssrc: bob_ssrc,
                    rtx_ssrc: 0,
                }],
            )
            .await;

            let dec = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let mut enc = OpusCodec::new(DEFAULT_BITRATE).unwrap();
            let tone = (0..FRAME_SAMPLES)
                .map(|i| (i as f32 * 0.1).sin() * 0.5)
                .collect::<Vec<_>>();
            let mut pkt_buf = [0u8; 1276];
            let pkt_len = enc.encode(&tone, &mut pkt_buf).unwrap();
            let opus_pkt = pkt_buf[..pkt_len].to_vec();

            let mut audio = AudioPipeline::new(
                dec,
                0x9999,
                false,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
            );
            let t0 = Instant::now();
            audio.reconcile_inbound(&client, 0);
            for i in 0..4u16 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        1,
                        t0 + Duration::from_millis(i as u64 * 20),
                        OPUS_PT,
                        i,
                        i as u32 * FRAME_SAMPLES as u32,
                        bob_ssrc,
                        opus_pkt.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 20,
                );
            }
            assert!(audio.rx_tracks.contains_key(&bob_ssrc));

            // Mute locally: evicts decoder state immediately and renders silence.
            audio.set_participant_muted("sess-bob", true);
            assert!(!audio.rx_tracks.contains_key(&bob_ssrc));
            let muted_out = audio.render_frame(120);
            assert!(muted_out.iter().all(|&s| s == 0.0));

            // Further RTP packets for muted session are dropped before decoder allocation.
            for i in 4..8u16 {
                audio.ingest_rtp(
                    InboundRtp::from_parts(
                        1,
                        t0 + Duration::from_millis(i as u64 * 20),
                        OPUS_PT,
                        i,
                        i as u32 * FRAME_SAMPLES as u32,
                        bob_ssrc,
                        opus_pkt.clone(),
                    ),
                    &client,
                    t0,
                    i as u64 * 20,
                );
            }
            assert!(!audio.rx_tracks.contains_key(&bob_ssrc));

            // Survives generation change (migration) with new participant_id / SSRC.
            audio.on_generation_changed(2);
            let bob_ssrc_new = 0x5555_2222u32;
            srv.send(&SfuEvent::Attached(Attached {
                session_id: "self-s".into(),
                resume_token: b"r2".to_vec(),
                self_participant_id: 1,
                epoch: 2,
                session_update: Some(SessionUpdate {
                    inbound_tracks: Some(InboundTracks {
                        is_snapshot: true,
                        tracks: vec![InboundTrack {
                            receiver_id: 20,
                            participant_id: 7,
                            track_id: 1,
                            paused: false,
                            ssrc: bob_ssrc_new,
                            rtx_ssrc: 0,
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }));
            srv.send(&SfuEvent::CallState(CallState {
                epoch: 2,
                version: 1,
                is_snapshot: true,
                participants: vec![Participant {
                    participant_id: 7,
                    user_id: "bob".into(),
                    session_id: "sess-bob".into(),
                    tracks: Some(TrackList {
                        tracks: vec![Track {
                            track_id: 1,
                            track_type: TrackType::Audio,
                            encodings: vec![Encoding {
                                codec: CodecId::Opus,
                                payload_type: OPUS_PT as u32,
                                clock_rate: SAMPLE_RATE,
                                channels: 1,
                                ..Default::default()
                            }],
                            layers: vec![Layer {
                                ssrc: bob_ssrc_new,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }));
            let dl = Instant::now() + Duration::from_secs(2);
            while client.resolve_ssrc_media(bob_ssrc_new, OPUS_PT).is_none() && Instant::now() < dl
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            audio.reconcile_inbound(&client, 200);
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    2,
                    t0 + Duration::from_millis(200),
                    OPUS_PT,
                    1,
                    4800,
                    bob_ssrc_new,
                    opus_pkt.clone(),
                ),
                &client,
                t0,
                200,
            );
            assert!(
                !audio.rx_tracks.contains_key(&bob_ssrc_new),
                "local mute must survive migration and drop new SSRC"
            );

            // Unmute restores decoding.
            audio.set_participant_muted("sess-bob", false);
            audio.ingest_rtp(
                InboundRtp::from_parts(
                    2,
                    t0 + Duration::from_millis(220),
                    OPUS_PT,
                    2,
                    5760,
                    bob_ssrc_new,
                    opus_pkt,
                ),
                &client,
                t0,
                220,
            );
            assert!(audio.rx_tracks.contains_key(&bob_ssrc_new));
            drop(srv);
        });
    }
}
