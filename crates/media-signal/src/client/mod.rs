//! High-level Signal v2 client lifecycle manager.
//!
//! Owns the 6-state [`ClientState`] FSM, materialized [`CallStateStore`],
//! declarative `Publish`/`Subscribe` state (remapped by `session_id` across
//! epochs), QUIC Flow 0..3 media forwarding (including zero-alloc [`Bytes`]
//! send paths), monotonic `generation` guards, concurrent
//! make-before-break `Migrate` / `network_changed`, automatic reconnect with
//! entrypoint fallback, and single-deadline graceful `Leave`.

mod handover;

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::string::String;
use alloc::vec::Vec;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use media_protocol::framing::{AudioHealthStats, TrackRxStats};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::connectivity::{
    jitter_backoff_ms, FlapGuard, NetworkMonitor, PathChange, LINK_GRACE_MS, REDIAL_DEBOUNCE_MS,
};
use crate::fsm::{valid_client_transition, ClientState};
pub use crate::policy::AttachedInfo;
use crate::policy::{validate_publish_tracks, validate_subscriptions, SubscriptionTracker};
use crate::proto::{
    decode_custom_event, encode_custom_event_into, encode_custom_event_payload_into,
    encode_fragment_into, validate_custom_event, AttachMode, Attached, ClientDetails, Close,
    CloseCode, CodecId, CustomEvent, GoAwayReason, InboundTrack, Join, Migrate, Resume,
    SessionUpdate, SfuEvent, SfuRequest, Track, TrackSubscription, WireFragmentAssembler,
    FRAME_CLIENT_EVENT, FRAME_FRAGMENT, FRAME_SERVER_EVENT, MAX_CUSTOM_EVENT_SINGLE_DATA,
    MAX_TUNNEL_FRAGMENT_PAYLOAD, MAX_UNI_STREAM_MESSAGE_BYTES,
};
use crate::state::{
    estimate_call_state_bytes, validate_attached, ApplyOutcome, CallSnapshot, CallStateStore,
    ResolvedMediaRoute, RouteSnapshot, StateDelta, TrackRoute, MAX_PENDING_BYTES,
    MAX_PENDING_CHUNKS,
};
use crate::transport::{
    BoxFuture, Connector, MediaSink, QuicMediaConn, ReliableLink, ReliableReader, ReliableWriter,
    TunnelMediaConn,
};
use crate::{action_for_close_code, CloseAction, SignalError};

const INITIAL_RX_CAP: usize = 4096;
const MAX_RETAINED_RX: usize = 8192;
const GRACEFUL_DRAIN: Duration = Duration::from_millis(200);
const ATTACH_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_MIGRATE_DEADLINE: Duration = Duration::from_secs(10);
const MAX_MIGRATE_DEADLINE: Duration = Duration::from_secs(30);
const MIGRATE_RETRY_BASE: Duration = Duration::from_millis(150);
const MIGRATE_RETRY_MAX: Duration = Duration::from_millis(1200);
const MAX_RETIRE_TASKS: usize = 8;
const MAX_TRANSITION_QUEUE: usize = 1024;
const MAX_TRANSITION_CUSTOM_BYTES: usize = 8 * 1024 * 1024;

/// Optional application policy authorizing migration destination hosts/URLs
/// before forwarding resume credentials or fresh join JWTs.
pub type MigratePolicy = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Supplies fresh join JWTs for initial `Join` and `RESUME_EXPIRED`/`UNAUTHORIZED` retries.
pub trait TokenProvider: Send + Sync {
    fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>>;
}

/// Receives Signal v2 events. `on_attached`, `on_state_changed`, `on_state_delta`,
/// `on_session_update`, `on_connection_state_changed`, and `on_closed` arrive reliably
/// in order; `on_custom_event` receives both reliable and unreliable (`FLOW_EPHEMERAL`)
/// application events.
pub trait Listener: Send + Sync {
    fn on_attached(&self, _info: AttachedInfo) {}
    fn on_state_changed(&self, _snap: CallSnapshot) {}
    fn on_state_delta(&self, _delta: StateDelta) {}
    fn on_session_update(&self, _dir: SessionUpdate) {}
    fn on_custom_event(&self, _ev: CustomEvent) {}
    fn on_connection_state_changed(&self, _from: ClientState, _to: ClientState) {}
    fn on_closed(&self, _code: CloseCode) {}
    /// Override to return `false` to skip `CallSnapshot` cloning when no
    /// full-snapshot consumer is attached.
    fn wants_state_snapshots(&self) -> bool {
        true
    }
    /// Override to return `true` to receive incremental `O(delta)` [`StateDelta`]
    /// updates sharing `Arc<ParticipantView>` pointers with the store.
    fn wants_state_deltas(&self) -> bool {
        false
    }
}

struct NopListener;
impl Listener for NopListener {
    fn wants_state_snapshots(&self) -> bool {
        false
    }
}

/// Configuration for [`Client`].
pub struct ClientConfig {
    pub url: String,
    pub call_cid: String,
    pub unified_session_id: String,
    pub client_details: Option<ClientDetails>,
    pub codecs: Vec<CodecId>,
    pub include_metadata: bool,
    pub e2ee: bool,
    pub connector: Arc<dyn Connector>,
    pub tokens: Option<Arc<dyn TokenProvider>>,
    pub listener: Option<Arc<dyn Listener>>,
    /// Optional predicate authorizing migration targets before sending credentials.
    pub migrate_policy: Option<MigratePolicy>,
    pub token_timeout: Duration,
    pub reconnect_backoff: Duration,
    pub max_backoff: Duration,
    /// `0` means unlimited retries until `leave()` or terminal close code.
    pub max_retries: usize,
    /// Bounded overlap keeping the previous media-capable link alive during
    /// same-session Resume handover. Default `200ms`, clamped `<= 500ms`; zero disables.
    pub handover_overlap: Duration,
    /// Optional seed for equal-jitter reconnect backoff (`[0.75 * base, base]`).
    /// `None` uses a random per-loop seed; `Some(0)` disables jitter deterministically.
    pub jitter_seed: Option<u64>,
}

impl ClientConfig {
    pub fn new(
        url: impl Into<String>,
        call_cid: impl Into<String>,
        connector: Arc<dyn Connector>,
    ) -> Self {
        Self {
            url: url.into(),
            call_cid: call_cid.into(),
            unified_session_id: String::new(),
            client_details: None,
            codecs: Vec::new(),
            include_metadata: false,
            e2ee: false,
            connector,
            tokens: None,
            listener: None,
            migrate_policy: None,
            token_timeout: ATTACH_ATTEMPT_TIMEOUT,
            reconnect_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(5),
            max_retries: 0,
            handover_overlap: Duration::from_millis(200),
            jitter_seed: None,
        }
    }
}

struct LinkTx {
    writer: Box<dyn ReliableWriter>,
    tx_buf: Vec<u8>,
}

impl LinkTx {
    fn prepare_buf(&mut self) -> &mut Vec<u8> {
        if self.tx_buf.capacity() > MAX_RETAINED_RX {
            self.tx_buf = Vec::with_capacity(512);
        }
        self.tx_buf.clear();
        &mut self.tx_buf
    }

    async fn flush_buf(&mut self) -> Result<(), SignalError> {
        let LinkTx { writer, tx_buf } = self;
        writer.write_frame(tx_buf).await
    }
}

#[derive(Clone)]
enum MediaTransport {
    Quic(Arc<QuicMediaConn>),
    Tunnel(Arc<TunnelMediaConn>),
}

impl MediaTransport {
    #[inline]
    fn set_sink(&self, sink: Option<Arc<dyn MediaSink>>, generation: u32) {
        match self {
            Self::Quic(q) => q.set_sink(sink, generation),
            Self::Tunnel(t) => t.set_sink(sink, generation),
        }
    }

    #[inline]
    fn max_datagram_size(&self) -> Option<usize> {
        match self {
            Self::Quic(q) => q.max_datagram_size(),
            Self::Tunnel(t) => t.max_datagram_size(),
        }
    }

    #[inline]
    fn rtt(&self) -> Option<Duration> {
        match self {
            Self::Quic(q) => q.rtt(),
            Self::Tunnel(_) => None,
        }
    }

    #[inline]
    fn send_rtp(&self, pkt: &[u8]) -> bool {
        match self {
            Self::Quic(q) => q.send_rtp(pkt),
            Self::Tunnel(t) => t.send_rtp(pkt),
        }
    }

    #[inline]
    fn send_rtcp(&self, pkt: &[u8]) -> bool {
        match self {
            Self::Quic(q) => q.send_rtcp(pkt),
            Self::Tunnel(t) => t.send_rtcp(pkt),
        }
    }

    #[inline]
    fn send_rtp_bytes(&self, pkt_with_flow0: Bytes) -> bool {
        match self {
            Self::Quic(q) => q.send_rtp_bytes(pkt_with_flow0),
            Self::Tunnel(t) => t.send_rtp_bytes(pkt_with_flow0),
        }
    }

    #[inline]
    fn send_rtcp_bytes(&self, pkt_with_flow1: Bytes) -> bool {
        match self {
            Self::Quic(q) => q.send_rtcp_bytes(pkt_with_flow1),
            Self::Tunnel(t) => t.send_rtcp_bytes(pkt_with_flow1),
        }
    }

    #[inline]
    fn send_stats(
        &self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) -> Result<(), SignalError> {
        match self {
            Self::Quic(q) => q.send_stats(seq, is_final, tracks, health),
            Self::Tunnel(t) => t.send_stats(seq, is_final, tracks, health),
        }
    }

    #[inline]
    fn send_ephemeral(&self, frame: &[u8]) -> bool {
        match self {
            Self::Quic(q) => q.send_ephemeral(frame).is_ok(),
            Self::Tunnel(t) => t.send_ephemeral(frame).is_ok(),
        }
    }

    #[inline]
    fn stop(&self) {
        match self {
            Self::Quic(q) => q.stop(),
            Self::Tunnel(t) => t.stop(),
        }
    }

    #[inline]
    fn close(&self) {
        match self {
            Self::Quic(q) => q.close(),
            Self::Tunnel(t) => t.close(),
        }
    }
}

struct ClientLink {
    id: u64,
    transport: &'static str,
    tx: Arc<tokio::sync::Mutex<LinkTx>>,
    media: Option<MediaTransport>,
    custom_msg_id: AtomicU32,
    read_done_tx: watch::Sender<bool>,
    read_done_rx: watch::Receiver<bool>,
    retired_tx: watch::Sender<bool>,
    retired_rx: watch::Receiver<bool>,
}

impl ClientLink {
    fn new(
        id: u64,
        transport: &'static str,
        writer: Box<dyn ReliableWriter>,
        media: Option<MediaTransport>,
    ) -> Arc<Self> {
        let (read_done_tx, read_done_rx) = watch::channel(false);
        let (retired_tx, retired_rx) = watch::channel(false);
        Arc::new(Self {
            id,
            transport,
            tx: Arc::new(tokio::sync::Mutex::new(LinkTx {
                writer,
                tx_buf: Vec::with_capacity(512),
            })),
            media,
            custom_msg_id: AtomicU32::new(0),
            read_done_tx,
            read_done_rx,
            retired_tx,
            retired_rx,
        })
    }

    async fn close_all(&self) {
        if let Some(m) = &self.media {
            m.stop();
        }
        {
            let mut tx = self.tx.lock().await;
            tx.writer.close().await;
        }
        if let Some(m) = &self.media {
            m.close();
        }
    }

    async fn close_all_bounded(
        &self,
        deadline: tokio::time::Instant,
        shutdown: &mut watch::Receiver<bool>,
    ) {
        self.stop_media_sync();
        if !*shutdown.borrow() {
            tokio::select! {
                _ = tokio::time::timeout_at(deadline, self.close_all()) => {}
                _ = shutdown.changed() => {}
            }
        }
        self.close_media_sync();
    }

    fn stop_media_sync(&self) {
        if let Some(m) = &self.media {
            m.stop();
        }
    }

    fn close_media_sync(&self) {
        if let Some(m) = &self.media {
            m.close();
        }
    }

    fn retire_sync(&self) {
        // Stop datagram rx / clear sink WITHOUT closing quinn::Connection so
        // Close(REPLACED/LEAVE) can still be sent on the old reliable stream.
        self.stop_media_sync();
        let _ = self.retired_tx.send(true);
    }

    async fn wait_read_done(&self) {
        let mut rx = self.read_done_rx.clone();
        if *rx.borrow() {
            return;
        }
        let _ = rx.changed().await;
    }
}

#[derive(Clone, Copy)]
pub(super) struct AttachMeta {
    pub(super) tracks_rev: u64,
    pub(super) subs_rev: u64,
    pub(super) attach_sent_subs: bool,
}

struct JoinGuard {
    inner: Arc<ClientInner>,
    armed: bool,
}

impl Drop for JoinGuard {
    fn drop(&mut self) {
        if self.armed && self.inner.state() == ClientState::Connecting {
            self.inner.finish_close(CloseCode::Unavailable);
        }
    }
}

struct LeaveGuard {
    inner: Arc<ClientInner>,
    prev: ClientState,
    lnk: Option<Arc<ClientLink>>,
    armed: bool,
}

impl Drop for LeaveGuard {
    fn drop(&mut self) {
        if self.armed {
            let (
                read_task,
                handover_cancel,
                handover_task,
                retire_tasks,
                draining,
                preconnect,
                rt,
                sink,
            ) = {
                let mut st = lock_mu(&self.inner.mu);
                st.state = ClientState::Closed;
                st.early = Weak::new();
                ClientInner::push_closed_locked(&mut st, self.prev, CloseCode::Leave);
                let rt = rt_handle_or_current(&st);
                (
                    st.read_task.take(),
                    st.handover_cancel.take(),
                    st.handover_task.take(),
                    core::mem::take(&mut st.retire_tasks),
                    ClientInner::take_draining_locked(&mut st),
                    st.preconnect.take(),
                    rt,
                    st.media_sink.take(),
                )
            };
            if let Some(slot) = preconnect {
                ClientInner::close_preconnect_slot(slot, rt);
            }
            if let Some(d) = draining {
                d.retire_sync();
                d.close_media_sync();
            }
            if let Some(l) = self.lnk.take() {
                l.retire_sync();
                l.close_media_sync();
            }
            if let Some(tx) = handover_cancel {
                let _ = tx.send(true);
            }
            let _ = self.inner.shutdown_tx.send(true);
            if let Some(t) = read_task {
                t.abort();
            }
            if let Some(t) = handover_task {
                t.abort();
            }
            for t in retire_tasks {
                t.abort();
            }
            drop(sink);
            self.inner.drain_transitions();
        }
    }
}

struct DialLinkGuard {
    lnk: Option<Arc<ClientLink>>,
}

impl Drop for DialLinkGuard {
    fn drop(&mut self) {
        if let Some(l) = self.lnk.take() {
            l.retire_sync();
            l.close_media_sync();
        }
    }
}

struct TransitionDrainGuard<'a> {
    inner: &'a Arc<ClientInner>,
    active: bool,
}

impl Drop for TransitionDrainGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            lock_mu(&self.inner.mu).transition_draining = false;
        }
    }
}

struct WriteCancelGuard {
    inner: Arc<ClientInner>,
    link_id: u64,
    armed: bool,
}

impl Drop for WriteCancelGuard {
    fn drop(&mut self) {
        if self.armed {
            self.inner
                .handle_link_failure_bg(self.link_id, CloseCode::Unavailable);
        }
    }
}

struct ClientOwnerGuard {
    inner: Arc<ClientInner>,
}

impl Drop for ClientOwnerGuard {
    fn drop(&mut self) {
        let (
            lnk,
            preconnect,
            draining,
            read_task,
            handover_cancel,
            handover_task,
            retire_tasks,
            sink,
        ) = {
            let mut st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return;
            }
            st.state = ClientState::Closed;
            st.early = Weak::new();
            st.transition_queue.clear();
            st.transition_custom_bytes = 0;
            (
                st.lnk.take(),
                st.preconnect.take(),
                ClientInner::take_draining_locked(&mut st),
                st.read_task.take(),
                st.handover_cancel.take(),
                st.handover_task.take(),
                core::mem::take(&mut st.retire_tasks),
                st.media_sink.take(),
            )
        };
        if let Some(slot) = preconnect {
            ClientInner::close_preconnect_slot(slot, None);
        }
        if let Some(d) = draining {
            d.retire_sync();
            d.close_media_sync();
        }
        if let Some(tx) = handover_cancel {
            let _ = tx.send(true);
        }
        let _ = self.inner.shutdown_tx.send(true);
        if let Some(l) = lnk {
            l.retire_sync();
            l.close_media_sync();
        }
        if let Some(t) = read_task {
            t.abort();
        }
        if let Some(t) = handover_task {
            t.abort();
        }
        for t in retire_tasks {
            t.abort();
        }
        drop(sink);
    }
}

#[inline]
pub(super) fn lock_mu<T>(mu: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mu.lock().unwrap_or_else(|e| e.into_inner())
}

#[inline]
fn read_rw<T>(rw: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    rw.read().unwrap_or_else(|e| e.into_inner())
}

#[inline]
fn write_rw<T>(rw: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    rw.write().unwrap_or_else(|e| e.into_inner())
}

enum InstallOutcome {
    Installed(Option<(Arc<ClientLink>, CloseCode)>),
    Superseded,
    Rejected,
}

struct PreconnectReady {
    raw_link: ReliableLink,
    media: Option<Arc<QuicMediaConn>>,
    expires_at: tokio::time::Instant,
    ttl_task: JoinHandle<()>,
}

enum PreconnectSlot {
    Dialing {
        id: u64,
        url: String,
        done_tx: watch::Sender<Option<bool>>,
        done_rx: watch::Receiver<Option<bool>>,
        task: JoinHandle<()>,
    },
    Ready {
        id: u64,
        url: String,
        ready: PreconnectReady,
    },
}

fn rt_handle_or_current(st: &MutableState) -> Option<tokio::runtime::Handle> {
    st.rt_handle
        .clone()
        .or_else(|| tokio::runtime::Handle::try_current().ok())
}

async fn close_raw_pair(mut raw_link: ReliableLink, media: Option<Arc<QuicMediaConn>>) {
    if let Some(m) = media {
        m.close();
    }
    let _ = tokio::time::timeout_at(
        tokio::time::Instant::now() + GRACEFUL_DRAIN,
        raw_link.writer.close(),
    )
    .await;
}

async fn wait_preconnect_done(
    rx: &mut watch::Receiver<Option<bool>>,
    deadline: tokio::time::Instant,
) -> Result<(), SignalError> {
    let waited = tokio::time::timeout_at(deadline, rx.wait_for(|v| v.is_some())).await;
    match waited {
        Ok(Ok(v)) if *v == Some(true) => Ok(()),
        Ok(Err(_)) | Ok(Ok(_)) => Err(SignalError::Unavailable("preconnect failed".into())),
        Err(_) => Err(SignalError::Timeout),
    }
}

struct PreconnectDialGuard {
    inner: Arc<ClientInner>,
    id: u64,
    done_tx: watch::Sender<Option<bool>>,
    armed: bool,
}

impl Drop for PreconnectDialGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut st = lock_mu(&self.inner.mu);
        if matches!(
            &st.preconnect,
            Some(PreconnectSlot::Dialing { id, .. }) if *id == self.id
        ) {
            st.preconnect = None;
        }
        let _ = self.done_tx.send(Some(false));
    }
}

async fn ready_into_pair(
    ready: PreconnectReady,
    now: tokio::time::Instant,
) -> Option<(ReliableLink, Option<Arc<QuicMediaConn>>)> {
    ready.ttl_task.abort();
    if now < ready.expires_at {
        Some((ready.raw_link, ready.media))
    } else {
        close_raw_pair(ready.raw_link, ready.media).await;
        None
    }
}

/// What a client detaches under `mu` on its way to `Closed`.
struct ClosedParts {
    lnk: Option<Arc<ClientLink>>,
    preconnect: Option<PreconnectSlot>,
    handover_cancel: Option<watch::Sender<bool>>,
    handover_task: Option<JoinHandle<()>>,
    retire_tasks: Vec<JoinHandle<()>>,
    sink: Option<Arc<dyn MediaSink>>,
}

enum LinkCloseOutcome {
    Stale,
    SourceLost,
    Closed,
    Reconnect {
        old: Option<Arc<ClientLink>>,
        target: String,
        hc: Option<watch::Sender<bool>>,
        ht: Option<JoinHandle<()>>,
    },
}

enum TransitionEvent {
    State(ClientState, ClientState),
    Attached {
        link_id: u64,
        info: AttachedInfo,
    },
    SessionUpdate {
        link_id: u64,
        dir: SessionUpdate,
    },
    CustomEvent {
        link_id: u64,
        ev: CustomEvent,
    },
    StateDelta {
        link_id: u64,
        session_gen: u64,
        delta: StateDelta,
    },
    StateChanged {
        link_id: u64,
        session_gen: u64,
        snap: CallSnapshot,
    },
    StartLink {
        lnk: Arc<ClientLink>,
        reader: Box<dyn ReliableReader>,
        gen: u32,
        needs_resync_after_stage: bool,
    },
    Closed(CloseCode),
}

struct DrainingState {
    lnk: Arc<ClientLink>,
    started_at: std::time::Instant,
    routes: RouteSnapshot,
    new_rtp_seen: u8,
    bicast_left: u8,
    timer: Option<JoinHandle<()>>,
}

struct MutableState {
    state: ClientState,
    gen: u32,
    active_gen: u32,
    session_gen: u64,
    next_link_id: u64,
    next_preconnect_id: u64,
    preconnect: Option<PreconnectSlot>,
    active_url: String,
    resume_token: Vec<u8>,
    lnk: Option<Arc<ClientLink>>,
    /// A dial whose `Attach` declared tracks: RTP may follow it before `Attached`.
    early: Weak<ClientLink>,
    flaps: FlapGuard,
    draining: Option<DrainingState>,
    media_sink: Option<Arc<dyn MediaSink>>,
    tracks: Arc<[Track]>,
    tracks_rev: u64,
    sub_tracker: SubscriptionTracker,
    rt_handle: Option<tokio::runtime::Handle>,
    read_task: Option<JoinHandle<()>>,
    handover_id: u64,
    handover_source_lost: bool,
    handover_source_lost_code: CloseCode,
    handover_cancel: Option<watch::Sender<bool>>,
    handover_task: Option<JoinHandle<()>>,
    retire_tasks: Vec<JoinHandle<()>>,
    transition_queue: VecDeque<TransitionEvent>,
    transition_custom_bytes: usize,
    transition_draining: bool,
    closed_queued: bool,
}

impl MutableState {
    /// Media of the installed link, or of a dial that may already carry RTP.
    fn rtp_media(&self) -> Option<MediaTransport> {
        if self.state == ClientState::Closed {
            return None;
        }
        match &self.lnk {
            Some(l) => l.media.clone(),
            None => self.early.upgrade()?.media.clone(),
        }
    }
}

struct ClientInner {
    cfg: ClientConfig,
    listener: Arc<dyn Listener>,
    store: RwLock<CallStateStore>,
    mu: Mutex<MutableState>,
    closed_once: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    net: Mutex<NetworkMonitor>,
    net_tx: watch::Sender<NetSignal>,
    /// Anything received since [`ClientInner::watch_offline_link`] last looked.
    rx_seen: AtomicBool,
    started: tokio::time::Instant,
}

/// Network state the dial and backoff loops react to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct NetSignal {
    /// Bumped on every network change.
    pub(super) changes: u64,
    pub(super) offline: bool,
}

/// Run one dial, giving up on it (`None`) when the network changes underneath. A dial younger
/// than [`REDIAL_DEBOUNCE_MS`] gets until that age to finish first.
pub(super) async fn unless_network_changes<T>(
    net: &mut watch::Receiver<NetSignal>,
    dial: impl core::future::Future<Output = T>,
) -> Option<T> {
    let redial_at = tokio::time::Instant::now() + Duration::from_millis(REDIAL_DEBOUNCE_MS);
    let seen = net.borrow_and_update().changes;
    tokio::pin!(dial);
    tokio::select! {
        biased;
        r = &mut dial => return Some(r),
        _ = net.wait_for(|s| s.changes != seen) => {}
    }
    tokio::select! {
        biased;
        r = &mut dial => Some(r),
        _ = tokio::time::sleep_until(redial_at) => None,
    }
}

impl ClientInner {
    fn state(&self) -> ClientState {
        lock_mu(&self.mu).state
    }

    fn transition_eviction_rank(ev: &TransitionEvent) -> Option<u8> {
        match ev {
            TransitionEvent::CustomEvent { .. } => Some(0),
            TransitionEvent::StateDelta { .. } => Some(1),
            TransitionEvent::StateChanged { .. } => Some(2),
            TransitionEvent::State(..)
            | TransitionEvent::Attached { .. }
            | TransitionEvent::SessionUpdate { .. }
            | TransitionEvent::StartLink { .. }
            | TransitionEvent::Closed(_) => None,
        }
    }

    fn push_transition_locked(st: &mut MutableState, ev: TransitionEvent) {
        if let TransitionEvent::CustomEvent { ev: ce, .. } = &ev {
            let add = ce.data.len();
            if st.transition_queue.len() >= MAX_TRANSITION_QUEUE
                || st.transition_custom_bytes.saturating_add(add) > MAX_TRANSITION_CUSTOM_BYTES
            {
                return;
            }
            st.transition_custom_bytes = st.transition_custom_bytes.saturating_add(add);
            st.transition_queue.push_back(ev);
            return;
        }
        if st.transition_queue.len() >= MAX_TRANSITION_QUEUE {
            let mut best: Option<(usize, u8)> = None;
            for (idx, existing) in st.transition_queue.iter().enumerate() {
                let Some(rank) = Self::transition_eviction_rank(existing) else {
                    continue;
                };
                if best.is_none_or(|(_, best_rank)| rank < best_rank) {
                    best = Some((idx, rank));
                    if rank == 0 {
                        break;
                    }
                }
            }
            if let Some((pos, _)) = best {
                if let Some(TransitionEvent::CustomEvent { ev: ce, .. }) =
                    st.transition_queue.remove(pos)
                {
                    st.transition_custom_bytes =
                        st.transition_custom_bytes.saturating_sub(ce.data.len());
                }
            } else if matches!(
                ev,
                TransitionEvent::StateDelta { .. } | TransitionEvent::StateChanged { .. }
            ) {
                return;
            }
        }
        st.transition_queue.push_back(ev);
    }

    fn is_current_state_event(&self, link_id: u64, session_gen: u64) -> bool {
        if self.closed_once.load(Ordering::Acquire) {
            return false;
        }
        let st = lock_mu(&self.mu);
        st.lnk.as_ref().is_some_and(|l| l.id == link_id) || st.session_gen == session_gen
    }

    fn is_draining_link(&self, link_id: u64) -> bool {
        let st = lock_mu(&self.mu);
        st.state != ClientState::Closed && st.draining.as_ref().is_some_and(|d| d.lnk.id == link_id)
    }

    fn transition_locked(st: &mut MutableState, to: ClientState) -> bool {
        let from = st.state;
        if from == to || !valid_client_transition(from, to) {
            return false;
        }
        st.state = to;
        if !st.closed_queued && to != ClientState::Closed {
            Self::push_transition_locked(st, TransitionEvent::State(from, to));
        }
        true
    }

    fn push_closed_locked(st: &mut MutableState, prev: ClientState, code: CloseCode) {
        if st.closed_queued {
            return;
        }
        st.closed_queued = true;
        if prev != ClientState::Closed {
            Self::push_transition_locked(st, TransitionEvent::State(prev, ClientState::Closed));
        }
        Self::push_transition_locked(st, TransitionEvent::Closed(code));
    }

    /// Reentrancy-safe, strictly FIFO drainer for connection-state, attachment,
    /// initial state, and close callbacks. Guarantees callbacks are never
    /// invoked while holding `self.mu` and never after `on_closed`, and that
    /// `read_loop` / media sink attach only after initial `on_attached` drains.
    fn drain_transitions(self: &Arc<Self>) {
        loop {
            let ev = {
                let mut st = lock_mu(&self.mu);
                if st.transition_draining {
                    return;
                }
                let Some(ev) = st.transition_queue.pop_front() else {
                    return;
                };
                if let TransitionEvent::CustomEvent { ev: ce, .. } = &ev {
                    st.transition_custom_bytes =
                        st.transition_custom_bytes.saturating_sub(ce.data.len());
                }
                st.transition_draining = true;
                ev
            };
            let mut drain_guard = TransitionDrainGuard {
                inner: self,
                active: true,
            };
            match ev {
                TransitionEvent::State(from, to) => {
                    self.listener.on_connection_state_changed(from, to);
                }
                TransitionEvent::Attached { link_id, info } => {
                    if self.is_current(link_id) {
                        self.listener.on_attached(info);
                    }
                }
                TransitionEvent::SessionUpdate { link_id, dir } => {
                    if self.is_current(link_id) {
                        self.listener.on_session_update(dir);
                    }
                }
                TransitionEvent::CustomEvent { link_id, ev } => {
                    if self.is_current(link_id) {
                        self.listener.on_custom_event(ev);
                    }
                }
                TransitionEvent::StateDelta {
                    link_id,
                    session_gen,
                    delta,
                } => {
                    if self.is_current_state_event(link_id, session_gen) {
                        self.listener.on_state_delta(delta);
                    }
                }
                TransitionEvent::StateChanged {
                    link_id,
                    session_gen,
                    snap,
                } => {
                    if self.is_current_state_event(link_id, session_gen) {
                        self.listener.on_state_changed(snap);
                    }
                }
                TransitionEvent::StartLink {
                    lnk,
                    reader,
                    gen,
                    needs_resync_after_stage,
                } => {
                    let should_start = {
                        let st = lock_mu(&self.mu);
                        st.state != ClientState::Closed
                            && st.lnk.as_ref().is_some_and(|l| l.id == lnk.id)
                    };
                    if should_start {
                        // Bind the media sink outside self.mu and before spawning read_loop
                        // so on_generation_changed never deadlocks and early tunneled RTP is not dropped.
                        if let Some(m) = lnk.media.as_ref() {
                            let bridge = Arc::new(ClientMediaBridge {
                                inner: Arc::downgrade(self),
                                link_id: lnk.id,
                            });
                            m.set_sink(Some(bridge), gen);
                        }
                        let (old_task, clear_sink) = {
                            let mut st = lock_mu(&self.mu);
                            if st.state == ClientState::Closed
                                || st.lnk.as_ref().is_none_or(|l| l.id != lnk.id)
                            {
                                (None, true)
                            } else {
                                let handle = st
                                    .rt_handle
                                    .clone()
                                    .or_else(|| tokio::runtime::Handle::try_current().ok());
                                let old = if let Some(h) = handle {
                                    let inner = Arc::clone(self);
                                    let loop_lnk = Arc::clone(&lnk);
                                    let task = h.spawn(async move {
                                        inner.read_loop(loop_lnk, reader).await;
                                    });
                                    st.read_task.replace(task)
                                } else {
                                    None
                                };
                                (old, false)
                            }
                        };
                        if clear_sink {
                            if let Some(m) = lnk.media.as_ref() {
                                m.set_sink(None, 0);
                            }
                        }
                        drop(old_task);
                        if needs_resync_after_stage {
                            self.spawn_reconnect_if_current(lnk.id, CloseCode::Unavailable);
                        }
                    }
                }
                TransitionEvent::Closed(code) => {
                    self.closed_once.store(true, Ordering::Release);
                    self.listener.on_closed(code);
                }
            }
            let mut st = lock_mu(&self.mu);
            st.transition_draining = false;
            drain_guard.active = false;
            if st.transition_queue.is_empty() {
                return;
            }
        }
    }

    pub(super) fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    fn on_network_changed(self: &Arc<Self>) {
        self.on_network_changed_inner(true);
    }

    fn clear_preconnect(self: &Arc<Self>) {
        let (slot, rt) = {
            let mut st = lock_mu(&self.mu);
            (st.preconnect.take(), rt_handle_or_current(&st))
        };
        if let Some(slot) = slot {
            Self::close_preconnect_slot(slot, rt);
        }
    }

    fn on_network_changed_inner(self: &Arc<Self>, bump_changes: bool) {
        lock_mu(&self.mu).flaps.on_network_changed();
        self.clear_preconnect();
        if bump_changes {
            // Wakes backoffs and restarts in-flight dials; an attached link migrates below.
            self.net_tx.send_modify(|s| s.changes += 1);
        }
        self.start_migrate(
            None,
            Migrate {
                url: String::new(),
                resume_token: Vec::new(),
                deadline_ms: 0,
                reason: GoAwayReason::Unspecified,
            },
            false,
        );
    }

    /// Give up on the current link if the device stays offline and nothing arrives on it for
    /// [`LINK_GRACE_MS`]. Traffic proves the offline report wrong and keeps the link.
    fn watch_offline_link(self: &Arc<Self>) {
        let Some(handle) = lock_mu(&self.mu).rt_handle.clone() else {
            return; // Not joined yet, so there is no link to watch.
        };
        self.rx_seen.store(false, Ordering::Relaxed);
        let inner = Arc::clone(self);
        let mut net = self.net_tx.subscribe();
        let mut shutdown = self.shutdown_rx.clone();
        let seen = net.borrow().changes;
        handle.spawn(async move {
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(LINK_GRACE_MS)) => {}
                    _ = net.wait_for(|s| !s.offline || s.changes != seen) => return,
                    _ = shutdown.changed() => return,
                }
                if inner.rx_seen.swap(false, Ordering::Relaxed) {
                    continue;
                }
                let link_id = lock_mu(&inner.mu).lnk.as_ref().map(|l| l.id);
                if let Some(id) = link_id {
                    inner.handle_link_failure_bg(id, CloseCode::Unavailable);
                }
                return;
            }
        });
    }

    fn is_current(&self, link_id: u64) -> bool {
        let st = lock_mu(&self.mu);
        st.state != ClientState::Closed && st.lnk.as_ref().is_some_and(|l| l.id == link_id)
    }

    fn cancel_handover_locked(st: &mut MutableState) -> Option<JoinHandle<()>> {
        st.handover_id = st.handover_id.wrapping_add(1);
        st.handover_source_lost = false;
        if let Some(tx) = st.handover_cancel.take() {
            let _ = tx.send(true);
        }
        st.handover_task.take()
    }

    /// If a handover is currently in flight for `link_id`, record that the
    /// dying source link was lost so `run_migrate` finishes unbothered instead
    /// of being aborted by source EOF/`Drain`/`Unavailable`.
    /// Recognizes ownership via `handover_cancel.is_some()` so source EOF
    /// arriving during the `Handover` transition callback preserves the migration.
    fn mark_source_lost_if_handover(&self, link_id: u64, code: CloseCode) -> bool {
        let detached = {
            let mut st = lock_mu(&self.mu);
            if st.state == ClientState::Handover
                && st.handover_cancel.is_some()
                && st.lnk.as_ref().is_some_and(|l| l.id == link_id)
            {
                st.handover_source_lost = true;
                st.handover_source_lost_code = code;
                st.lnk.take()
            } else {
                return false;
            }
        };
        if let Some(old) = detached {
            old.retire_sync();
        }
        true
    }

    /// Atomically validate link ownership, optionally mark store resync,
    /// classify source-loss during handover, and perform terminal close or
    /// reconnect transition in ONE `self.mu` critical section.
    fn handle_link_close_event(
        self: &Arc<Self>,
        link_id: u64,
        code: CloseCode,
        mark_resync: bool,
    ) -> LinkCloseOutcome {
        enum Inner {
            Stale,
            SourceLost(Option<Arc<ClientLink>>),
            Closed(ClosedParts),
            Reconnect(
                Option<Arc<ClientLink>>,
                String,
                Option<watch::Sender<bool>>,
                Option<JoinHandle<()>>,
            ),
        }
        let inner = {
            let mut st = lock_mu(&self.mu);
            if st.state == ClientState::Closed {
                Inner::Stale
            } else if st.draining.as_ref().is_some_and(|d| d.lnk.id == link_id) {
                if let Some(d) = st.draining.take() {
                    if let Some(t) = d.timer {
                        t.abort();
                    }
                    d.lnk.retire_sync();
                    d.lnk.close_media_sync();
                }
                Inner::Stale
            } else if st.lnk.as_ref().is_none_or(|l| l.id != link_id) {
                Inner::Stale
            } else {
                if mark_resync {
                    write_rw(&self.store).mark_resync_needed();
                }
                let in_handover = st.state == ClientState::Handover && st.handover_cancel.is_some();
                let is_terminal = action_for_close_code(code) == CloseAction::Terminal;
                if in_handover && (!is_terminal || code == CloseCode::Replaced) {
                    st.handover_source_lost = true;
                    st.handover_source_lost_code = code;
                    Inner::SourceLost(st.lnk.take())
                } else if is_terminal {
                    if st.closed_queued {
                        Inner::Stale
                    } else {
                        Inner::Closed(Self::close_locked(&mut st, code))
                    }
                } else {
                    let hc = st.handover_cancel.take();
                    let ht = st.handover_task.take();
                    st.handover_id = st.handover_id.wrapping_add(1);
                    st.handover_source_lost = false;
                    if let Some(d) = Self::take_draining_locked(&mut st) {
                        d.retire_sync();
                        d.close_media_sync();
                    }
                    let old = st.lnk.take();
                    Self::transition_locked(&mut st, ClientState::Reconnecting);
                    Inner::Reconnect(old, st.active_url.clone(), hc, ht)
                }
            }
        };
        match inner {
            Inner::Stale => LinkCloseOutcome::Stale,
            Inner::SourceLost(detached) => {
                if let Some(old) = detached {
                    old.retire_sync();
                }
                LinkCloseOutcome::SourceLost
            }
            Inner::Closed(parts) => {
                self.finish_closed_parts(parts);
                LinkCloseOutcome::Closed
            }
            Inner::Reconnect(old, target, hc, ht) => LinkCloseOutcome::Reconnect {
                old,
                target,
                hc,
                ht,
            },
        }
    }

    fn track_retire_task(&self, handle: JoinHandle<()>) {
        let excess = {
            let mut st = lock_mu(&self.mu);
            if st.state == ClientState::Closed {
                Some(handle)
            } else {
                st.retire_tasks.retain(|h| !h.is_finished());
                if st.retire_tasks.len() >= MAX_RETIRE_TASKS {
                    let old = st.retire_tasks.remove(0);
                    st.retire_tasks.push(handle);
                    Some(old)
                } else {
                    st.retire_tasks.push(handle);
                    None
                }
            }
        };
        if let Some(h) = excess {
            h.abort();
        }
    }

    fn take_draining_locked(st: &mut MutableState) -> Option<Arc<ClientLink>> {
        let d = st.draining.take()?;
        if let Some(t) = d.timer {
            t.abort();
        }
        Some(d.lnk)
    }

    fn retire_draining_if_current(self: &Arc<Self>, link_id: u64) {
        let old = {
            let mut st = lock_mu(&self.mu);
            if st.draining.as_ref().is_some_and(|d| d.lnk.id == link_id) {
                Self::take_draining_locked(&mut st)
            } else {
                None
            }
        };
        if let Some(l) = old {
            self.retire_link_bg(l, CloseCode::Replaced);
        }
    }

    fn retire_link_bg(self: &Arc<Self>, old: Arc<ClientLink>, code: CloseCode) {
        old.retire_sync();
        let rt_handle = lock_mu(&self.mu)
            .rt_handle
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        let Some(rt_handle) = rt_handle else {
            old.close_media_sync();
            return;
        };
        let inner = Arc::clone(self);
        let mut shutdown = self.shutdown_rx.clone();
        let handle = rt_handle.spawn(async move {
            let drain_deadline = tokio::time::Instant::now() + GRACEFUL_DRAIN;
            if !*shutdown.borrow() {
                let close_req = SfuRequest::Close(Close { code });
                tokio::select! {
                    _ = tokio::time::timeout_at(drain_deadline, inner.send_req(&old, &close_req)) => {}
                    _ = shutdown.changed() => {}
                }
                tokio::select! {
                    _ = tokio::time::timeout_at(drain_deadline, old.wait_read_done()) => {}
                    _ = shutdown.changed() => {}
                }
            }
            old.close_all_bounded(drain_deadline, &mut shutdown).await;
        });
        self.track_retire_task(handle);
    }

    async fn send_req(&self, lnk: &ClientLink, req: &SfuRequest) -> Result<(), SignalError> {
        let mut tx = lnk.tx.lock().await;
        req.encode_frame_into(tx.prepare_buf())?;
        tx.flush_buf().await
    }

    /// Move to `Closed` and detach everything [`Self::finish_closed_parts`] tears down.
    fn close_locked(st: &mut MutableState, code: CloseCode) -> ClosedParts {
        let prev = st.state;
        st.state = ClientState::Closed;
        st.early = Weak::new();
        Self::push_closed_locked(st, prev, code);
        if let Some(d) = Self::take_draining_locked(st) {
            d.retire_sync();
            d.close_media_sync();
        }
        ClosedParts {
            lnk: st.lnk.take(),
            preconnect: st.preconnect.take(),
            handover_cancel: st.handover_cancel.take(),
            handover_task: st.handover_task.take(),
            retire_tasks: core::mem::take(&mut st.retire_tasks),
            sink: st.media_sink.take(),
        }
    }

    fn close_preconnect_slot(slot: PreconnectSlot, rt_handle: Option<tokio::runtime::Handle>) {
        match slot {
            PreconnectSlot::Dialing { task, done_tx, .. } => {
                task.abort();
                let _ = done_tx.send(Some(false));
            }
            PreconnectSlot::Ready { ready, .. } => {
                ready.ttl_task.abort();
                if let Some(h) = rt_handle {
                    h.spawn(close_raw_pair(ready.raw_link, ready.media));
                } else if let Some(m) = ready.media {
                    m.close();
                }
            }
        }
    }

    async fn take_preconnect(
        self: &Arc<Self>,
        target: &str,
        deadline: tokio::time::Instant,
    ) -> Option<(ReliableLink, Option<Arc<QuicMediaConn>>)> {
        let (wait_rx, stale, rt) = {
            let mut st = lock_mu(&self.mu);
            match &st.preconnect {
                None => return None,
                Some(PreconnectSlot::Dialing { url, done_rx, .. }) if url == target => {
                    (Some(done_rx.clone()), None, None)
                }
                Some(PreconnectSlot::Ready { url, .. }) if url == target => (None, None, None),
                Some(_) => (None, st.preconnect.take(), rt_handle_or_current(&st)),
            }
        };
        if let Some(slot) = stale {
            Self::close_preconnect_slot(slot, rt);
            return None;
        }
        if let Some(mut rx) = wait_rx {
            let _ = tokio::time::timeout_at(deadline, rx.wait_for(|v| v.is_some())).await;
        }
        let taken = {
            let mut st = lock_mu(&self.mu);
            match st.preconnect.take() {
                Some(PreconnectSlot::Ready { url, ready, .. }) if url == target => Some(ready),
                Some(other) => {
                    let rt = rt_handle_or_current(&st);
                    drop(st);
                    Self::close_preconnect_slot(other, rt);
                    return None;
                }
                None => None,
            }
        }?;
        ready_into_pair(taken, tokio::time::Instant::now()).await
    }

    /// Tear down what [`Self::close_locked`] detached. Call without holding `mu`.
    fn finish_closed_parts(self: &Arc<Self>, parts: ClosedParts) {
        if let Some(slot) = parts.preconnect {
            let rt = rt_handle_or_current(&lock_mu(&self.mu));
            Self::close_preconnect_slot(slot, rt);
        }
        if let Some(tx) = parts.handover_cancel {
            let _ = tx.send(true);
        }
        let _ = self.shutdown_tx.send(true);
        if let Some(t) = parts.handover_task {
            t.abort();
        }
        for t in parts.retire_tasks {
            t.abort();
        }
        if let Some(l) = parts.lnk {
            l.retire_sync();
            l.close_media_sync();
            let rt_handle = lock_mu(&self.mu)
                .rt_handle
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok());
            if let Some(h) = rt_handle {
                h.spawn(async move {
                    let deadline = tokio::time::Instant::now() + GRACEFUL_DRAIN;
                    let _ = tokio::time::timeout_at(deadline, l.close_all()).await;
                    l.close_media_sync();
                });
            }
        }
        drop(parts.sink);
        self.drain_transitions();
    }

    fn finish_close(self: &Arc<Self>, code: CloseCode) {
        let parts = {
            let mut st = lock_mu(&self.mu);
            if st.closed_queued {
                return;
            }
            Self::close_locked(&mut st, code)
        };
        self.finish_closed_parts(parts);
    }

    fn handle_link_failure_bg(self: &Arc<Self>, link_id: u64, code: CloseCode) {
        if self.mark_source_lost_if_handover(link_id, code) {
            return;
        }
        self.spawn_reconnect_if_current(link_id, code);
    }

    fn spawn_reconnect_if_current(self: &Arc<Self>, link_id: u64, code: CloseCode) {
        let handle = {
            let st = lock_mu(&self.mu);
            if st.state == ClientState::Closed || st.lnk.as_ref().is_none_or(|l| l.id != link_id) {
                return;
            }
            st.rt_handle
                .clone()
                .or_else(|| tokio::runtime::Handle::try_current().ok())
        };
        let Some(handle) = handle else {
            return;
        };
        let inner = Arc::clone(self);
        handle.spawn(async move {
            inner.reconnect_if_current(link_id, code).await;
        });
    }

    async fn dial_and_attach(
        self: &Arc<Self>,
        target: &str,
        is_join: bool,
        token: Vec<u8>,
        deadline: tokio::time::Instant,
        expected_handover_id: Option<u64>,
    ) -> Result<
        (
            Arc<ClientLink>,
            Box<dyn ReliableReader>,
            Attached,
            Vec<crate::proto::CallState>,
            bool,
            AttachMeta,
            u32,
        ),
        SignalError,
    > {
        let resume_epoch = if is_join {
            0
        } else {
            let s = read_rw(&self.store);
            if !s.has_snapshot() || s.needs_resync() {
                0
            } else {
                s.epoch()
            }
        };
        let preconn = if is_join && expected_handover_id.is_none() {
            self.take_preconnect(target, deadline).await
        } else {
            None
        };
        let (mut raw_link, media) = match preconn {
            Some(pair) => pair,
            None => {
                self.cfg
                    .connector
                    .connect_with_deadline(target, deadline)
                    .await?
            }
        };
        let params = {
            let mut st = lock_mu(&self.mu);
            let owner_ok = if let Some(hid) = expected_handover_id {
                st.state == ClientState::Handover && st.handover_id == hid
            } else {
                true
            };
            if st.state == ClientState::Closed || !owner_ok {
                None
            } else {
                st.gen = st.gen.wrapping_add(1).max(1);
                st.next_link_id += 1;
                let (attach_sub, attach_subs_rev) =
                    st.sub_tracker.build_attach_subscribe(resume_epoch);
                Some((
                    st.gen,
                    st.next_link_id,
                    Arc::clone(&st.tracks),
                    st.tracks_rev,
                    attach_sub,
                    attach_subs_rev,
                ))
            }
        };
        let Some((gen, link_id, tracks, tracks_rev, attach_sub, attach_subs_rev)) = params else {
            if let Some(m) = &media {
                m.close();
            }
            let _ = tokio::time::timeout_at(
                tokio::time::Instant::now() + GRACEFUL_DRAIN,
                raw_link.writer.close(),
            )
            .await;
            return Err(SignalError::ClientClosed);
        };
        let (mut raw_link, media) = match media {
            Some(q) => (raw_link, Some(MediaTransport::Quic(q))),
            None if matches!(raw_link.transport, "tcp" | "ws") => {
                let (wrapped, tunnel) = TunnelMediaConn::wrap(raw_link);
                (wrapped, Some(MediaTransport::Tunnel(tunnel)))
            }
            None => (raw_link, None),
        };
        let mode = if is_join {
            AttachMode::Join(Join {
                token,
                call_cid: self.cfg.call_cid.clone(),
                unified_session_id: self.cfg.unified_session_id.clone(),
                client_details: self.cfg.client_details.clone(),
            })
        } else {
            let (epoch, state_version) = {
                let s = read_rw(&self.store);
                if !s.has_snapshot() || s.needs_resync() {
                    (0, 0)
                } else {
                    (s.epoch(), s.version())
                }
            };
            AttachMode::Resume(Resume {
                token,
                epoch,
                state_version,
            })
        };
        let lnk = ClientLink::new(link_id, raw_link.transport, raw_link.writer, media);
        let mut dial_guard = DialLinkGuard {
            lnk: Some(Arc::clone(&lnk)),
        };
        let (send_res, attach_sent_subs) = {
            let mut tx = lnk.tx.lock().await;
            let mut sent_subs = attach_sub.is_some();
            let active_tracks = if tracks_rev > 0 || !tracks.is_empty() {
                Some(&*tracks)
            } else {
                None
            };
            let mut enc = SfuRequest::encode_attach_frame_into(
                Some(&mode),
                gen,
                self.cfg.include_metadata,
                self.cfg.e2ee,
                &self.cfg.codecs,
                active_tracks,
                attach_sub.as_ref(),
                tx.prepare_buf(),
            );
            // Size guard: omit Attach.subscribe if adding it exceeds MAX_MESSAGE_BYTES so
            // post-snapshot reconcile_desired sends Subscribe separately.
            if matches!(enc, Err(SignalError::InvalidFrameLength(_))) && attach_sub.is_some() {
                sent_subs = false;
                enc = SfuRequest::encode_attach_frame_into(
                    Some(&mode),
                    gen,
                    self.cfg.include_metadata,
                    self.cfg.e2ee,
                    &self.cfg.codecs,
                    active_tracks,
                    None,
                    tx.prepare_buf(),
                );
            }
            let res = match enc {
                Ok(()) => tokio::time::timeout_at(deadline, tx.flush_buf())
                    .await
                    .map_err(|_| SignalError::Timeout)
                    .and_then(|r| r),
                Err(e) => Err(e),
            };
            (res, sent_subs)
        };
        if let Err(e) = send_res {
            let mut shutdown = self.shutdown_rx.clone();
            lnk.close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, &mut shutdown)
                .await;
            return Err(e);
        }
        if !tracks.is_empty() {
            let mut st = lock_mu(&self.mu);
            if st.state != ClientState::Closed && st.lnk.is_none() {
                st.early = Arc::downgrade(&lnk);
            }
        }
        match self.wait_for_attached(&mut raw_link.reader, deadline).await {
            Ok((att, staged, staged_overflow)) => {
                dial_guard.lnk = None;
                Ok((
                    lnk,
                    raw_link.reader,
                    att,
                    staged,
                    staged_overflow,
                    AttachMeta {
                        tracks_rev,
                        subs_rev: attach_subs_rev,
                        attach_sent_subs,
                    },
                    gen,
                ))
            }
            Err(e) => {
                {
                    let mut st = lock_mu(&self.mu);
                    if st.early.ptr_eq(&Arc::downgrade(&lnk)) {
                        st.early = Weak::new();
                    }
                }
                let mut shutdown = self.shutdown_rx.clone();
                lnk.close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, &mut shutdown)
                    .await;
                Err(e)
            }
        }
    }

    async fn wait_for_attached(
        &self,
        reader: &mut Box<dyn ReliableReader>,
        deadline: tokio::time::Instant,
    ) -> Result<(Attached, Vec<crate::proto::CallState>, bool), SignalError> {
        let mut rx_buf = Vec::with_capacity(INITIAL_RX_CAP);
        let mut shutdown = self.shutdown_rx.clone();
        let mut staged = Vec::new();
        let mut staged_bytes = 0usize;
        let mut staged_overflow = false;
        loop {
            trim_rx_buf(&mut rx_buf);
            let res = tokio::select! {
                r = tokio::time::timeout_at(deadline, reader.read_frame(&mut rx_buf)) => {
                    r.map_err(|_| SignalError::Timeout)?
                }
                _ = shutdown.changed() => return Err(SignalError::ClientClosed),
            };
            res?;
            let Some(ev) = SfuEvent::decode(&rx_buf)? else {
                continue;
            };
            match ev {
                SfuEvent::Attached(att) => {
                    if att.e2ee_enabled && !self.cfg.e2ee {
                        return Err(SignalError::Closed(CloseCode::E2eeRequired));
                    }
                    validate_attached(&att)?;
                    return Ok((att, staged, staged_overflow));
                }
                SfuEvent::Close(c) => return Err(SignalError::Closed(c.code)),
                SfuEvent::CallState(cs) if !staged_overflow => {
                    let b = estimate_call_state_bytes(&cs);
                    if staged.len() >= MAX_PENDING_CHUNKS
                        || staged_bytes.saturating_add(b) > MAX_PENDING_BYTES
                    {
                        staged.clear();
                        staged_overflow = true;
                    } else {
                        staged_bytes = staged_bytes.saturating_add(b);
                        staged.push(cs);
                    }
                }
                _ => {}
            }
        }
    }

    /// Atomically validate ownership (including optional handover ID, expected
    /// source link, and deadline), clear handover state, commit attached
    /// session/epoch/inbound routes and staged snapshots, queue `(_, Attached)`
    /// along with attachment/state/start events in strict FIFO order, and install
    /// the new link.
    ///
    /// Strict lock order: `self.mu` -> `self.store`.
    #[allow(clippy::too_many_arguments)]
    fn install_link(
        self: &Arc<Self>,
        lnk: Arc<ClientLink>,
        reader: Box<dyn ReliableReader>,
        att: Attached,
        staged: Vec<crate::proto::CallState>,
        staged_overflow: bool,
        active_url: &str,
        attempt_gen: u32,
        attach_meta: AttachMeta,
        handover: Option<(u64, u64)>,
        handover_deadline: Option<tokio::time::Instant>,
    ) -> InstallOutcome {
        let session_update = att.session_update.clone();
        let want_snaps = self.listener.wants_state_snapshots();
        let want_deltas = self.listener.wants_state_deltas();
        let (ret_old, retire_code, prev_drain) = {
            let mut st = lock_mu(&self.mu);
            if st.state == ClientState::Closed || attempt_gen != st.gen {
                return InstallOutcome::Rejected;
            }
            if let Some(dl) = handover_deadline {
                if tokio::time::Instant::now() >= dl {
                    return InstallOutcome::Rejected;
                }
            }
            if let Some((hid, old_id)) = handover {
                if st.handover_id != hid
                    || (!st.handover_source_lost && st.lnk.as_ref().is_none_or(|l| l.id != old_id))
                {
                    return InstallOutcome::Rejected;
                }
                st.handover_cancel = None;
                st.handover_task = None;
                st.handover_source_lost = false;
            }
            st.flaps.on_attached(self.now_ms());
            self.rx_seen.store(true, Ordering::Relaxed);
            let old = st.lnk.replace(Arc::clone(&lnk));
            st.early = Weak::new();
            let prev_gen = st.active_gen;
            if !active_url.is_empty() {
                st.active_url = String::from(active_url);
            }
            st.resume_token = match session_update
                .as_ref()
                .filter(|d| !d.resume_token.is_empty())
            {
                Some(d) => d.resume_token.clone(),
                None => att.resume_token.clone(),
            };
            st.active_gen = st.gen;

            // Commit attached session/epoch/inbound routes BEFORE queueing (_, Attached).
            let staged_invalid = staged_overflow
                || (att.epoch != 0 && staged.iter().any(|cs| cs.epoch != att.epoch));
            let (epoch_changed_on_attach, old_session_id, old_routes) = {
                let mut store = write_rw(&self.store);
                let prev_epoch = store.epoch();
                let prev_session = String::from(store.session_id());
                let routes = store.snapshot_routes();
                store.apply_attached_session(
                    &att.session_id,
                    att.epoch,
                    session_update
                        .as_ref()
                        .and_then(|d| d.inbound_tracks.as_ref()),
                );
                if staged_invalid {
                    store.mark_resync_needed();
                }
                (
                    prev_epoch != 0 && att.epoch != 0 && att.epoch != prev_epoch,
                    prev_session,
                    routes,
                )
            };
            let retire_code = if !old_session_id.is_empty() && old_session_id == att.session_id {
                CloseCode::Replaced
            } else {
                CloseCode::Leave
            };
            let overlap = self.cfg.handover_overlap.min(Duration::from_millis(500));
            let use_overlap = handover.is_some()
                && !overlap.is_zero()
                && retire_code == CloseCode::Replaced
                && prev_gen != 0
                && old
                    .as_ref()
                    .is_some_and(|p| p.media.is_some() && lnk.media.is_some());
            let prev_drain = Self::take_draining_locked(&mut st);
            let ret_old = if use_overlap {
                if let Some(prev) = old {
                    let prev_id = prev.id;
                    let inner_timer = Arc::clone(self);
                    let timer = st
                        .rt_handle
                        .clone()
                        .or_else(|| tokio::runtime::Handle::try_current().ok())
                        .map(|h| {
                            h.spawn(async move {
                                tokio::time::sleep(overlap).await;
                                inner_timer.retire_draining_if_current(prev_id);
                            })
                        });
                    st.draining = Some(DrainingState {
                        lnk: prev,
                        started_at: std::time::Instant::now(),
                        routes: old_routes,
                        new_rtp_seen: 0,
                        bicast_left: 8,
                        timer,
                    });
                }
                None
            } else {
                if let Some(prev) = &old {
                    prev.retire_sync();
                }
                old
            };
            let session_changed_on_attach = !old_session_id.is_empty()
                && !att.session_id.is_empty()
                && old_session_id != att.session_id;
            if old_session_id.is_empty() || session_changed_on_attach {
                st.session_gen = st.session_gen.wrapping_add(1).max(1);
            }
            let session_gen = st.session_gen;
            st.sub_tracker.note_attached(
                epoch_changed_on_attach,
                session_changed_on_attach,
                attach_meta.attach_sent_subs,
                attach_meta.subs_rev,
            );
            st.sub_tracker.reset_link_sent();
            let gen = st.gen;
            let attached_url = st.active_url.clone();
            let media_capable = lnk.media.is_some();
            Self::transition_locked(&mut st, ClientState::Attached);
            Self::push_transition_locked(
                &mut st,
                TransitionEvent::Attached {
                    link_id: lnk.id,
                    info: AttachedInfo {
                        session_id: att.session_id,
                        self_participant_id: att.self_participant_id,
                        epoch: att.epoch,
                        started_at_unix: att.started_at_unix,
                        e2ee_enabled: att.e2ee_enabled,
                        generation: gen,
                        url: attached_url,
                        transport: lnk.transport,
                        media_capable,
                        session_update: session_update.clone(),
                    },
                },
            );
            if let Some(dir) = session_update {
                Self::push_transition_locked(
                    &mut st,
                    TransitionEvent::SessionUpdate {
                        link_id: lnk.id,
                        dir,
                    },
                );
            }

            let mut needs_resync_after_stage = staged_invalid;
            if !needs_resync_after_stage {
                for cs in staged {
                    let (outcome, snap, delta, epoch_changed, new_epoch) = {
                        let mut store = write_rw(&self.store);
                        let (r, d) = store.apply_with_delta(cs, want_deltas);
                        let s = (r.committed && want_snaps).then(|| store.snapshot());
                        (r.outcome, s, d, r.epoch_changed, store.epoch())
                    };
                    if outcome == ApplyOutcome::Committed {
                        self.remap_subs_locked(&mut st, epoch_changed, new_epoch);
                    }
                    if outcome == ApplyOutcome::ResyncNeeded {
                        needs_resync_after_stage = true;
                        break;
                    }
                    if let Some(delta) = delta {
                        Self::push_transition_locked(
                            &mut st,
                            TransitionEvent::StateDelta {
                                link_id: lnk.id,
                                session_gen,
                                delta,
                            },
                        );
                    }
                    if let Some(snap) = snap {
                        Self::push_transition_locked(
                            &mut st,
                            TransitionEvent::StateChanged {
                                link_id: lnk.id,
                                session_gen,
                                snap,
                            },
                        );
                    }
                }
            }

            // Defer media sink attachment and read_loop start until initial
            // Attached/SessionUpdate/staged events drain in strict FIFO order.
            Self::push_transition_locked(
                &mut st,
                TransitionEvent::StartLink {
                    lnk: Arc::clone(&lnk),
                    reader,
                    gen,
                    needs_resync_after_stage,
                },
            );
            (ret_old, retire_code, prev_drain)
        };
        if let Some(pd) = prev_drain {
            self.retire_link_bg(pd, CloseCode::Replaced);
        }
        self.drain_transitions();

        if !self.is_current(lnk.id) {
            if let Some(retired) = ret_old {
                self.retire_link_bg(retired, retire_code);
            }
            return if self.state() == ClientState::Closed {
                InstallOutcome::Rejected
            } else {
                InstallOutcome::Superseded
            };
        }
        InstallOutcome::Installed(ret_old.map(|l| (l, retire_code)))
    }

    /// Reconcile subscription intents against `self.store` while holding `self.mu`
    /// (strict lock order `mu -> store`).
    fn remap_subs_locked(
        &self,
        st: &mut MutableState,
        epoch_changed: bool,
        new_epoch: u32,
    ) -> bool {
        let store = read_rw(&self.store);
        st.sub_tracker
            .remap_on_commit(&store, epoch_changed, new_epoch)
    }

    async fn reconcile_desired(
        self: &Arc<Self>,
        lnk: &Arc<ClientLink>,
        attach_meta: AttachMeta,
    ) -> Result<(), SignalError> {
        let mut tx = lnk.tx.lock().await;
        let (need_pub, tracks, need_sub, subs) = {
            let st = lock_mu(&self.mu);
            if st.state == ClientState::Closed || st.lnk.as_ref().is_none_or(|l| l.id != lnk.id) {
                return Ok(());
            }
            let store = read_rw(&self.store);
            let need_sub = st.sub_tracker.should_send_after_attach(
                &store,
                attach_meta.attach_sent_subs,
                attach_meta.subs_rev,
            );
            (
                st.tracks_rev > attach_meta.tracks_rev,
                Arc::clone(&st.tracks),
                need_sub,
                need_sub.then(|| st.sub_tracker.wire_subs().to_vec()),
            )
        };
        let mut cancel_guard = WriteCancelGuard {
            inner: Arc::clone(self),
            link_id: lnk.id,
            armed: false,
        };
        if need_pub {
            SfuRequest::encode_publish_frame_into(&tracks, tx.prepare_buf())?;
            cancel_guard.armed = true;
            let res = tx.flush_buf().await;
            cancel_guard.armed = false;
            res?;
        }
        if let Some(subs) = subs {
            let _ = need_sub;
            SfuRequest::encode_subscribe_frame_into(&subs, tx.prepare_buf())?;
            cancel_guard.armed = true;
            let res = tx.flush_buf().await;
            cancel_guard.armed = false;
            res?;
            let mut st = lock_mu(&self.mu);
            if st.lnk.as_ref().is_some_and(|l| l.id == lnk.id) {
                st.sub_tracker.note_subscribe_sent(&subs);
            }
        }
        Ok(())
    }

    async fn resend_subscribe(&self, lnk: &ClientLink) -> Result<(), SignalError> {
        let mut tx = lnk.tx.lock().await;
        let subs = {
            let st = lock_mu(&self.mu);
            if st.state == ClientState::Closed || st.lnk.as_ref().is_none_or(|l| l.id != lnk.id) {
                return Ok(());
            }
            let store = read_rw(&self.store);
            if !st.sub_tracker.should_send_followup_subscribe(&store) {
                return Ok(());
            }
            st.sub_tracker.wire_subs().to_vec()
        };
        SfuRequest::encode_subscribe_frame_into(&subs, tx.prepare_buf())?;
        tx.flush_buf().await?;
        let mut st = lock_mu(&self.mu);
        if st.lnk.as_ref().is_some_and(|l| l.id == lnk.id) {
            st.sub_tracker.note_subscribe_sent(&subs);
        }
        Ok(())
    }

    async fn drain_retired(
        &self,
        reader: &mut Box<dyn ReliableReader>,
        rx_buf: &mut Vec<u8>,
        shutdown: &mut watch::Receiver<bool>,
    ) {
        let deadline = tokio::time::Instant::now() + GRACEFUL_DRAIN;
        while !*shutdown.borrow() {
            trim_rx_buf(rx_buf);
            let res = tokio::select! {
                r = tokio::time::timeout_at(deadline, reader.read_frame(rx_buf)) => r,
                _ = shutdown.changed() => break,
            };
            match res {
                Ok(Ok(())) => {}
                _ => break,
            }
        }
    }

    /// Handle the loss of `lnk` from its own read loop, which must return right after.
    async fn close_from_reader(self: &Arc<Self>, lnk: &ClientLink, code: CloseCode, resync: bool) {
        let outcome = self.handle_link_close_event(lnk.id, code, resync);
        let _ = lnk.read_done_tx.send(true);
        if let LinkCloseOutcome::Reconnect {
            old,
            target,
            hc,
            ht,
        } = outcome
        {
            self.finish_reconnect_after_close(old, target, hc, ht, code)
                .await;
        }
    }

    /// Queue `ev` for the listener unless `link_id` has been superseded.
    fn queue_if_current(&self, link_id: u64, ev: TransitionEvent) -> bool {
        let mut st = lock_mu(&self.mu);
        let current =
            st.state != ClientState::Closed && st.lnk.as_ref().is_some_and(|l| l.id == link_id);
        if current {
            Self::push_transition_locked(&mut st, ev);
        }
        current
    }

    async fn read_loop(self: Arc<Self>, lnk: Arc<ClientLink>, mut reader: Box<dyn ReliableReader>) {
        let mut rx_buf = Vec::with_capacity(INITIAL_RX_CAP);
        let mut assembler =
            WireFragmentAssembler::new(MAX_UNI_STREAM_MESSAGE_BYTES, FRAME_SERVER_EVENT);
        let mut shutdown = self.shutdown_rx.clone();
        let mut retired = lnk.retired_rx.clone();
        loop {
            if *retired.borrow() || (!self.is_current(lnk.id) && !self.is_draining_link(lnk.id)) {
                self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                    .await;
                break;
            }
            trim_rx_buf(&mut rx_buf);
            let res = tokio::select! {
                r = reader.read_frame(&mut rx_buf) => r,
                _ = retired.changed() => {
                    self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown).await;
                    break;
                }
                _ = shutdown.changed() => break,
            };
            if res.is_ok() && self.is_current(lnk.id) {
                self.rx_seen.store(true, Ordering::Relaxed);
            }
            if res.is_err() {
                {
                    self.close_from_reader(&lnk, CloseCode::Unavailable, false)
                        .await;
                    return;
                }
            }
            if !self.is_current(lnk.id) {
                if self.is_draining_link(lnk.id) {
                    continue;
                }
                self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                    .await;
                break;
            }
            if rx_buf.first() == Some(&FRAME_FRAGMENT) {
                let is_quic = matches!(lnk.media, Some(MediaTransport::Quic(_)));
                let frag_res = if is_quic {
                    Err(SignalError::Invalid("fragment frame not allowed on quic"))
                } else {
                    assembler.push(&rx_buf[1..])
                };
                let ev = match frag_res {
                    Ok(None) => continue,
                    Ok(Some(full)) => {
                        if full.first() != Some(&FRAME_SERVER_EVENT) {
                            Err(())
                        } else {
                            match SfuEvent::decode(&full) {
                                Ok(Some(SfuEvent::CustomEvent(ev))) => Ok(ev),
                                _ => Err(()),
                            }
                        }
                    }
                    Err(_) => Err(()),
                };
                let Ok(ev) = ev else {
                    {
                        self.close_from_reader(&lnk, CloseCode::Unavailable, true)
                            .await;
                        return;
                    }
                };
                let queued = TransitionEvent::CustomEvent {
                    link_id: lnk.id,
                    ev,
                };
                let still_current = self.queue_if_current(lnk.id, queued);
                if !still_current {
                    self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                        .await;
                    break;
                }
                self.drain_transitions();
                continue;
            }
            let ev = match SfuEvent::decode(&rx_buf) {
                Ok(Some(SfuEvent::CustomEvent(ev)))
                    if ev.data.len() > MAX_CUSTOM_EVENT_SINGLE_DATA =>
                {
                    self.close_from_reader(&lnk, CloseCode::Unavailable, true)
                        .await;
                    return;
                }
                Ok(Some(ev)) => ev,
                Ok(None) => continue,
                Err(_) => {
                    self.close_from_reader(&lnk, CloseCode::Unavailable, true)
                        .await;
                    return;
                }
            };
            if !self.is_current(lnk.id) {
                self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                    .await;
                break;
            }
            match ev {
                SfuEvent::CallState(cs) => {
                    let want_snaps = self.listener.wants_state_snapshots();
                    let want_deltas = self.listener.wants_state_deltas();
                    // Serialize active link check and store mutation (lock order: mu -> store)
                    // so a paused superseded reader can never roll back the new epoch.
                    let step = {
                        let mut st = lock_mu(&self.mu);
                        if st.state == ClientState::Closed
                            || st.lnk.as_ref().is_none_or(|l| l.id != lnk.id)
                        {
                            None
                        } else {
                            let (outcome, snap, delta, epoch_changed, new_epoch) = {
                                let mut store = write_rw(&self.store);
                                let (r, d) = store.apply_with_delta(cs, want_deltas);
                                let s = (r.committed && want_snaps).then(|| store.snapshot());
                                (r.outcome, s, d, r.epoch_changed, store.epoch())
                            };
                            let remapped = if outcome == ApplyOutcome::Committed {
                                if self.remap_subs_locked(&mut st, epoch_changed, new_epoch) {
                                    let store = read_rw(&self.store);
                                    st.sub_tracker.should_send_followup_subscribe(&store)
                                } else {
                                    false
                                }
                            } else {
                                false
                            };
                            let need_drain = delta.is_some() || snap.is_some();
                            let session_gen = st.session_gen;
                            if let Some(d) = delta {
                                Self::push_transition_locked(
                                    &mut st,
                                    TransitionEvent::StateDelta {
                                        link_id: lnk.id,
                                        session_gen,
                                        delta: d,
                                    },
                                );
                            }
                            if let Some(s) = snap {
                                Self::push_transition_locked(
                                    &mut st,
                                    TransitionEvent::StateChanged {
                                        link_id: lnk.id,
                                        session_gen,
                                        snap: s,
                                    },
                                );
                            }
                            Some((outcome, need_drain, remapped))
                        }
                    };
                    let Some((outcome, need_drain, remapped)) = step else {
                        if self.is_draining_link(lnk.id) {
                            continue;
                        }
                        self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                            .await;
                        break;
                    };
                    match outcome {
                        ApplyOutcome::ResyncNeeded => {
                            self.close_from_reader(&lnk, CloseCode::Unavailable, false)
                                .await;
                            return;
                        }
                        ApplyOutcome::Committed => {
                            if need_drain {
                                self.drain_transitions();
                            }
                            if remapped
                                && self.is_current(lnk.id)
                                && self.resend_subscribe(&lnk).await.is_err()
                            {
                                {
                                    self.close_from_reader(&lnk, CloseCode::Unavailable, false)
                                        .await;
                                    return;
                                }
                            }
                        }
                        ApplyOutcome::Incomplete => {}
                    }
                }
                SfuEvent::SessionUpdate(dir) => {
                    let still_current = {
                        let mut st = lock_mu(&self.mu);
                        if st.state == ClientState::Closed
                            || st.lnk.as_ref().is_none_or(|l| l.id != lnk.id)
                        {
                            false
                        } else {
                            if !dir.resume_token.is_empty() {
                                st.resume_token = dir.resume_token.clone();
                            }
                            if dir.inbound_tracks.is_some() {
                                write_rw(&self.store)
                                    .apply_inbound_tracks(0, dir.inbound_tracks.as_ref());
                            }
                            Self::push_transition_locked(
                                &mut st,
                                TransitionEvent::SessionUpdate {
                                    link_id: lnk.id,
                                    dir,
                                },
                            );
                            true
                        }
                    };
                    if !still_current {
                        self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                            .await;
                        break;
                    }
                    self.drain_transitions();
                }
                SfuEvent::CustomEvent(ev) => {
                    if ev.data.len() > MAX_CUSTOM_EVENT_SINGLE_DATA
                        || !validate_custom_event(&ev.name, &ev.data, true)
                    {
                        continue;
                    }
                    let queued = TransitionEvent::CustomEvent {
                        link_id: lnk.id,
                        ev,
                    };
                    let still_current = self.queue_if_current(lnk.id, queued);
                    if !still_current {
                        self.drain_retired(&mut reader, &mut rx_buf, &mut shutdown)
                            .await;
                        break;
                    }
                    self.drain_transitions();
                }
                SfuEvent::Migrate(mig) => {
                    self.start_migrate(Some(&lnk), mig, true);
                }
                SfuEvent::Close(c) => {
                    self.close_from_reader(&lnk, c.code, false).await;
                    return;
                }
                SfuEvent::Attached(_) => {}
            }
        }
        let _ = lnk.read_done_tx.send(true);
    }
}

struct ClientMediaBridge {
    inner: Weak<ClientInner>,
    link_id: u64,
}

impl ClientMediaBridge {
    fn current_sink(&self, allow_draining: bool) -> Option<Arc<dyn MediaSink>> {
        let inner = self.inner.upgrade()?;
        let mut retire_id: Option<u64> = None;
        let sink = {
            let mut st = lock_mu(&inner.mu);
            if st.state == ClientState::Closed {
                return None;
            }
            let is_primary = st.lnk.as_ref().is_some_and(|l| l.id == self.link_id);
            let is_draining = allow_draining
                && st
                    .draining
                    .as_ref()
                    .is_some_and(|d| d.lnk.id == self.link_id);
            if !is_primary && !is_draining {
                return None;
            }
            if is_primary {
                inner.rx_seen.store(true, Ordering::Relaxed);
            }
            if is_primary && allow_draining {
                if let Some(d) = st.draining.as_mut() {
                    d.new_rtp_seen = d.new_rtp_seen.saturating_add(1);
                    if d.new_rtp_seen >= 3 && d.started_at.elapsed() >= Duration::from_millis(40) {
                        retire_id = Some(d.lnk.id);
                    }
                }
            }
            st.media_sink.clone()
        };
        if let Some(id) = retire_id {
            inner.retire_draining_if_current(id);
        }
        sink
    }
}

impl MediaSink for ClientMediaBridge {
    fn on_rtp(&self, pkt: &[u8]) {
        if let Some(s) = self.current_sink(true) {
            s.on_rtp(pkt);
        }
    }

    fn on_rtcp(&self, pkt: &[u8]) {
        if let Some(s) = self.current_sink(false) {
            s.on_rtcp(pkt);
        }
    }

    fn on_rtp_with_gen(&self, generation: u32, pkt: &[u8]) {
        if let Some(s) = self.current_sink(true) {
            s.on_rtp_with_gen(generation, pkt);
        }
    }

    fn on_rtcp_with_gen(&self, generation: u32, pkt: &[u8]) {
        if let Some(s) = self.current_sink(false) {
            s.on_rtcp_with_gen(generation, pkt);
        }
    }

    fn on_generation_changed(&self, generation: u32) {
        if let Some(s) = self.current_sink(false) {
            s.on_generation_changed(generation);
        }
    }

    fn on_stats(
        &self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) {
        if let Some(s) = self.current_sink(false) {
            s.on_stats(seq, is_final, tracks, health);
        }
    }

    fn on_ephemeral(&self, frame: &[u8]) {
        if let Some(inner) = self.inner.upgrade() {
            if let Ok(ev) = decode_custom_event(frame, false) {
                let queued = {
                    let mut st = lock_mu(&inner.mu);
                    if !st.closed_queued
                        && st.state != ClientState::Closed
                        && st.lnk.as_ref().is_some_and(|l| l.id == self.link_id)
                    {
                        inner.rx_seen.store(true, Ordering::Relaxed);
                        ClientInner::push_transition_locked(
                            &mut st,
                            TransitionEvent::CustomEvent {
                                link_id: self.link_id,
                                ev,
                            },
                        );
                        true
                    } else {
                        false
                    }
                };
                if queued {
                    inner.drain_transitions();
                }
            }
        }
    }

    fn on_uni_frame(&self, frame: &[u8]) {
        if let Some(inner) = self.inner.upgrade() {
            if let Some((&FRAME_SERVER_EVENT, body)) = frame.split_first() {
                if let Ok(ev) = decode_custom_event(body, true) {
                    let queued = {
                        let mut st = lock_mu(&inner.mu);
                        if !st.closed_queued
                            && st.state != ClientState::Closed
                            && st.lnk.as_ref().is_some_and(|l| l.id == self.link_id)
                        {
                            inner.rx_seen.store(true, Ordering::Relaxed);
                            ClientInner::push_transition_locked(
                                &mut st,
                                TransitionEvent::CustomEvent {
                                    link_id: self.link_id,
                                    ev,
                                },
                            );
                            true
                        } else {
                            false
                        }
                    };
                    if queued {
                        inner.drain_transitions();
                    }
                }
            }
        }
    }
}

fn trim_rx_buf(b: &mut Vec<u8>) {
    if b.capacity() > MAX_RETAINED_RX {
        *b = Vec::with_capacity(INITIAL_RX_CAP);
    } else {
        b.clear();
    }
}

/// Signal v2 client handle.
#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
    _owner: Arc<ClientOwnerGuard>,
}

impl Client {
    /// Create a new client in [`ClientState::Idle`]. Call [`Self::join`] to connect.
    pub fn new(mut cfg: ClientConfig) -> Self {
        if cfg.reconnect_backoff.is_zero() {
            cfg.reconnect_backoff = Duration::from_millis(100);
        }
        if cfg.max_backoff.is_zero() {
            cfg.max_backoff = Duration::from_secs(5);
        }
        if cfg.token_timeout.is_zero() {
            cfg.token_timeout = ATTACH_ATTEMPT_TIMEOUT;
        }
        let active_url = cfg.url.clone();
        let listener = cfg.listener.take().unwrap_or_else(|| Arc::new(NopListener));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let inner = Arc::new(ClientInner {
            cfg,
            listener,
            store: RwLock::new(CallStateStore::new()),
            mu: Mutex::new(MutableState {
                state: ClientState::Idle,
                gen: 0,
                active_gen: 0,
                session_gen: 0,
                next_link_id: 0,
                next_preconnect_id: 0,
                preconnect: None,
                active_url,
                resume_token: Vec::new(),
                lnk: None,
                early: Weak::new(),
                flaps: FlapGuard::default(),
                draining: None,
                media_sink: None,
                tracks: Arc::from([]),
                tracks_rev: 0,
                sub_tracker: SubscriptionTracker::new(),
                rt_handle: None,
                read_task: None,
                handover_id: 0,
                handover_source_lost: false,
                handover_source_lost_code: CloseCode::Unavailable,
                handover_cancel: None,
                handover_task: None,
                retire_tasks: Vec::new(),
                transition_queue: VecDeque::new(),
                transition_custom_bytes: 0,
                transition_draining: false,
                closed_queued: false,
            }),
            closed_once: AtomicBool::new(false),
            shutdown_tx,
            shutdown_rx,
            net: Mutex::new(NetworkMonitor::new()),
            net_tx: watch::channel(NetSignal::default()).0,
            rx_seen: AtomicBool::new(false),
            started: tokio::time::Instant::now(),
        });
        let owner = Arc::new(ClientOwnerGuard {
            inner: Arc::clone(&inner),
        });
        Self {
            inner,
            _owner: owner,
        }
    }

    pub fn state(&self) -> ClientState {
        self.inner.state()
    }

    pub fn snapshot(&self) -> CallSnapshot {
        read_rw(&self.inner.store).snapshot()
    }

    pub fn resolve_ssrc(&self, ssrc: u32) -> Option<TrackRoute> {
        if let Some(r) = read_rw(&self.inner.store).resolve_ssrc(ssrc) {
            return Some(r);
        }
        let st = lock_mu(&self.inner.mu);
        st.draining.as_ref()?.routes.resolve_ssrc(ssrc)
    }

    /// Zero-allocation hot-path resolution of `(ssrc, payload_type)` to full media
    /// classification (participant, track, receiver slot, codec, RTX/RED).
    pub fn resolve_ssrc_media(&self, ssrc: u32, payload_type: u8) -> Option<ResolvedMediaRoute> {
        if let Some(r) = read_rw(&self.inner.store).resolve_ssrc_media(ssrc, payload_type) {
            return Some(r);
        }
        let st = lock_mu(&self.inner.mu);
        st.draining
            .as_ref()?
            .routes
            .resolve_ssrc_media(ssrc, payload_type)
    }

    /// Returns `true` while a previous media-capable link is draining during hitless overlap.
    pub fn is_draining(&self) -> bool {
        lock_mu(&self.inner.mu).draining.is_some()
    }

    /// Generation-aware lookup of a publisher's durable `session_id` with draining fallback.
    pub fn publisher_session_for(&self, participant_id: u32, generation: u32) -> Option<String> {
        let active_gen = self.generation();
        if generation != 0 && active_gen != 0 && generation < active_gen {
            {
                let st = lock_mu(&self.inner.mu);
                if let Some(s) = st
                    .draining
                    .as_ref()
                    .and_then(|d| d.routes.publisher_session(participant_id))
                {
                    return Some(String::from(s));
                }
            }
            return read_rw(&self.inner.store)
                .participant(participant_id)
                .filter(|p| !p.session_id.is_empty())
                .map(|p| p.session_id.clone());
        }
        if let Some(s) = read_rw(&self.inner.store)
            .participant(participant_id)
            .filter(|p| !p.session_id.is_empty())
            .map(|p| p.session_id.clone())
        {
            return Some(s);
        }
        let st = lock_mu(&self.inner.mu);
        st.draining
            .as_ref()
            .and_then(|d| d.routes.publisher_session(participant_id))
            .map(String::from)
    }

    /// Returns `true` when the active link supports media flows (`RTP`, `RTCP`, `QST1`)
    /// over QUIC datagrams or TCP/WSS tunneling.
    pub fn media_capable(&self) -> bool {
        lock_mu(&self.inner.mu)
            .lnk
            .as_ref()
            .is_some_and(|l| l.media.is_some())
    }

    /// Committed attachment generation of the active link (0 before attach).
    pub fn generation(&self) -> u32 {
        lock_mu(&self.inner.mu).active_gen
    }

    /// Maximum media payload/datagram size permitted by the active link, or by a dial that
    /// may already carry RTP before `Attached`.
    pub fn max_datagram_size(&self) -> Option<usize> {
        lock_mu(&self.inner.mu)
            .rtp_media()
            .and_then(|m| m.max_datagram_size())
    }

    /// Smoothed RTT of the active QUIC link, or `None` on TCP/WSS fallback.
    pub fn rtt(&self) -> Option<Duration> {
        self.current_media().and_then(|m| m.rtt())
    }

    pub fn inbound_track(&self, receiver_id: u32) -> Option<InboundTrack> {
        read_rw(&self.inner.store).inbound_track(receiver_id)
    }

    pub fn inbound_tracks(&self) -> Vec<InboundTrack> {
        read_rw(&self.inner.store).inbound_tracks()
    }

    /// Install or replace the single consumer for inbound Flows 0..2 (`RTP`, `RTCP`, `QST1`).
    /// Notifies `on_generation_changed` with the active committed generation before
    /// exposing the sink, and drops the previous sink outside the client lock.
    pub fn set_media_sink(&self, sink: Option<Arc<dyn MediaSink>>) {
        let mut notified_gen = 0;
        let prev = loop {
            let mut st = lock_mu(&self.inner.mu);
            let active_gen = st.active_gen;
            if sink.is_none() || active_gen == 0 || active_gen == notified_gen {
                break core::mem::replace(&mut st.media_sink, sink);
            }
            drop(st);
            if let Some(s) = &sink {
                s.on_generation_changed(active_gen);
            }
            notified_gen = active_gen;
        };
        drop(prev);
    }

    fn current_media(&self) -> Option<MediaTransport> {
        lock_mu(&self.inner.mu)
            .lnk
            .as_ref()
            .and_then(|l| l.media.clone())
    }

    /// Returns `true` when the server knows the published tracks on the current link: it is
    /// attached, or its `Attach` declared them and `Attached` is still on its way.
    pub fn can_send_rtp(&self) -> bool {
        let st = lock_mu(&self.inner.mu);
        st.state != ClientState::Closed && st.rtp_media().is_some()
    }

    fn send_rtp_pair(&self) -> (Option<MediaTransport>, Option<MediaTransport>) {
        let mut st = lock_mu(&self.inner.mu);
        let primary = st.rtp_media();
        let draining = st.draining.as_mut().and_then(|d| {
            if d.bicast_left > 0 {
                d.bicast_left -= 1;
                d.lnk.media.clone()
            } else {
                None
            }
        });
        (primary, draining)
    }

    pub fn send_rtp(&self, pkt: &[u8]) -> bool {
        let (primary, draining) = self.send_rtp_pair();
        let mut ok = primary.is_some_and(|m| m.send_rtp(pkt));
        if let Some(d) = draining {
            ok |= d.send_rtp(pkt);
        }
        ok
    }

    pub fn send_rtcp(&self, pkt: &[u8]) -> bool {
        self.current_media().is_some_and(|m| m.send_rtcp(pkt))
    }

    /// Zero-allocation send for an RTP packet with leading `FLOW_RTP` byte reserved.
    pub fn send_rtp_bytes(&self, pkt_with_flow0: Bytes) -> bool {
        let (primary, draining) = self.send_rtp_pair();
        // Cloning a `Vec`-backed `Bytes` allocates, so only do it when there are two links.
        let Some(d) = draining else {
            return primary.is_some_and(|m| m.send_rtp_bytes(pkt_with_flow0));
        };
        let ok = primary.is_some_and(|m| m.send_rtp_bytes(pkt_with_flow0.clone()));
        d.send_rtp_bytes(pkt_with_flow0) || ok
    }

    /// Zero-allocation send for an RTCP packet with leading `FLOW_RTCP` byte reserved.
    pub fn send_rtcp_bytes(&self, pkt_with_flow1: Bytes) -> bool {
        self.current_media()
            .is_some_and(|m| m.send_rtcp_bytes(pkt_with_flow1))
    }

    pub fn send_stats(
        &self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) -> Result<(), SignalError> {
        let Some(media) = self.current_media() else {
            return Err(SignalError::Unavailable("not media-capable".into()));
        };
        media.send_stats(seq, is_final, tracks, health)
    }

    /// Send a reliable `CustomEvent` (`<= 4 KiB` on Stream 0; `> 4 KiB..=256 KiB` on a
    /// lower-priority QUIC uni-stream or `0x30` 4 KiB wire fragments on TCP/WSS).
    pub async fn send_event(&self, name: &str, data: &[u8]) -> Result<(), SignalError> {
        if !validate_custom_event(name, data, true) {
            return Err(SignalError::Invalid("invalid custom event"));
        }
        let lnk = {
            let st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return Err(SignalError::ClientClosed);
            }
            st.lnk.clone()
        }
        .ok_or_else(|| SignalError::Unavailable("not attached".into()))?;
        let mut raw = Vec::with_capacity(2 + name.len() + data.len());
        encode_custom_event_into(FRAME_CLIENT_EVENT, name, data, &mut raw)?;
        if data.len() > MAX_CUSTOM_EVENT_SINGLE_DATA {
            if let Some(MediaTransport::Quic(q)) = &lnk.media {
                let res = q.send_uni_frame(&raw).await;
                if let Err(e) = res {
                    if q.is_closed() {
                        self.inner
                            .handle_link_failure_bg(lnk.id, CloseCode::Unavailable);
                    }
                    return Err(e);
                }
                return Ok(());
            }
        }
        let mut cancel_guard = WriteCancelGuard {
            inner: Arc::clone(&self.inner),
            link_id: lnk.id,
            armed: false,
        };
        let write_res = {
            let mut tx = lnk.tx.lock().await;
            {
                let st = lock_mu(&self.inner.mu);
                if st.state == ClientState::Closed {
                    return Err(SignalError::ClientClosed);
                }
                if st.lnk.as_ref().is_none_or(|x| x.id != lnk.id) {
                    return Err(SignalError::Unavailable("not attached".into()));
                }
            }
            if data.len() <= MAX_CUSTOM_EVENT_SINGLE_DATA {
                let buf = tx.prepare_buf();
                buf.extend_from_slice(&raw);
                cancel_guard.armed = true;
                let res = tx.flush_buf().await;
                if res.is_ok() {
                    cancel_guard.armed = false;
                }
                res
            } else {
                let mut msg_id = lnk
                    .custom_msg_id
                    .fetch_add(1, Ordering::Relaxed)
                    .wrapping_add(1);
                if msg_id == 0 {
                    msg_id = lnk
                        .custom_msg_id
                        .fetch_add(1, Ordering::Relaxed)
                        .wrapping_add(1);
                }
                let total = raw.chunks(MAX_TUNNEL_FRAGMENT_PAYLOAD).len();
                let mut out = Ok(());
                for (i, slice) in raw.chunks(MAX_TUNNEL_FRAGMENT_PAYLOAD).enumerate() {
                    encode_fragment_into(msg_id, i as u8, i + 1 < total, slice, tx.prepare_buf());
                    cancel_guard.armed = true;
                    if let Err(e) = tx.flush_buf().await {
                        out = Err(e);
                        break;
                    }
                    cancel_guard.armed = false;
                }
                out
            }
        };
        if let Err(e) = write_res {
            cancel_guard.armed = false;
            self.inner
                .handle_link_failure_bg(lnk.id, CloseCode::Unavailable);
            return Err(e);
        }
        Ok(())
    }

    /// Send an unreliable `CustomEvent` on `FLOW_EPHEMERAL` as raw `[u8 name_len][name][data]`.
    pub fn send_unreliable_event(&self, name: &str, data: &[u8]) -> Result<bool, SignalError> {
        if !validate_custom_event(name, data, false) {
            return Err(SignalError::Invalid("invalid custom event"));
        }
        let media = {
            let st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return Err(SignalError::ClientClosed);
            }
            st.lnk.as_ref().and_then(|l| l.media.clone())
        }
        .ok_or_else(|| SignalError::Unavailable("not media-capable".into()))?;
        let mut buf = Vec::with_capacity(1 + name.len() + data.len());
        encode_custom_event_payload_into(name, data, false, &mut buf)?;
        Ok(media.send_ephemeral(&buf))
    }

    /// The network under the connection changed, or may have. Attached: make-before-break
    /// handover on the current `active_url` (instant Wi-Fi <-> 5G roaming). Otherwise anything
    /// in flight is redialed and a pending backoff is cut short; the target and deadline of a
    /// server `Migrate` are kept. Safe to call from native threads outside Tokio.
    pub fn network_changed(&self) {
        self.inner.on_network_changed();
    }

    /// Report the OS's current default network. Call on every OS path callback, in any state;
    /// repeats are free. See [`NetworkMonitor::update`] for the arguments. Reconnects pause
    /// while offline. Safe to call from native threads outside Tokio.
    pub fn network_path(&self, online: bool, network: &str, addresses: Option<&str>) {
        let change = {
            let mut net = lock_mu(&self.inner.net);
            let change = net.update(online, network, addresses);
            let offline = net.is_offline();
            let bump = change == PathChange::Changed;
            self.inner.net_tx.send_if_modified(|s| {
                let modified = s.offline != offline || bump;
                s.offline = offline;
                if bump {
                    s.changes += 1;
                }
                modified
            });
            change
        };
        match change {
            PathChange::Unchanged => {}
            PathChange::Offline => {
                self.inner.clear_preconnect();
                self.inner.watch_offline_link();
            }
            PathChange::Changed => self.inner.on_network_changed_inner(false),
        }
    }

    /// Warm the transport connection while [`ClientState::Idle`] so a subsequent
    /// [`Self::join`] sends `Attach` immediately without waiting for handshake RTT.
    pub async fn preconnect(&self) -> Result<(), SignalError> {
        let target = self.inner.cfg.url.clone();
        let (wait_rx, stale, rt_opt) = {
            let mut st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return Err(SignalError::ClientClosed);
            }
            if st.state != ClientState::Idle {
                return Ok(());
            }
            let rt = rt_handle_or_current(&st);
            st.rt_handle = rt.clone();
            match &st.preconnect {
                Some(PreconnectSlot::Dialing { url, done_rx, .. }) if url == &target => {
                    (Some(done_rx.clone()), None, rt)
                }
                Some(PreconnectSlot::Ready { url, ready, .. })
                    if url == &target && tokio::time::Instant::now() < ready.expires_at =>
                {
                    return Ok(());
                }
                _ => {
                    let stale = st.preconnect.take();
                    let Some(rt_handle) = rt.clone() else {
                        drop(st);
                        if let Some(slot) = stale {
                            ClientInner::close_preconnect_slot(slot, None);
                        }
                        return Err(SignalError::Unavailable("no tokio runtime".into()));
                    };
                    let (done_tx, done_rx) = watch::channel(None);
                    let inner = Arc::clone(&self.inner);
                    let url_clone = target.clone();
                    let done_tx_task = done_tx.clone();
                    st.next_preconnect_id = st.next_preconnect_id.wrapping_add(1).max(1);
                    let my_id = st.next_preconnect_id;
                    let task = rt_handle.spawn(async move {
                        let mut dial_guard = PreconnectDialGuard {
                            inner: Arc::clone(&inner),
                            id: my_id,
                            done_tx: done_tx_task.clone(),
                            armed: true,
                        };
                        let deadline = tokio::time::Instant::now() + ATTACH_ATTEMPT_TIMEOUT;
                        let res = inner
                            .cfg
                            .connector
                            .connect_with_deadline(&url_clone, deadline)
                            .await;
                        match res {
                            Ok((raw_link, media)) => {
                                let ttl_inner = Arc::clone(&inner);
                                let expires_at =
                                    tokio::time::Instant::now() + crate::policy::PRECONNECT_TTL;
                                let ttl_task = tokio::spawn(async move {
                                    tokio::time::sleep_until(expires_at).await;
                                    let (expired, rt) = {
                                        let mut st = lock_mu(&ttl_inner.mu);
                                        match &st.preconnect {
                                            Some(PreconnectSlot::Ready { id, .. })
                                                if *id == my_id =>
                                            {
                                                (st.preconnect.take(), rt_handle_or_current(&st))
                                            }
                                            _ => (None, None),
                                        }
                                    };
                                    if let Some(slot) = expired {
                                        ClientInner::close_preconnect_slot(slot, rt);
                                    }
                                });
                                let mut stale_pair = None;
                                {
                                    let mut st = lock_mu(&inner.mu);
                                    let ours = matches!(
                                        st.state,
                                        ClientState::Idle | ClientState::Connecting
                                    ) && matches!(
                                        &st.preconnect,
                                        Some(PreconnectSlot::Dialing { id, .. }) if *id == my_id
                                    );
                                    if ours {
                                        st.preconnect = Some(PreconnectSlot::Ready {
                                            id: my_id,
                                            url: url_clone,
                                            ready: PreconnectReady {
                                                raw_link,
                                                media,
                                                expires_at,
                                                ttl_task,
                                            },
                                        });
                                    } else {
                                        ttl_task.abort();
                                        stale_pair = Some((raw_link, media));
                                    }
                                }
                                dial_guard.armed = false;
                                if let Some((raw, m)) = stale_pair {
                                    close_raw_pair(raw, m).await;
                                    let _ = done_tx_task.send(Some(false));
                                } else {
                                    let _ = done_tx_task.send(Some(true));
                                }
                            }
                            Err(_) => {
                                dial_guard.armed = false;
                                {
                                    let mut st = lock_mu(&inner.mu);
                                    if matches!(
                                        &st.preconnect,
                                        Some(PreconnectSlot::Dialing { id, .. }) if *id == my_id
                                    ) {
                                        st.preconnect = None;
                                    }
                                }
                                let _ = done_tx_task.send(Some(false));
                            }
                        }
                    });
                    st.preconnect = Some(PreconnectSlot::Dialing {
                        id: my_id,
                        url: target,
                        done_tx,
                        done_rx: done_rx.clone(),
                        task,
                    });
                    (Some(done_rx), stale, rt)
                }
            }
        };
        if let Some(slot) = stale {
            ClientInner::close_preconnect_slot(slot, rt_opt);
        }
        let Some(mut rx) = wait_rx else {
            return Ok(());
        };
        let res = wait_preconnect_done(
            &mut rx,
            tokio::time::Instant::now() + ATTACH_ATTEMPT_TIMEOUT,
        )
        .await;
        if matches!(res, Err(SignalError::Timeout)) {
            self.inner.clear_preconnect();
        }
        res
    }

    /// Perform the initial cold `Attach(Join)` and start the event loop.
    /// Explicitly requires [`ClientState::Idle`].
    pub async fn join(&self) -> Result<(), SignalError> {
        if self.inner.cfg.e2ee {
            return Err(SignalError::Closed(CloseCode::E2eeRequired));
        }
        {
            let mut st = lock_mu(&self.inner.mu);
            if st.state != ClientState::Idle {
                return Err(SignalError::Invalid("client not idle"));
            }
            st.rt_handle = tokio::runtime::Handle::try_current().ok();
            ClientInner::transition_locked(&mut st, ClientState::Connecting);
        }
        self.inner.drain_transitions();
        let mut guard = JoinGuard {
            inner: Arc::clone(&self.inner),
            armed: true,
        };
        let Some(tokens) = &self.inner.cfg.tokens else {
            guard.armed = false;
            self.inner.finish_close(CloseCode::Unauthorized);
            return Err(SignalError::Unauthorized);
        };
        let mut shutdown = self.inner.shutdown_rx.clone();
        let tok = tokio::select! {
            r = tokio::time::timeout(self.inner.cfg.token_timeout, tokens.token()) => {
                r.map_err(|_| SignalError::Timeout)
            }
            _ = shutdown.changed() => {
                guard.armed = false;
                return Err(SignalError::ClientClosed);
            }
        };
        let tok = match tok.and_then(|r| r) {
            Ok(t) => t,
            Err(e) => {
                guard.armed = false;
                if self.inner.state() == ClientState::Closed {
                    return Err(SignalError::ClientClosed);
                }
                let code = if matches!(e, SignalError::Timeout) {
                    CloseCode::Unavailable
                } else {
                    CloseCode::Unauthorized
                };
                self.inner.finish_close(code);
                return Err(e);
            }
        };
        let join_deadline = tokio::time::Instant::now() + ATTACH_ATTEMPT_TIMEOUT;
        let mut backoff = self.inner.cfg.reconnect_backoff;
        let mut jitter_seed = self.inner.cfg.jitter_seed.unwrap_or_else(|| {
            use std::hash::{BuildHasher, Hasher};
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write(self.inner.cfg.call_cid.as_bytes());
            h.finish() | 1
        });
        let max_retries = self.inner.cfg.max_retries;
        let mut attempt = 0usize;
        let mut net = self.inner.net_tx.subscribe();
        let (lnk, reader, att, staged, staged_overflow, attach_meta, attempt_gen) = loop {
            let dial = self.inner.dial_and_attach(
                &self.inner.cfg.url,
                true,
                tok.clone(),
                join_deadline,
                None,
            );
            let res = tokio::select! {
                r = unless_network_changes(&mut net, dial) => r,
                _ = shutdown.changed() => {
                    guard.armed = false;
                    return Err(SignalError::ClientClosed);
                }
            };
            let Some(res) = res else {
                backoff = self.inner.cfg.reconnect_backoff;
                continue;
            };
            match res {
                Ok(v) => break v,
                Err(e) => {
                    if self.inner.state() == ClientState::Closed {
                        guard.armed = false;
                        return Err(SignalError::ClientClosed);
                    }
                    let retryable = matches!(
                        &e,
                        SignalError::Closed(CloseCode::Drain | CloseCode::Unavailable)
                            | SignalError::Unavailable(_)
                            | SignalError::Transport(_)
                            | SignalError::Eof
                            | SignalError::Timeout
                            | SignalError::InvalidFrameLength(_)
                            | SignalError::InvalidVarint
                    );
                    let now = tokio::time::Instant::now();
                    let can_retry = retryable
                        && (max_retries == 0 || attempt < max_retries)
                        && now < join_deadline;
                    if !can_retry {
                        guard.armed = false;
                        let code = match &e {
                            SignalError::Closed(c) => *c,
                            _ => CloseCode::Unavailable,
                        };
                        self.inner.finish_close(code);
                        return Err(e);
                    }
                    let jittered = Duration::from_millis(jitter_backoff_ms(
                        backoff.as_millis() as u64,
                        &mut jitter_seed,
                    ));
                    let sleep_for = jittered.min(join_deadline.saturating_duration_since(now));
                    let seen = net.borrow_and_update().changes;
                    tokio::select! {
                        _ = tokio::time::sleep(sleep_for) => {}
                        _ = net.wait_for(|s| s.changes != seen) => {}
                        _ = shutdown.changed() => {
                            guard.armed = false;
                            return Err(SignalError::ClientClosed);
                        }
                    }
                    backoff = backoff.saturating_mul(2).min(self.inner.cfg.max_backoff);
                    attempt += 1;
                }
            }
        };
        guard.armed = false;
        let url = self.inner.cfg.url.clone();
        match self.inner.install_link(
            Arc::clone(&lnk),
            reader,
            att,
            staged,
            staged_overflow,
            &url,
            attempt_gen,
            attach_meta,
            None,
            None,
        ) {
            InstallOutcome::Installed(_) => {
                if let Err(e) = self.inner.reconcile_desired(&lnk, attach_meta).await {
                    self.inner
                        .handle_link_failure_bg(lnk.id, CloseCode::Unavailable);
                    return Err(e);
                }
            }
            InstallOutcome::Superseded => {
                // A reentrant handover/network_changed replaced this link and owns retiring it.
                return Ok(());
            }
            InstallOutcome::Rejected => {
                lnk.close_all_bounded(tokio::time::Instant::now() + GRACEFUL_DRAIN, &mut shutdown)
                    .await;
                return Err(SignalError::ClientClosed);
            }
        }
        Ok(())
    }

    /// Declaratively replace the client's desired uplink track set.
    /// Validates SFU structural and serialized-size limits before committing.
    pub async fn publish(&self, tracks: Vec<Track>) -> Result<(), SignalError> {
        validate_publish_tracks(
            &tracks,
            &self.inner.cfg.call_cid,
            &self.inner.cfg.unified_session_id,
            &self.inner.cfg.codecs,
        )?;
        let shared: Arc<[Track]> = Arc::from(tracks);
        let lnk = {
            let mut st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return Err(SignalError::ClientClosed);
            }
            st.tracks = shared;
            st.tracks_rev += 1;
            st.lnk.clone()
        };
        if let Some(l) = lnk {
            let mut cancel_guard = WriteCancelGuard {
                inner: Arc::clone(&self.inner),
                link_id: l.id,
                armed: false,
            };
            let write_res = {
                let mut tx = l.tx.lock().await;
                let latest = {
                    let st = lock_mu(&self.inner.mu);
                    if st.state == ClientState::Closed
                        || st.lnk.as_ref().is_none_or(|x| x.id != l.id)
                    {
                        return Ok(());
                    }
                    Arc::clone(&st.tracks)
                };
                SfuRequest::encode_publish_frame_into(&latest, tx.prepare_buf())?;
                cancel_guard.armed = true;
                let res = tx.flush_buf().await;
                if res.is_ok() {
                    cancel_guard.armed = false;
                }
                res
            };
            if let Err(e) = write_res {
                cancel_guard.armed = false;
                self.inner
                    .handle_link_failure_bg(l.id, CloseCode::Unavailable);
                return Err(e);
            }
        }
        Ok(())
    }

    /// Declaratively replace the desired video/screenshare subscription set.
    /// Validates SFU structural and serialized-size limits before committing,
    /// and captures stable `session_id` intent for cross-epoch remapping.
    pub async fn subscribe(
        &self,
        subscriptions: Vec<TrackSubscription>,
    ) -> Result<(), SignalError> {
        validate_subscriptions(&subscriptions)?;
        let (lnk, defer_send) = {
            // Lock order: self.mu -> self.store (revalidates epoch atomically).
            let mut st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return Err(SignalError::ClientClosed);
            }
            let defer = {
                let store = read_rw(&self.inner.store);
                st.sub_tracker.set_desired(subscriptions, &store)
            };
            (st.lnk.clone(), defer)
        };
        if defer_send {
            return Ok(());
        }
        if let Some(l) = lnk {
            let mut cancel_guard = WriteCancelGuard {
                inner: Arc::clone(&self.inner),
                link_id: l.id,
                armed: false,
            };
            let write_res = {
                let mut tx = l.tx.lock().await;
                let latest = {
                    let st = lock_mu(&self.inner.mu);
                    if st.state == ClientState::Closed
                        || st.sub_tracker.is_pending_remap()
                        || st.lnk.as_ref().is_none_or(|x| x.id != l.id)
                    {
                        return Ok(());
                    }
                    let cur_epoch = read_rw(&self.inner.store).epoch();
                    let sub_epoch = st.sub_tracker.subs_epoch();
                    if sub_epoch != 0 && cur_epoch != sub_epoch {
                        return Ok(());
                    }
                    st.sub_tracker.wire_subs().to_vec()
                };
                SfuRequest::encode_subscribe_frame_into(&latest, tx.prepare_buf())?;
                cancel_guard.armed = true;
                let res = tx.flush_buf().await;
                if res.is_ok() {
                    cancel_guard.armed = false;
                    let mut st = lock_mu(&self.inner.mu);
                    if st.lnk.as_ref().is_some_and(|x| x.id == l.id) {
                        st.sub_tracker.note_subscribe_sent(&latest);
                    }
                }
                res
            };
            if let Err(e) = write_res {
                cancel_guard.armed = false;
                self.inner
                    .handle_link_failure_bg(l.id, CloseCode::Unavailable);
                return Err(e);
            }
        }
        Ok(())
    }

    /// Optionally send a `QST1` `FINAL` stats report on Flow 2, send `Close(LEAVE)`,
    /// wait up to one shared 200ms absolute deadline for the peer to finish closing,
    /// abort unfinished tasks, and fire `on_closed` once. Cancellation-safe via [`LeaveGuard`].
    pub async fn leave(
        &self,
        final_stats: Option<(u64, &[TrackRxStats], AudioHealthStats)>,
    ) -> Result<(), SignalError> {
        let (prev, lnk, preconnect, rt, draining, handover_cancel, handover_task, sink) = {
            let mut st = lock_mu(&self.inner.mu);
            if st.state == ClientState::Closed {
                return Ok(());
            }
            let prev = st.state;
            st.state = ClientState::Closed;
            st.early = Weak::new();
            (
                prev,
                st.lnk.take(),
                st.preconnect.take(),
                rt_handle_or_current(&st),
                ClientInner::take_draining_locked(&mut st),
                st.handover_cancel.take(),
                st.handover_task.take(),
                st.media_sink.take(),
            )
        };
        drop(sink);
        if let Some(slot) = preconnect {
            ClientInner::close_preconnect_slot(slot, rt);
        }
        if let Some(dl) = draining {
            dl.retire_sync();
            dl.close_media_sync();
        }
        if let Some(tx) = handover_cancel {
            let _ = tx.send(true);
        }
        if let Some(t) = handover_task {
            t.abort();
        }
        let mut guard = LeaveGuard {
            inner: Arc::clone(&self.inner),
            prev,
            lnk: lnk.clone(),
            armed: true,
        };

        let drain_deadline = tokio::time::Instant::now() + GRACEFUL_DRAIN;
        if let Some(l) = lnk {
            l.retire_sync();
            if let (Some((seq, tracks, health)), Some(media)) = (final_stats, &l.media) {
                if matches!(media, MediaTransport::Tunnel(_)) {
                    if let Ok(frame) = crate::transport::encode_stats_frame(
                        seq,
                        true,
                        tracks,
                        health,
                        crate::MAX_TUNNEL_MEDIA_FRAME + 1,
                    ) {
                        let _ = tokio::time::timeout_at(drain_deadline, async {
                            let mut tx = l.tx.lock().await;
                            let _ = tx.writer.write_frame(&frame).await;
                        })
                        .await;
                    }
                } else {
                    let _ = media.send_stats(seq, true, tracks, health);
                }
            }
            let close_req = SfuRequest::Close(Close {
                code: CloseCode::Leave,
            });
            let _ =
                tokio::time::timeout_at(drain_deadline, self.inner.send_req(&l, &close_req)).await;
            let _ = tokio::time::timeout_at(drain_deadline, l.wait_read_done()).await;
            let _ = tokio::time::timeout_at(drain_deadline, l.close_all()).await;
            l.close_media_sync();
        }
        let _ = self.inner.shutdown_tx.send(true);
        let (read_task, retire_tasks) = {
            let mut st = lock_mu(&self.inner.mu);
            (st.read_task.take(), core::mem::take(&mut st.retire_tasks))
        };
        if let Some(mut t) = read_task {
            if tokio::time::timeout_at(drain_deadline, &mut t)
                .await
                .is_err()
            {
                t.abort();
            }
        }
        for mut t in retire_tasks {
            if tokio::time::timeout_at(drain_deadline, &mut t)
                .await
                .is_err()
            {
                t.abort();
            }
        }
        guard.armed = false;
        {
            let mut st = lock_mu(&self.inner.mu);
            ClientInner::push_closed_locked(&mut st, prev, CloseCode::Leave);
        }
        self.inner.drain_transitions();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::ReliableLink;
    use alloc::vec;

    #[test]
    fn set_media_sink_renotifies_when_active_gen_advances_mid_install() {
        struct NoopConnector;
        impl Connector for NoopConnector {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                Box::pin(async { Err(SignalError::Closed(CloseCode::Unspecified)) })
            }
        }

        struct BumpingSink {
            inner: Arc<ClientInner>,
            gens: Mutex<Vec<u32>>,
        }
        impl MediaSink for BumpingSink {
            fn on_generation_changed(&self, gen: u32) {
                let mut g = lock_mu(&self.gens);
                g.push(gen);
                if gen == 1 {
                    let mut st = lock_mu(&self.inner.mu);
                    st.active_gen = 2;
                }
            }
        }

        let cfg = ClientConfig::new(
            "wss://sfu.example/signal/v2",
            "default:r2",
            Arc::new(NoopConnector),
        );
        let client = Client::new(cfg);
        lock_mu(&client.inner.mu).active_gen = 1;
        let sink = Arc::new(BumpingSink {
            inner: Arc::clone(&client.inner),
            gens: Mutex::new(Vec::new()),
        });
        client.set_media_sink(Some(sink.clone()));
        assert_eq!(*lock_mu(&sink.gens), vec![1, 2]);
        assert!(lock_mu(&client.inner.mu).media_sink.is_some());
    }

    #[test]
    fn on_uni_frame_serializes_with_transitions_and_drops_after_close() {
        struct NoopConnector;
        impl Connector for NoopConnector {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                Box::pin(async { Err(SignalError::Closed(CloseCode::Unspecified)) })
            }
        }
        struct NopWriter;
        impl ReliableWriter for NopWriter {
            fn write_frame<'a>(
                &'a mut self,
                _frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Ok(()) })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }
        struct RecordingListener {
            events: Mutex<Vec<&'static str>>,
        }
        impl Listener for RecordingListener {
            fn on_custom_event(&self, _ev: CustomEvent) {
                lock_mu(&self.events).push("custom");
            }
            fn on_closed(&self, _code: CloseCode) {
                lock_mu(&self.events).push("closed");
            }
        }

        let listener = Arc::new(RecordingListener {
            events: Mutex::new(Vec::new()),
        });
        let mut cfg = ClientConfig::new(
            "wss://sfu.example/signal/v2",
            "default:uni-close",
            Arc::new(NoopConnector),
        );
        cfg.listener = Some(listener.clone());
        let client = Client::new(cfg);

        let link_id = 7u64;
        {
            let mut st = lock_mu(&client.inner.mu);
            st.state = ClientState::Attached;
            st.lnk = Some(ClientLink::new(link_id, "quic", Box::new(NopWriter), None));
            // Simulate an in-flight transition drain so on_uni_frame must queue FIFO.
            st.transition_draining = true;
        }
        let bridge = ClientMediaBridge {
            inner: Arc::downgrade(&client.inner),
            link_id,
        };
        let mut frame = Vec::new();
        encode_custom_event_into(FRAME_SERVER_EVENT, "ping", b"1", &mut frame).unwrap();
        bridge.on_uni_frame(&frame);
        // Must NOT have invoked on_custom_event re-entrantly while transition_draining = true.
        assert!(lock_mu(&listener.events).is_empty());

        // Queue close after the uni frame and release the draining flag.
        {
            let mut st = lock_mu(&client.inner.mu);
            ClientInner::push_closed_locked(&mut st, ClientState::Attached, CloseCode::Leave);
            st.transition_draining = false;
        }
        client.inner.drain_transitions();
        assert_eq!(*lock_mu(&listener.events), vec!["custom", "closed"]);

        // Any uni frame arriving after close must be dropped.
        bridge.on_uni_frame(&frame);
        assert_eq!(*lock_mu(&listener.events), vec!["custom", "closed"]);
    }

    fn test_nop_client(listener: Arc<dyn Listener>) -> Client {
        use crate::transport::ReliableLink;
        struct NoopConnector;
        impl Connector for NoopConnector {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                Box::pin(async { Err(SignalError::Closed(CloseCode::Unspecified)) })
            }
        }
        let mut cfg = ClientConfig::new(
            "wss://sfu.example/signal/v2",
            "default:unit",
            Arc::new(NoopConnector),
        );
        cfg.listener = Some(listener);
        Client::new(cfg)
    }

    fn test_nop_writer() -> Box<dyn ReliableWriter> {
        struct NopWriter;
        impl ReliableWriter for NopWriter {
            fn write_frame<'a>(
                &'a mut self,
                _frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Ok(()) })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }
        Box::new(NopWriter)
    }

    #[test]
    fn on_ephemeral_routes_through_transition_queue() {
        struct Recording(Mutex<Vec<&'static str>>);
        impl Listener for Recording {
            fn on_custom_event(&self, _ev: CustomEvent) {
                lock_mu(&self.0).push("custom");
            }
            fn on_closed(&self, _code: CloseCode) {
                lock_mu(&self.0).push("closed");
            }
        }
        let listener = Arc::new(Recording(Mutex::new(Vec::new())));
        let client = test_nop_client(listener.clone());

        let link_id = 9u64;
        {
            let mut st = lock_mu(&client.inner.mu);
            st.state = ClientState::Attached;
            st.lnk = Some(ClientLink::new(link_id, "quic", test_nop_writer(), None));
            st.transition_draining = true;
        }
        let bridge = ClientMediaBridge {
            inner: Arc::downgrade(&client.inner),
            link_id,
        };
        let mut payload = Vec::new();
        encode_custom_event_payload_into("ping", b"1", false, &mut payload).unwrap();
        bridge.on_ephemeral(&payload);
        assert!(lock_mu(&listener.0).is_empty());

        {
            let mut st = lock_mu(&client.inner.mu);
            ClientInner::push_closed_locked(&mut st, ClientState::Attached, CloseCode::Leave);
            st.transition_draining = false;
        }
        client.inner.drain_transitions();
        assert_eq!(*lock_mu(&listener.0), vec!["custom", "closed"]);

        bridge.on_ephemeral(&payload);
        assert_eq!(*lock_mu(&listener.0), vec!["custom", "closed"]);
    }

    #[test]
    fn drain_transitions_recovers_after_listener_panic() {
        struct PanicOnce(AtomicBool, Mutex<usize>);
        impl Listener for PanicOnce {
            fn on_custom_event(&self, _ev: CustomEvent) {
                if self.0.swap(false, Ordering::SeqCst) {
                    panic!("listener boom");
                }
                *lock_mu(&self.1) += 1;
            }
        }
        let listener = Arc::new(PanicOnce(AtomicBool::new(true), Mutex::new(0)));
        let client = test_nop_client(listener.clone());
        let link_id = 5u64;
        {
            let mut st = lock_mu(&client.inner.mu);
            st.state = ClientState::Attached;
            st.lnk = Some(ClientLink::new(link_id, "quic", test_nop_writer(), None));
            ClientInner::push_transition_locked(
                &mut st,
                TransitionEvent::CustomEvent {
                    link_id,
                    ev: CustomEvent {
                        name: "a".into(),
                        data: b"1".to_vec(),
                    },
                },
            );
            ClientInner::push_transition_locked(
                &mut st,
                TransitionEvent::CustomEvent {
                    link_id,
                    ev: CustomEvent {
                        name: "b".into(),
                        data: b"2".to_vec(),
                    },
                },
            );
        }
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            client.inner.drain_transitions();
        }));
        assert!(res.is_err());
        assert!(!lock_mu(&client.inner.mu).transition_draining);
        client.inner.drain_transitions();
        assert_eq!(*lock_mu(&listener.1), 1);
    }

    #[tokio::test]
    async fn join_rejects_e2ee_config() {
        use crate::transport::ReliableLink;
        struct NoopConnector;
        impl Connector for NoopConnector {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                Box::pin(async { Err(SignalError::Closed(CloseCode::Unspecified)) })
            }
        }
        let mut cfg = ClientConfig::new(
            "wss://sfu.example/signal/v2",
            "default:e2ee",
            Arc::new(NoopConnector),
        );
        cfg.e2ee = true;
        let client = Client::new(cfg);
        assert!(matches!(
            client.join().await,
            Err(SignalError::Closed(CloseCode::E2eeRequired))
        ));
    }

    #[test]
    fn transition_queue_caps_custom_events_and_keeps_closed() {
        let client = test_nop_client(Arc::new(NopListener));
        let mut st = lock_mu(&client.inner.mu);
        for i in 0..(MAX_TRANSITION_QUEUE + 32) {
            ClientInner::push_transition_locked(
                &mut st,
                TransitionEvent::CustomEvent {
                    link_id: 1,
                    ev: CustomEvent {
                        name: "e".into(),
                        data: vec![i as u8],
                    },
                },
            );
        }
        assert_eq!(st.transition_queue.len(), MAX_TRANSITION_QUEUE);
        ClientInner::push_closed_locked(&mut st, ClientState::Attached, CloseCode::Leave);
        assert_eq!(st.transition_queue.len(), MAX_TRANSITION_QUEUE);
        assert!(st
            .transition_queue
            .iter()
            .any(|e| matches!(e, TransitionEvent::Closed(CloseCode::Leave))));
    }

    #[tokio::test]
    async fn network_path_updates_offline_and_changes_atomically() {
        let client = test_nop_client(Arc::new(NopListener));
        let mut rx = client.inner.net_tx.subscribe();
        client.network_path(false, "none", None);
        assert!(rx.has_changed().unwrap());
        let off = *rx.borrow_and_update();
        assert!(off.offline);
        assert_eq!(off.changes, 0);

        client.network_path(true, "wifi", Some("10.0.0.2"));
        assert!(rx.has_changed().unwrap());
        let on = *rx.borrow_and_update();
        assert!(!on.offline);
        assert_eq!(on.changes, 1);
        assert!(!rx.has_changed().unwrap());
    }

    #[tokio::test]
    async fn preconnect_adopts_warm_coalesces_falls_back_and_closes() {
        use core::sync::atomic::AtomicUsize;

        struct FakeW(Arc<AtomicUsize>);
        impl ReliableWriter for FakeW {
            fn write_frame<'a>(
                &'a mut self,
                _frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Err(SignalError::Closed(CloseCode::Leave)) })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            }
        }
        struct FakeR;
        impl ReliableReader for FakeR {
            fn read_frame<'a>(
                &'a mut self,
                _buf: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Err(SignalError::Closed(CloseCode::Leave)) })
            }
        }
        struct CountingConn {
            dials: Arc<AtomicUsize>,
            closes: Arc<AtomicUsize>,
            fail_first: bool,
            entered: Option<Arc<tokio::sync::Notify>>,
            gate: Option<Arc<tokio::sync::Notify>>,
        }
        impl Connector for CountingConn {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                let dials = Arc::clone(&self.dials);
                let closes = Arc::clone(&self.closes);
                let fail_first = self.fail_first;
                let entered = self.entered.clone();
                let gate = self.gate.clone();
                Box::pin(async move {
                    let n = dials.fetch_add(1, Ordering::SeqCst);
                    if let Some(e) = entered {
                        e.notify_one();
                    }
                    if let Some(g) = gate {
                        g.notified().await;
                    }
                    if fail_first && n == 0 {
                        return Err(SignalError::Unavailable("dial failed".into()));
                    }
                    Ok((
                        ReliableLink {
                            writer: Box::new(FakeW(closes)),
                            reader: Box::new(FakeR),
                            transport: "ws",
                        },
                        None,
                    ))
                })
            }
        }

        struct FixedTok;
        impl TokenProvider for FixedTok {
            fn token(&self) -> BoxFuture<'_, Result<Vec<u8>, SignalError>> {
                Box::pin(async { Ok(b"tok".to_vec()) })
            }
        }
        // Warm adoption through public join(), network_changed, leave(), and Closed error.
        let dials = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let mut cfg = ClientConfig::new(
            "wss://sfu-a.example/signal/v2",
            "default:pre",
            Arc::new(CountingConn {
                dials: Arc::clone(&dials),
                closes: Arc::clone(&closes),
                fail_first: false,
                entered: None,
                gate: None,
            }),
        );
        cfg.tokens = Some(Arc::new(FixedTok));
        let cli = Client::new(cfg);
        cli.preconnect().await.unwrap();
        assert_eq!(dials.load(Ordering::SeqCst), 1);
        assert_eq!(cli.state(), ClientState::Idle);
        // Public join() reuses the warm link without issuing a second dial.
        // FakeW fails write_frame immediately, so join() finishes quickly after adopting.
        let _ = cli.join().await;
        assert_eq!(
            dials.load(Ordering::SeqCst),
            1,
            "join() must adopt warm preconnect link without redialing"
        );
        let _ = cli.leave(None).await;

        // network_changed clears a warm link.
        let dials_n = Arc::new(AtomicUsize::new(0));
        let closes_n = Arc::new(AtomicUsize::new(0));
        let cli_n = Client::new(ClientConfig::new(
            "wss://sfu-a.example/signal/v2",
            "default:pre-net",
            Arc::new(CountingConn {
                dials: Arc::clone(&dials_n),
                closes: Arc::clone(&closes_n),
                fail_first: false,
                entered: None,
                gate: None,
            }),
        ));
        cli_n.preconnect().await.unwrap();
        assert_eq!(dials_n.load(Ordering::SeqCst), 1);
        cli_n.network_changed();
        let taken_after_net = cli_n
            .inner
            .take_preconnect(
                "wss://sfu-a.example/signal/v2",
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await;
        assert!(taken_after_net.is_none());

        // leave() closes an unused warm link and transitions to Closed.
        cli_n.preconnect().await.unwrap();
        let closes_before_leave = closes_n.load(Ordering::SeqCst);
        cli_n.leave(None).await.unwrap();
        assert_eq!(cli_n.state(), ClientState::Closed);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while closes_n.load(Ordering::SeqCst) == closes_before_leave {
            assert!(
                tokio::time::Instant::now() < deadline,
                "leave() must close unused warm preconnect link"
            );
            tokio::task::yield_now().await;
        }
        assert!(matches!(
            cli_n.preconnect().await,
            Err(SignalError::ClientClosed)
        ));

        // In-flight coalescing across two concurrent callers.
        let dials_c = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let gate = Arc::new(tokio::sync::Notify::new());
        let cli_c = Arc::new(Client::new(ClientConfig::new(
            "wss://sfu-a.example/signal/v2",
            "default:coalesce",
            Arc::new(CountingConn {
                dials: Arc::clone(&dials_c),
                closes: Arc::new(AtomicUsize::new(0)),
                fail_first: false,
                entered: Some(Arc::clone(&entered)),
                gate: Some(Arc::clone(&gate)),
            }),
        )));
        let c1 = Arc::clone(&cli_c);
        let t1 = tokio::spawn(async move { c1.preconnect().await });
        entered.notified().await;
        let c2 = Arc::clone(&cli_c);
        let t2 = tokio::spawn(async move {
            c2.inner
                .take_preconnect(
                    "wss://sfu-a.example/signal/v2",
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
        });
        tokio::task::yield_now().await;
        gate.notify_waiters();
        t1.await.unwrap().unwrap();
        assert!(t2.await.unwrap().is_some());
        assert_eq!(dials_c.load(Ordering::SeqCst), 1);
        cli_c.leave(None).await.unwrap();

        // Failure does not break Idle state; next preconnect succeeds.
        let dials2 = Arc::new(AtomicUsize::new(0));
        let cfg2 = ClientConfig::new(
            "wss://sfu-a.example/signal/v2",
            "default:pre2",
            Arc::new(CountingConn {
                dials: Arc::clone(&dials2),
                closes: Arc::new(AtomicUsize::new(0)),
                fail_first: true,
                entered: None,
                gate: None,
            }),
        );
        let cli2 = Client::new(cfg2);
        assert!(cli2.preconnect().await.is_err());
        assert_eq!(cli2.state(), ClientState::Idle);
        cli2.preconnect().await.unwrap();
        assert_eq!(dials2.load(Ordering::SeqCst), 2);
        cli2.leave(None).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn preconnect_ttl_expiry_and_connector_panic_clean_up_slot() {
        use core::sync::atomic::AtomicUsize;

        struct CloseW(Arc<AtomicUsize>);
        impl ReliableWriter for CloseW {
            fn write_frame<'a>(
                &'a mut self,
                _frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Ok(()) })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {})
            }
        }
        struct IdleR;
        impl ReliableReader for IdleR {
            fn read_frame<'a>(
                &'a mut self,
                _buf: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async {
                    core::future::pending::<()>().await;
                    unreachable!()
                })
            }
        }
        struct WarmConn(Arc<AtomicUsize>);
        impl Connector for WarmConn {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                let closes = Arc::clone(&self.0);
                Box::pin(async move {
                    Ok((
                        ReliableLink {
                            writer: Box::new(CloseW(closes)),
                            reader: Box::new(IdleR),
                            transport: "ws",
                        },
                        None,
                    ))
                })
            }
        }
        struct PanicOnceConn(Arc<AtomicUsize>);
        impl Connector for PanicOnceConn {
            fn connect<'a>(
                &'a self,
                _target: &'a str,
            ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>
            {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if n == 0 {
                        panic!("simulated connector panic");
                    }
                    Err(SignalError::Unavailable("second dial failed".into()))
                })
            }
        }

        // TTL expiry closes the warm link without blocking future preconnects.
        let closes = Arc::new(AtomicUsize::new(0));
        let cli = Client::new(ClientConfig::new(
            "wss://sfu-a.example/signal/v2",
            "default:ttl",
            Arc::new(WarmConn(Arc::clone(&closes))),
        ));
        cli.preconnect().await.unwrap();
        assert_eq!(closes.load(Ordering::SeqCst), 0);
        tokio::time::advance(crate::policy::PRECONNECT_TTL + Duration::from_millis(50)).await;
        for _ in 0..16 {
            if closes.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        cli.leave(None).await.unwrap();

        // Connector panic clears the Dialing slot and wakes waiters instead of hanging.
        let dials = Arc::new(AtomicUsize::new(0));
        let cli_p = Client::new(ClientConfig::new(
            "wss://sfu-a.example/signal/v2",
            "default:panic",
            Arc::new(PanicOnceConn(Arc::clone(&dials))),
        ));
        assert!(cli_p.preconnect().await.is_err());
        assert_eq!(cli_p.state(), ClientState::Idle);
        assert!(cli_p.preconnect().await.is_err());
        assert_eq!(dials.load(Ordering::SeqCst), 2);
        cli_p.leave(None).await.unwrap();
    }
}
