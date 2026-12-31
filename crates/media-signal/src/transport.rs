//! Async Signal v2 transports: QUIC (`stream-sfu-v2` + Flows 0..3), TLS/TCP
//! (`stream-sfu-v2`), and binary WebSocket (`/signal/v2`).
//!
//! All state and control messages travel on the mandatory reliable ordered
//! channel (`ReliableReader` / `ReliableWriter`). Unreliable datagrams use
//! [`QuicMediaConn`] (`FLOW_RTP = 0`, `FLOW_RTCP = 1`, `FLOW_STATS = 2`,
//! `FLOW_EPHEMERAL = 3`).

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use media_protocol::framing::{
    decode_stats_report, encode_stats_report, AudioHealthStats, TrackRxStats,
};
use media_protocol::MAX_STATS_FRAME;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

use crate::fsm::parse_connector_target;
use crate::wire::{decode_flow, write_varint_frame_into, VarintFrameReader};
use crate::{
    SignalError, ALPN, FLOW_EPHEMERAL, FLOW_RTCP, FLOW_RTP, FLOW_STATS, MAX_MESSAGE_BYTES,
    MAX_TUNNEL_MEDIA_FRAME, WS_PATH,
};

const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(9);
const HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(250);
const MAX_HAPPY_EYEBALLS_ADDRS: usize = 4;
const MAX_WS_CONTROL_PER_WINDOW: usize = 16;
const WS_CONTROL_WINDOW: Duration = Duration::from_secs(1);
const RX_CHUNK_SIZE: usize = 8192;
const MAX_RETAINED_BUF: usize = 16 * 1024;
const STATS_BUCKET_CAP: u64 = 4;
const STATS_REFILL_INTERVAL: Duration = Duration::from_secs(1);
const TUNNEL_MEDIA_QUEUE_CAP: usize = 64;
const TUNNEL_MAX_RTP_AGE: Duration = Duration::from_millis(800);
const TUNNEL_SIG_QUEUE_CAP: usize = 64;
const MAX_PRE_SINK_UNI_FRAMES: usize = 16;

#[inline]
fn is_valid_rtp_header(pkt: &[u8]) -> bool {
    pkt.len() >= 12 && (pkt[0] >> 6) == 2
}

#[inline]
fn is_valid_rtcp_header(pkt: &[u8]) -> bool {
    pkt.len() >= 8 && (pkt[0] >> 6) == 2
}

struct StatsGate {
    last_seq: Option<u64>,
    tokens: u64,
    last_refill: tokio::time::Instant,
    final_seen: bool,
}

impl StatsGate {
    fn new() -> Self {
        Self {
            last_seq: None,
            tokens: STATS_BUCKET_CAP,
            last_refill: tokio::time::Instant::now(),
            final_seen: false,
        }
    }

    fn allow(&mut self, seq: u64, is_final: bool) -> bool {
        if self.last_seq.is_some_and(|last| seq <= last) {
            return false;
        }
        if !is_final || self.final_seen {
            let now = tokio::time::Instant::now();
            let elapsed = now.saturating_duration_since(self.last_refill);
            let interval_ms = STATS_REFILL_INTERVAL.as_millis();
            if let Some(add_u128) = elapsed.as_millis().checked_div(interval_ms) {
                if add_u128 > 0 {
                    let add = add_u128.min(u64::MAX as u128) as u64;
                    self.tokens = self.tokens.saturating_add(add).min(STATS_BUCKET_CAP);
                    let advance_ms =
                        add_u128.saturating_mul(interval_ms).min(u64::MAX as u128) as u64;
                    self.last_refill += Duration::from_millis(advance_ms);
                }
            }
            if self.tokens == 0 {
                return false;
            }
            self.tokens -= 1;
        }
        if is_final {
            self.final_seen = true;
        }
        self.last_seq = Some(seq);
        true
    }
}

/// Heap-allocated `Send` future used by object-safe transport traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Mandatory reliable, ordered frame reader (QUIC stream 0, TLS/TCP, or WSS).
/// Implementations reuse `dst` when its capacity is sufficient.
pub trait ReliableReader: Send {
    fn read_frame<'a>(&'a mut self, dst: &'a mut Vec<u8>)
        -> BoxFuture<'a, Result<(), SignalError>>;
}

/// Mandatory reliable, ordered frame writer (QUIC stream 0, TLS/TCP, or WSS).
pub trait ReliableWriter: Send {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>>;
    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()>;
}

/// Split reliable signaling connection returned by a [`Connector`].
pub struct ReliableLink {
    pub transport: &'static str,
    pub reader: Box<dyn ReliableReader>,
    pub writer: Box<dyn ReliableWriter>,
}

/// Optional unreliable, drop-oldest sender (QUIC Flow 3: `FLOW_EPHEMERAL`).
pub trait EphemeralSender: Send + Sync {
    fn send_datagram(&self, frame: &[u8]) -> Result<(), SignalError>;
}

/// Optional unreliable, drop-oldest receiver (QUIC Flow 3: `FLOW_EPHEMERAL`).
/// Implementations reuse `dst` when its capacity is sufficient.
pub trait EphemeralReceiver: Send {
    fn recv_datagram<'a>(
        &'a mut self,
        dst: &'a mut Vec<u8>,
    ) -> BoxFuture<'a, Result<(), SignalError>>;
}

/// Consumer for inbound QUIC datagram flows (0..=3).
pub trait MediaSink: Send + Sync {
    fn on_rtp(&self, _pkt: &[u8]) {}
    fn on_rtcp(&self, _pkt: &[u8]) {}
    /// Generation-tagged RTP callback. Defaults to [`Self::on_rtp`].
    fn on_rtp_with_gen(&self, _generation: u32, pkt: &[u8]) {
        self.on_rtp(pkt);
    }
    /// Generation-tagged RTCP callback. Defaults to [`Self::on_rtcp`].
    fn on_rtcp_with_gen(&self, _generation: u32, pkt: &[u8]) {
        self.on_rtcp(pkt);
    }
    /// Called outside the internal mutex when a higher generation sink is installed.
    fn on_generation_changed(&self, _generation: u32) {}
    fn on_stats(
        &self,
        _seq: u64,
        _is_final: bool,
        _tracks: &[TrackRxStats],
        _health: AudioHealthStats,
    ) {
    }
    fn on_ephemeral(&self, _frame: &[u8]) {}
    /// Called with one raw `[type][payload]` frame received on a QUIC uni-stream (FIN-terminated).
    fn on_uni_frame(&self, _frame: &[u8]) {}
}

struct SinkSlot {
    sink: Option<Arc<dyn MediaSink>>,
    generation: u32,
    pre_sink_uni: VecDeque<Vec<u8>>,
}

fn set_sink_slot(slot: &Arc<Mutex<SinkSlot>>, sink: Option<Arc<dyn MediaSink>>, generation: u32) {
    let should_notify = {
        let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
        if sink.is_some() && generation < guard.generation {
            return;
        }
        if sink.is_none() && generation != 0 && generation < guard.generation {
            return;
        }
        sink.is_some() && generation > guard.generation
    };
    // Notify outside the mutex BEFORE exposing `sink` so the first packet never
    // races ahead of `on_generation_changed`.
    if should_notify {
        if let Some(s) = &sink {
            s.on_generation_changed(generation);
        }
    }
    let (prev, buffered_uni, deliver_to) = {
        let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
        if sink.is_some() && generation < guard.generation {
            return;
        }
        if sink.is_none() && generation != 0 && generation < guard.generation {
            return;
        }
        if generation > guard.generation {
            guard.generation = generation;
        }
        let deliver_to = sink.clone();
        let buffered_uni = if deliver_to.is_some() && !guard.pre_sink_uni.is_empty() {
            core::mem::take(&mut guard.pre_sink_uni)
        } else {
            if sink.is_none() {
                guard.pre_sink_uni.clear();
            }
            VecDeque::new()
        };
        (
            core::mem::replace(&mut guard.sink, sink),
            buffered_uni,
            deliver_to,
        )
    };
    drop(prev);
    if let Some(s) = deliver_to {
        for frame in buffered_uni {
            s.on_uni_frame(&frame);
        }
    }
}

fn dispatch_media_flow(
    flow: u64,
    payload: &[u8],
    sink: &Arc<Mutex<SinkSlot>>,
    allow_stats: impl FnOnce(u64, bool) -> bool,
) {
    match flow {
        FLOW_RTP => {
            if !is_valid_rtp_header(payload) {
                return;
            }
            let (target, generation) = {
                let guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                (guard.sink.clone(), guard.generation)
            };
            if let Some(s) = target {
                s.on_rtp_with_gen(generation, payload);
            }
        }
        FLOW_RTCP => {
            if !is_valid_rtcp_header(payload) {
                return;
            }
            let (target, generation) = {
                let guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                (guard.sink.clone(), guard.generation)
            };
            if let Some(s) = target {
                s.on_rtcp_with_gen(generation, payload);
            }
        }
        FLOW_STATS => {
            let target = {
                let guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                guard.sink.clone()
            };
            if let Some(s) = target {
                if let Ok((seq, is_final, tracks, health)) = decode_stats_report(payload) {
                    if allow_stats(seq, is_final) {
                        s.on_stats(seq, is_final, &tracks, health);
                    }
                }
            }
        }
        FLOW_EPHEMERAL => {
            let target = {
                let guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                guard.sink.clone()
            };
            if let Some(s) = target {
                s.on_ephemeral(payload);
            }
        }
        _ => {}
    }
}

pub(crate) fn encode_stats_frame(
    seq: u64,
    is_final: bool,
    tracks: &[TrackRxStats],
    health: AudioHealthStats,
    max_total: usize,
) -> Result<Bytes, SignalError> {
    if max_total <= 1 {
        return Err(SignalError::InvalidFrameLength(max_total));
    }
    let mut raw = Vec::with_capacity((MAX_STATS_FRAME + 1).min(max_total));
    raw.push(FLOW_STATS as u8);
    encode_stats_report(seq, is_final, tracks, health, &mut raw)?;
    if raw.len() > max_total {
        return Err(SignalError::InvalidFrameLength(raw.len()));
    }
    Ok(Bytes::from(raw))
}

/// Multiplexes QUIC datagram Flows 0..3 (`RTP`, `RTCP`, `QST1`, `FlowEphemeral`)
/// over a single `quinn::Connection`.
pub struct QuicMediaConn {
    conn: quinn::Connection,
    sink: Arc<Mutex<SinkSlot>>,
    tasks: Mutex<Option<(JoinHandle<()>, JoinHandle<()>, JoinHandle<()>)>>,
}

impl QuicMediaConn {
    /// Wrap a `quinn::Connection` and start forwarding inbound datagrams to the installed sink.
    pub fn new(conn: quinn::Connection) -> Arc<Self> {
        let sink = Arc::new(Mutex::new(SinkSlot {
            sink: None,
            generation: 0,
            pre_sink_uni: VecDeque::new(),
        }));
        let (eph_tx, mut eph_rx) = tokio::sync::watch::channel::<Option<Bytes>>(None);
        let eph_sink = Arc::clone(&sink);
        let eph_handle = tokio::spawn(async move {
            while eph_rx.changed().await.is_ok() {
                let latest = eph_rx.borrow_and_update().clone();
                let Some(frame) = latest else {
                    continue;
                };
                let target = {
                    let guard = eph_sink.lock().unwrap_or_else(|e| e.into_inner());
                    guard.sink.clone()
                };
                if let Some(s) = target {
                    s.on_ephemeral(&frame);
                }
            }
        });
        let task_conn = conn.clone();
        let task_sink = Arc::clone(&sink);
        let rx_handle = tokio::spawn(async move {
            let mut stats_gate = StatsGate::new();
            while let Ok(dg) = task_conn.read_datagram().await {
                let (flow, payload) = match decode_flow(&dg) {
                    Ok(v) => v,
                    Err(_) => continue,
                };
                match flow {
                    FLOW_RTP | FLOW_RTCP | FLOW_STATS => {
                        dispatch_media_flow(flow, payload, &task_sink, |seq, is_final| {
                            stats_gate.allow(seq, is_final)
                        });
                    }
                    FLOW_EPHEMERAL => {
                        let offset = dg.len() - payload.len();
                        let _ = eph_tx.send(Some(dg.slice(offset..)));
                    }
                    _ => {}
                }
            }
        });
        let uni_conn = conn.clone();
        let uni_sink = Arc::clone(&sink);
        let uni_handle = tokio::spawn(async move {
            let sem = Arc::new(tokio::sync::Semaphore::new(crate::MAX_INCOMING_UNI_STREAMS));
            let mut tasks = tokio::task::JoinSet::new();
            while let Ok(mut rs) = uni_conn.accept_uni().await {
                while tasks.try_join_next().is_some() {}
                let Ok(permit) = sem.clone().try_acquire_owned() else {
                    let _ = rs.stop(0u32.into());
                    continue;
                };
                let sink = Arc::clone(&uni_sink);
                tasks.spawn(async move {
                    let _permit = permit;
                    let res = tokio::time::timeout(
                        Duration::from_secs(10),
                        rs.read_to_end(crate::MAX_UNI_STREAM_MESSAGE_BYTES),
                    )
                    .await;
                    match res {
                        Ok(Ok(buf)) if !buf.is_empty() => {
                            let target = {
                                let mut guard = sink.lock().unwrap_or_else(|e| e.into_inner());
                                if let Some(s) = guard.sink.clone() {
                                    Some(s)
                                } else {
                                    if guard.pre_sink_uni.len() < MAX_PRE_SINK_UNI_FRAMES {
                                        guard.pre_sink_uni.push_back(buf.clone());
                                    }
                                    None
                                }
                            };
                            if let Some(s) = target {
                                s.on_uni_frame(&buf);
                            }
                        }
                        _ => {
                            let _ = rs.stop(0u32.into());
                        }
                    }
                });
            }
            tasks.abort_all();
        });
        Arc::new(Self {
            conn,
            sink,
            tasks: Mutex::new(Some((rx_handle, eph_handle, uni_handle))),
        })
    }

    /// Install or replace the inbound datagram sink, rejecting stale generations
    /// when `sink.is_some()`. Passing `None` clears the sink if `generation == 0`
    /// or `generation >= current`. Drops the previous sink outside the mutex.
    pub fn set_sink(&self, sink: Option<Arc<dyn MediaSink>>, generation: u32) {
        set_sink_slot(&self.sink, sink, generation);
    }

    /// Write one raw `[type][payload]` frame on a lower-priority QUIC uni-stream + FIN.
    pub async fn send_uni_frame(&self, frame: &[u8]) -> Result<(), SignalError> {
        if frame.is_empty() || frame.len() > crate::MAX_UNI_STREAM_MESSAGE_BYTES {
            return Err(SignalError::InvalidFrameLength(frame.len()));
        }
        // quinn finishes a `SendStream` on drop, so a timeout or caller cancellation
        // mid-write would deliver a truncated frame with FIN. Reset unless finished.
        struct ResetOnDrop(quinn::SendStream, bool);
        impl Drop for ResetOnDrop {
            fn drop(&mut self) {
                if !self.1 {
                    let _ = self.0.reset(0u32.into());
                }
            }
        }
        let conn = self.conn.clone();
        let res = tokio::time::timeout(Duration::from_secs(10), async move {
            let st = conn
                .open_uni()
                .await
                .map_err(|e| SignalError::Transport(e.to_string()))?;
            let mut st = ResetOnDrop(st, false);
            let _ = st.0.set_priority(-1);
            st.0.write_all(frame)
                .await
                .map_err(|e| SignalError::Transport(e.to_string()))?;
            st.0.finish()
                .map_err(|e| SignalError::Transport(e.to_string()))?;
            st.1 = true;
            Ok(())
        })
        .await;
        match res {
            Ok(inner) => inner,
            Err(_) => Err(SignalError::Timeout),
        }
    }

    /// Returns `true` if the underlying QUIC connection is closed.
    pub fn is_closed(&self) -> bool {
        self.conn.close_reason().is_some()
    }

    /// Maximum datagram payload size currently permitted by the QUIC connection.
    pub fn max_datagram_size(&self) -> Option<usize> {
        self.conn.max_datagram_size()
    }

    /// Smoothed QUIC connection RTT estimate.
    pub fn rtt(&self) -> Option<Duration> {
        Some(self.conn.rtt())
    }

    /// Send one RTP (or RFC 2198 RED) packet on `FLOW_RTP`.
    pub fn send_rtp(&self, pkt: &[u8]) -> bool {
        self.send_flow(FLOW_RTP, pkt).is_ok()
    }

    /// Send one compound RTCP packet on `FLOW_RTCP`.
    pub fn send_rtcp(&self, pkt: &[u8]) -> bool {
        self.send_flow(FLOW_RTCP, pkt).is_ok()
    }

    /// Send an RTP packet whose caller buffer reserves a leading `FLOW_RTP`
    /// varint byte (`[0x00, rtp...]`), avoiding payload copies, wrapper
    /// allocations, and error-string formatting on failure.
    pub fn send_rtp_bytes(&self, pkt_with_flow0: Bytes) -> bool {
        self.send_expected_flow_bytes_ok(FLOW_RTP, pkt_with_flow0)
    }

    /// Send an RTCP packet whose caller buffer reserves a leading `FLOW_RTCP`
    /// varint byte (`[0x01, rtcp...]`), avoiding payload copies, wrapper
    /// allocations, and error-string formatting on failure.
    pub fn send_rtcp_bytes(&self, pkt_with_flow1: Bytes) -> bool {
        self.send_expected_flow_bytes_ok(FLOW_RTCP, pkt_with_flow1)
    }

    /// Encode and send a `QST1` audio stats frame on `FLOW_STATS` in one allocation.
    pub fn send_stats(
        &self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) -> Result<(), SignalError> {
        let max = self.conn.max_datagram_size().ok_or_else(|| {
            SignalError::Unavailable("peer does not support QUIC datagrams".into())
        })?;
        let dg = encode_stats_frame(seq, is_final, tracks, health, max)?;
        self.conn
            .send_datagram(dg)
            .map_err(|e| SignalError::Unavailable(e.to_string()))
    }

    /// Send one raw frame on `FLOW_EPHEMERAL` (flow 3).
    pub fn send_ephemeral(&self, frame: &[u8]) -> Result<(), SignalError> {
        self.send_flow(FLOW_EPHEMERAL, frame)
    }

    /// Access the underlying QUIC connection stats snapshot.
    pub fn stats(&self) -> quinn::ConnectionStats {
        self.conn.stats()
    }

    /// Stop the datagram receive and ephemeral dispatch loops and clear the sink
    /// WITHOUT closing the underlying QUIC connection (used during graceful
    /// migration retirement so `Close(LEAVE)` still reaches the old peer).
    pub fn stop(&self) {
        self.set_sink(None, 0);
        if let Some((rx, eph, uni)) = self.tasks.lock().unwrap_or_else(|e| e.into_inner()).take() {
            rx.abort();
            eph.abort();
            uni.abort();
        }
    }

    /// Stop the datagram receive loop, clear the sink, and close the QUIC connection.
    pub fn close(&self) {
        self.stop();
        self.conn.close(0u32.into(), b"closed");
    }

    fn check_datagram_size(&self, total: usize) -> Result<usize, SignalError> {
        match self.conn.max_datagram_size() {
            Some(max) if total <= max => Ok(max),
            Some(_) => Err(SignalError::InvalidFrameLength(total)),
            None => Err(SignalError::Unavailable(
                "peer does not support QUIC datagrams".into(),
            )),
        }
    }

    fn send_expected_flow_bytes_ok(&self, expected_flow: u64, datagram: Bytes) -> bool {
        let Ok((flow, payload)) = decode_flow(&datagram) else {
            return false;
        };
        if flow != expected_flow || payload.is_empty() {
            return false;
        }
        let max = match self.conn.max_datagram_size() {
            Some(max) => max,
            None => return false,
        };
        if datagram.len() > max {
            return false;
        }
        self.conn.send_datagram(datagram).is_ok()
    }

    fn send_flow(&self, flow_id: u64, payload: &[u8]) -> Result<(), SignalError> {
        if payload.is_empty() {
            return Err(SignalError::InvalidFrameLength(0));
        }
        let total = 1 + payload.len();
        self.check_datagram_size(total)?;
        let mut buf = Vec::with_capacity(total);
        buf.push(flow_id as u8);
        buf.extend_from_slice(payload);
        self.conn
            .send_datagram(Bytes::from(buf))
            .map_err(|e| SignalError::Unavailable(e.to_string()))
    }
}

impl EphemeralSender for QuicMediaConn {
    fn send_datagram(&self, frame: &[u8]) -> Result<(), SignalError> {
        self.send_ephemeral(frame)
    }
}

impl Drop for QuicMediaConn {
    fn drop(&mut self) {
        if let Some((rx, eph, uni)) = self
            .tasks
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            rx.abort();
            eph.abort();
            uni.abort();
        }
    }
}

enum TunnelSigCmd {
    Frame {
        bytes: Bytes,
        ack: oneshot::Sender<Result<(), SignalError>>,
    },
    Close {
        ack: oneshot::Sender<()>,
    },
}

struct TunnelMediaQueues {
    ctrl: VecDeque<(u64, Bytes)>,
    rtp: VecDeque<(tokio::time::Instant, Bytes)>,
    ephemeral: VecDeque<Bytes>,
}

struct TunnelMediaQueue {
    buf: Mutex<TunnelMediaQueues>,
    notify: tokio::sync::Notify,
    stopped: AtomicBool,
}

impl TunnelMediaQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            buf: Mutex::new(TunnelMediaQueues {
                ctrl: VecDeque::with_capacity(TUNNEL_MEDIA_QUEUE_CAP),
                rtp: VecDeque::with_capacity(TUNNEL_MEDIA_QUEUE_CAP),
                ephemeral: VecDeque::with_capacity(TUNNEL_MEDIA_QUEUE_CAP),
            }),
            notify: tokio::sync::Notify::new(),
            stopped: AtomicBool::new(false),
        })
    }

    fn push(&self, flow: u64, frame: Bytes) -> Result<(), SignalError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(SignalError::Unavailable("tunnel media stopped".into()));
        }
        let rtp_enqueued_at = (flow == FLOW_RTP).then(tokio::time::Instant::now);
        {
            let mut q = self.buf.lock().unwrap_or_else(|e| e.into_inner());
            if self.stopped.load(Ordering::Acquire) {
                return Err(SignalError::Unavailable("tunnel media stopped".into()));
            }
            if q.ctrl.len() + q.rtp.len() + q.ephemeral.len() >= TUNNEL_MEDIA_QUEUE_CAP {
                // Never let ephemeral bursts evict control or voice RTP. For RTP, RTCP,
                // or QST1 stats, shed oldest ephemeral first, then oldest queued RTP.
                if flow == FLOW_EPHEMERAL {
                    return Err(SignalError::Unavailable("tunnel media queue full".into()));
                }
                if q.ephemeral.pop_front().is_none() && q.rtp.pop_front().is_none() {
                    return Err(SignalError::Unavailable("tunnel media queue full".into()));
                }
            }
            match flow {
                FLOW_RTP => q.rtp.push_back((
                    rtp_enqueued_at.unwrap_or_else(tokio::time::Instant::now),
                    frame,
                )),
                FLOW_EPHEMERAL => q.ephemeral.push_back(frame),
                _ => q.ctrl.push_back((flow, frame)),
            }
        }
        self.notify.notify_one();
        Ok(())
    }

    fn pop(&self) -> Option<(u64, Option<tokio::time::Instant>, Bytes)> {
        let mut q = self.buf.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((flow, frame)) = q.ctrl.pop_front() {
            return Some((flow, None, frame));
        }
        if let Some((enqueued_at, frame)) = q.rtp.pop_front() {
            return Some((FLOW_RTP, Some(enqueued_at), frame));
        }
        q.ephemeral
            .pop_front()
            .map(|frame| (FLOW_EPHEMERAL, None, frame))
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        let mut q = self.buf.lock().unwrap_or_else(|e| e.into_inner());
        q.ctrl.clear();
        q.rtp.clear();
        q.ephemeral.clear();
        self.notify.notify_waiters();
    }
}

/// Multiplexes tunneled media flows (`FLOW_RTP = 0`, `FLOW_RTCP = 1`, `FLOW_STATS = 2`)
/// over a single reliable TLS/TCP or WSS connection with strict signaling write priority.
pub struct TunnelMediaConn {
    sink: Arc<Mutex<SinkSlot>>,
    stats_gate: Mutex<StatsGate>,
    media_queue: Arc<TunnelMediaQueue>,
    writer_task: Mutex<Option<JoinHandle<()>>>,
}

impl TunnelMediaConn {
    /// Wrap a TCP or WSS [`ReliableLink`] so `FLOW_RTP`, `FLOW_RTCP`, and `FLOW_STATS`
    /// share the single connection. Signaling writes strictly preempt queued media
    /// frames; outbound media uses a bounded non-blocking queue (capacity 64, evicting
    /// oldest RTP so control frames survive congestion, and dropping RTP older than 800 ms).
    pub fn wrap(link: ReliableLink) -> (ReliableLink, Arc<Self>) {
        let sink = Arc::new(Mutex::new(SinkSlot {
            sink: None,
            generation: 0,
            pre_sink_uni: VecDeque::new(),
        }));
        let (sig_tx, mut sig_rx) = mpsc::channel::<TunnelSigCmd>(TUNNEL_SIG_QUEUE_CAP);
        let media_queue = TunnelMediaQueue::new();
        let writer_media_q = Arc::clone(&media_queue);
        let (writer_failed_tx, writer_failed_rx) = tokio::sync::watch::channel(false);
        let mut writer = link.writer;
        let writer_task = tokio::spawn(async move {
            loop {
                let cmd = if let Ok(s) = sig_rx.try_recv() {
                    Ok(s)
                } else if let Some(item) = writer_media_q.pop() {
                    Err(item)
                } else {
                    let media_open = !writer_media_q.stopped.load(Ordering::Acquire);
                    tokio::select! {
                        biased;
                        s = sig_rx.recv() => match s {
                            Some(cmd) => Ok(cmd),
                            None => break,
                        },
                        _ = writer_media_q.notify.notified(), if media_open => {
                            continue;
                        }
                    }
                };
                match cmd {
                    Ok(TunnelSigCmd::Frame { bytes, ack }) => {
                        let res = writer.write_frame(&bytes).await;
                        let failed = res.is_err();
                        let _ = ack.send(res);
                        if failed {
                            writer_media_q.stop();
                            let _ = writer_failed_tx.send(true);
                            writer.close().await;
                            break;
                        }
                    }
                    Ok(TunnelSigCmd::Close { ack }) => {
                        writer_media_q.stop();
                        writer.close().await;
                        let _ = ack.send(());
                        break;
                    }
                    Err((flow, enqueued_at, frame)) => {
                        if flow == FLOW_RTP
                            && enqueued_at.is_some_and(|t| t.elapsed() > TUNNEL_MAX_RTP_AGE)
                        {
                            continue;
                        }
                        if writer.write_frame(&frame).await.is_err() {
                            writer_media_q.stop();
                            let _ = writer_failed_tx.send(true);
                            writer.close().await;
                            break;
                        }
                    }
                }
            }
            writer_media_q.stop();
            while let Ok(cmd) = sig_rx.try_recv() {
                match cmd {
                    TunnelSigCmd::Frame { ack, .. } => {
                        let _ =
                            ack.send(Err(SignalError::Transport("tunnel writer closed".into())));
                    }
                    TunnelSigCmd::Close { ack } => {
                        let _ = ack.send(());
                    }
                }
            }
        });
        let tunnel = Arc::new(Self {
            sink,
            stats_gate: Mutex::new(StatsGate::new()),
            media_queue,
            writer_task: Mutex::new(Some(writer_task)),
        });
        let wrapped = ReliableLink {
            transport: link.transport,
            reader: Box::new(TunnelReliableReader {
                inner: link.reader,
                tunnel: Arc::clone(&tunnel),
                writer_failed: writer_failed_rx,
                writer_watch_open: true,
            }),
            writer: Box::new(TunnelReliableWriter { sig_tx }),
        };
        (wrapped, tunnel)
    }

    /// Install or replace the inbound media sink with generation fencing.
    pub fn set_sink(&self, sink: Option<Arc<dyn MediaSink>>, generation: u32) {
        set_sink_slot(&self.sink, sink, generation);
    }

    /// Maximum tunneled media payload size ([`MAX_TUNNEL_MEDIA_FRAME`]).
    pub fn max_datagram_size(&self) -> Option<usize> {
        Some(MAX_TUNNEL_MEDIA_FRAME)
    }

    /// Queue one RTP (or RFC 2198 RED) packet on `FLOW_RTP` (non-blocking; evicts oldest
    /// queued RTP when full, drops only when saturated by control frames).
    pub fn send_rtp(&self, pkt: &[u8]) -> bool {
        self.send_flow(FLOW_RTP, pkt).is_ok()
    }

    /// Queue one compound RTCP packet on `FLOW_RTCP` (non-blocking; prioritized ahead of
    /// RTP and evicts oldest queued RTP when full, drops only when saturated by control frames).
    pub fn send_rtcp(&self, pkt: &[u8]) -> bool {
        self.send_flow(FLOW_RTCP, pkt).is_ok()
    }

    /// Queue an RTP packet with leading `FLOW_RTP` byte reserved (zero-copy).
    pub fn send_rtp_bytes(&self, pkt_with_flow0: Bytes) -> bool {
        self.send_expected_flow_bytes_ok(FLOW_RTP, pkt_with_flow0)
    }

    /// Queue an RTCP packet with leading `FLOW_RTCP` byte reserved (zero-copy).
    pub fn send_rtcp_bytes(&self, pkt_with_flow1: Bytes) -> bool {
        self.send_expected_flow_bytes_ok(FLOW_RTCP, pkt_with_flow1)
    }

    /// Encode and queue a `QST1` audio stats frame on `FLOW_STATS` (non-blocking).
    pub fn send_stats(
        &self,
        seq: u64,
        is_final: bool,
        tracks: &[TrackRxStats],
        health: AudioHealthStats,
    ) -> Result<(), SignalError> {
        if self.media_queue.stopped.load(Ordering::Acquire) {
            return Err(SignalError::Unavailable("tunnel media stopped".into()));
        }
        let frame = encode_stats_frame(seq, is_final, tracks, health, MAX_TUNNEL_MEDIA_FRAME + 1)?;
        self.media_queue.push(FLOW_STATS, frame)
    }

    /// Queue one raw frame on `FLOW_EPHEMERAL` (non-blocking; drops if full).
    pub fn send_ephemeral(&self, frame: &[u8]) -> Result<(), SignalError> {
        self.send_flow(FLOW_EPHEMERAL, frame)
    }

    /// Stop inbound and outbound media flow without killing the signaling writer
    /// so `Close(REPLACED/LEAVE)` still reaches the retired peer.
    pub fn stop(&self) {
        self.media_queue.stop();
        self.set_sink(None, 0);
    }

    /// Stop media flow and abort the prioritized writer task if still running.
    pub fn close(&self) {
        self.stop();
        if let Some(handle) = self
            .writer_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
    }

    fn handle_inbound(&self, frame: &[u8]) {
        if frame.is_empty() || frame[0] > FLOW_EPHEMERAL as u8 {
            return;
        }
        let flow = frame[0] as u64;
        let payload = &frame[1..];
        if matches!(flow, FLOW_RTP | FLOW_RTCP | FLOW_EPHEMERAL)
            && payload.len() > MAX_TUNNEL_MEDIA_FRAME
        {
            return;
        }
        dispatch_media_flow(flow, payload, &self.sink, |seq, is_final| {
            self.stats_gate
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .allow(seq, is_final)
        });
    }

    fn send_flow(&self, flow_id: u64, payload: &[u8]) -> Result<(), SignalError> {
        if self.media_queue.stopped.load(Ordering::Acquire) {
            return Err(SignalError::Unavailable("tunnel media stopped".into()));
        }
        if payload.is_empty() || flow_id > FLOW_EPHEMERAL || payload.len() > MAX_TUNNEL_MEDIA_FRAME
        {
            return Err(SignalError::InvalidFrameLength(payload.len()));
        }
        let mut buf = Vec::with_capacity(1 + payload.len());
        buf.push(flow_id as u8);
        buf.extend_from_slice(payload);
        self.media_queue.push(flow_id, Bytes::from(buf))
    }

    fn send_expected_flow_bytes_ok(&self, expected_flow: u64, frame: Bytes) -> bool {
        if self.media_queue.stopped.load(Ordering::Acquire) {
            return false;
        }
        let Ok((flow, payload)) = decode_flow(&frame) else {
            return false;
        };
        if flow != expected_flow || payload.is_empty() || payload.len() > MAX_TUNNEL_MEDIA_FRAME {
            return false;
        }
        self.media_queue.push(flow, frame).is_ok()
    }
}

impl Drop for TunnelMediaConn {
    fn drop(&mut self) {
        if let Some(handle) = self
            .writer_task
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
    }
}

struct TunnelReliableReader {
    inner: Box<dyn ReliableReader>,
    tunnel: Arc<TunnelMediaConn>,
    writer_failed: tokio::sync::watch::Receiver<bool>,
    writer_watch_open: bool,
}

impl ReliableReader for TunnelReliableReader {
    fn read_frame<'a>(
        &'a mut self,
        dst: &'a mut Vec<u8>,
    ) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            loop {
                if self.writer_watch_open && *self.writer_failed.borrow() {
                    return Err(SignalError::Transport("tunnel writer failed".into()));
                }
                let read_res = {
                    let read_fut = self.inner.read_frame(dst);
                    tokio::pin!(read_fut);
                    loop {
                        tokio::select! {
                            biased;
                            res = self.writer_failed.changed(), if self.writer_watch_open => {
                                match res {
                                    Ok(()) if *self.writer_failed.borrow() => {
                                        return Err(SignalError::Transport("tunnel writer failed".into()));
                                    }
                                    Ok(()) => {}
                                    Err(_) => {
                                        self.writer_watch_open = false;
                                    }
                                }
                            }
                            r = &mut read_fut => break r,
                        }
                    }
                };
                read_res?;
                if !dst.is_empty() && dst[0] < 0x08 {
                    self.tunnel.handle_inbound(dst);
                    continue;
                }
                return Ok(());
            }
        })
    }
}

struct TunnelReliableWriter {
    sig_tx: mpsc::Sender<TunnelSigCmd>,
}

impl ReliableWriter for TunnelReliableWriter {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            if frame.is_empty() || frame.len() > MAX_MESSAGE_BYTES {
                return Err(SignalError::InvalidFrameLength(frame.len()));
            }
            let (ack_tx, ack_rx) = oneshot::channel();
            self.sig_tx
                .send(TunnelSigCmd::Frame {
                    bytes: Bytes::copy_from_slice(frame),
                    ack: ack_tx,
                })
                .await
                .map_err(|_| SignalError::Transport("tunnel writer closed".into()))?;
            ack_rx
                .await
                .map_err(|_| SignalError::Transport("tunnel writer closed".into()))?
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let (ack_tx, ack_rx) = oneshot::channel();
            if self
                .sig_tx
                .send(TunnelSigCmd::Close { ack: ack_tx })
                .await
                .is_ok()
            {
                let _ = ack_rx.await;
            }
        })
    }
}

/// Dials a mandatory [`ReliableLink`] and an optional [`QuicMediaConn`].
/// Returning `None` for the media connection is normal on TCP/WSS fallbacks.
pub trait Connector: Send + Sync {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>>;

    /// Dial respecting an absolute deadline. Implementations that try multiple
    /// transports override this to divide the remaining budget fairly.
    fn connect_with_deadline<'a>(
        &'a self,
        target: &'a str,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        Box::pin(async move {
            tokio::time::timeout_at(deadline, self.connect(target))
                .await
                .map_err(|_| SignalError::Timeout)?
        })
    }
}

/// Default connector: tries QUIC (`stream-sfu-v2`), then TLS/TCP (`stream-sfu-v2`),
/// then binary WSS (`/signal/v2`). Requires explicit trusted CA roots.
pub struct DefaultConnector {
    pub roots: Arc<rustls::RootCertStore>,
    pub ws_path: String,
}

impl DefaultConnector {
    pub fn new(roots: Arc<rustls::RootCertStore>) -> Self {
        Self {
            roots,
            ws_path: WS_PATH.to_string(),
        }
    }
}

fn split_budget(deadline: tokio::time::Instant, divisor: u32, cap: Duration) -> Duration {
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Duration::ZERO;
    }
    let slice = rem / divisor;
    slice.max(Duration::from_millis(250)).min(rem).min(cap)
}

impl Connector for DefaultConnector {
    fn connect<'a>(
        &'a self,
        target: &'a str,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        self.connect_with_deadline(
            target,
            tokio::time::Instant::now() + DEFAULT_CONNECT_TIMEOUT,
        )
    }

    fn connect_with_deadline<'a>(
        &'a self,
        target: &'a str,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'a, Result<(ReliableLink, Option<Arc<QuicMediaConn>>), SignalError>> {
        Box::pin(async move {
            let parsed = parse_connector_target(target, &self.ws_path)?;
            if deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .is_zero()
            {
                return Err(SignalError::Timeout);
            }
            if parsed.ws_only {
                let link = tokio::time::timeout_at(deadline, dial_ws(&parsed.ws_url, &self.roots))
                    .await
                    .map_err(|_| SignalError::Timeout)??;
                return Ok((link, None));
            }

            // Separate warm-dialing TCP from committing to TCP so lost QUIC
            // handshake packets recover on PTO instead of locking onto TCP.
            // With initial_rtt = 75 ms, quinn PTO #1/#2/#3 fire at 225 / 675 /
            // 1575 ms, so a 600 ms stagger avoids TCP contention on 1-packet
            // loss and congested links while a 1.8 s hold covers 3 PTO rounds,
            // high-RTT links, and dual-stack IPv6 stagger.
            const QUIC_TCP_STAGGER: Duration = Duration::from_millis(600);
            const QUIC_PREFER_HOLD: Duration = Duration::from_millis(1_800);
            let sock_addrs =
                interleave_addrs(resolve_addrs_hedged(&parsed.host_port, deadline).await?);
            let quic_budget = split_budget(deadline, 3, Duration::from_millis(2_500));
            let tcp_budget = split_budget(deadline, 2, Duration::from_secs(2));
            if !quic_budget.is_zero() {
                let quic_fut = tokio::time::timeout(
                    quic_budget,
                    dial_quic_addrs(&sock_addrs, &parsed.host, &self.roots),
                );
                if !tcp_budget.is_zero() {
                    let prefer_hold = QUIC_PREFER_HOLD.min(quic_budget);
                    let stagger = QUIC_TCP_STAGGER.min(prefer_hold / 2);
                    let start_tcp = || async {
                        let tcp_deadline = deadline.min(tokio::time::Instant::now() + tcp_budget);
                        tokio::time::timeout_at(
                            tcp_deadline,
                            dial_tcp_addrs(&sock_addrs, &parsed.host, &self.roots),
                        )
                        .await
                        .map_err(|_| SignalError::Timeout)?
                    };
                    match race_quic_tcp(
                        async move { quic_fut.await.map_err(|_| SignalError::Timeout)? },
                        start_tcp,
                        stagger,
                        prefer_hold,
                    )
                    .await
                    {
                        Some(DialWinner::Quic((link, media))) => return Ok((link, Some(media))),
                        Some(DialWinner::Tcp(link)) => return Ok((link, None)),
                        None => {}
                    }
                } else if let Ok(Ok((link, media))) = quic_fut.await {
                    return Ok((link, Some(media)));
                }
            } else if !tcp_budget.is_zero() {
                let tcp_deadline = deadline.min(tokio::time::Instant::now() + tcp_budget);
                if let Ok(Ok(link)) = tokio::time::timeout_at(
                    tcp_deadline,
                    dial_tcp_addrs(&sock_addrs, &parsed.host, &self.roots),
                )
                .await
                {
                    return Ok((link, None));
                }
            }

            if deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .is_zero()
            {
                return Err(SignalError::Timeout);
            }
            let link = tokio::time::timeout_at(
                deadline,
                dial_ws_addrs(&parsed.ws_url, Some(&sock_addrs), &self.roots),
            )
            .await
            .map_err(|_| SignalError::Timeout)??;
            Ok((link, None))
        })
    }
}

enum DialWinner<Q, T> {
    Quic(Q),
    Tcp(T),
}

async fn race_quic_tcp<Q, T, Fq, Ft, Fstart>(
    quic_fut: Fq,
    start_tcp: Fstart,
    stagger: Duration,
    prefer_hold: Duration,
) -> Option<DialWinner<Q, T>>
where
    Fq: Future<Output = Result<Q, SignalError>>,
    Ft: Future<Output = Result<T, SignalError>>,
    Fstart: FnOnce() -> Ft,
{
    let race_start = tokio::time::Instant::now();
    let prefer_deadline = race_start + prefer_hold.max(stagger);
    tokio::pin!(quic_fut);

    let early = tokio::select! {
        biased;
        res = &mut quic_fut => Some(res),
        _ = tokio::time::sleep(stagger) => None,
    };
    match early {
        Some(Ok(q)) => return Some(DialWinner::Quic(q)),
        Some(Err(_)) => return start_tcp().await.ok().map(DialWinner::Tcp),
        None => {}
    }

    let tcp_fut = start_tcp();
    tokio::pin!(tcp_fut);
    let prefer_sleep = tokio::time::sleep_until(prefer_deadline);
    tokio::pin!(prefer_sleep);

    let mut quic_done = false;
    let mut tcp_done = false;
    let mut prefer_expired = false;
    let mut held_tcp: Option<T> = None;

    while !quic_done || !tcp_done {
        tokio::select! {
            biased;
            q_res = &mut quic_fut, if !quic_done => {
                quic_done = true;
                match q_res {
                    Ok(q) => {
                        drop(held_tcp);
                        return Some(DialWinner::Quic(q));
                    }
                    Err(_) => {
                        if let Some(t) = held_tcp.take() {
                            return Some(DialWinner::Tcp(t));
                        }
                    }
                }
            }
            t_res = &mut tcp_fut, if !tcp_done => {
                tcp_done = true;
                if let Ok(t) = t_res {
                    if quic_done || prefer_expired {
                        return Some(DialWinner::Tcp(t));
                    }
                    held_tcp = Some(t);
                }
            }
            _ = &mut prefer_sleep, if !prefer_expired => {
                prefer_expired = true;
                if let Some(t) = held_tcp.take() {
                    return Some(DialWinner::Tcp(t));
                }
            }
        }
    }

    held_tcp.map(DialWinner::Tcp)
}

/// Build a strict TLS 1.3 client config using `ring` and explicit CA roots.
pub fn tls_client_config(
    roots: &Arc<rustls::RootCertStore>,
    alpns: &[&[u8]],
) -> Result<rustls::ClientConfig, SignalError> {
    if roots.is_empty() {
        return Err(SignalError::Tls("empty root certificate store".into()));
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| SignalError::Tls(e.to_string()))?
        .with_root_certificates(roots.clone())
        .with_no_client_auth();
    cfg.alpn_protocols = alpns.iter().map(|a| a.to_vec()).collect();
    cfg.enable_early_data = false;
    Ok(cfg)
}

struct ZeroLenCidGenerator;

impl quinn::ConnectionIdGenerator for ZeroLenCidGenerator {
    fn generate_cid(&mut self) -> quinn::ConnectionId {
        quinn::ConnectionId::new(&[])
    }
    fn cid_len(&self) -> usize {
        0
    }
    fn cid_lifetime(&self) -> Option<Duration> {
        None
    }
}

const DNS_HEDGE_DELAY: Duration = Duration::from_millis(300);

async fn hedge_lookup<T, F1, F2, Fstart>(
    first: F1,
    start_second: Fstart,
    delay: Duration,
) -> Result<T, SignalError>
where
    F1: Future<Output = Result<T, SignalError>>,
    F2: Future<Output = Result<T, SignalError>>,
    Fstart: FnOnce() -> F2,
{
    tokio::pin!(first);
    let early = tokio::select! {
        biased;
        res = &mut first => Some(res),
        _ = tokio::time::sleep(delay) => None,
    };
    if let Some(res) = early {
        return res;
    }

    let second = start_second();
    tokio::pin!(second);
    let mut first_done = false;
    let mut second_done = false;
    let mut last_err = None;
    while !first_done || !second_done {
        tokio::select! {
            res = &mut first, if !first_done => {
                first_done = true;
                match res {
                    Ok(v) => return Ok(v),
                    Err(e) => last_err = Some(e),
                }
            }
            res = &mut second, if !second_done => {
                second_done = true;
                match res {
                    Ok(v) => return Ok(v),
                    Err(e) => last_err = Some(e),
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| SignalError::Transport("DNS lookup failed".into())))
}

async fn resolve_addrs_hedged(
    addr: &str,
    deadline: tokio::time::Instant,
) -> Result<Vec<SocketAddr>, SignalError> {
    if let Ok(sock) = addr.parse::<SocketAddr>() {
        return Ok(vec![sock]);
    }
    tokio::time::timeout_at(
        deadline,
        hedge_lookup(resolve_addrs(addr), || resolve_addrs(addr), DNS_HEDGE_DELAY),
    )
    .await
    .map_err(|_| SignalError::Timeout)?
}

async fn resolve_addrs(addr: &str) -> Result<Vec<SocketAddr>, SignalError> {
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(addr)
        .await
        .map_err(|e| SignalError::Transport(e.to_string()))?
        .collect();
    if addrs.is_empty() {
        return Err(SignalError::Transport(format!(
            "no address resolved for {addr}"
        )));
    }
    Ok(addrs)
}

fn interleave_addrs(addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
    if addrs.len() <= 1 {
        return addrs;
    }
    let first_v6 = addrs[0].is_ipv6();
    let mut primary = Vec::new();
    let mut secondary = Vec::new();
    for addr in addrs {
        if addr.is_ipv6() == first_v6 {
            primary.push(addr);
        } else {
            secondary.push(addr);
        }
    }
    let mut out = Vec::with_capacity(MAX_HAPPY_EYEBALLS_ADDRS.min(primary.len() + secondary.len()));
    let mut i = 0usize;
    while out.len() < MAX_HAPPY_EYEBALLS_ADDRS && (i < primary.len() || i < secondary.len()) {
        if i < primary.len() {
            out.push(primary[i]);
        }
        if out.len() < MAX_HAPPY_EYEBALLS_ADDRS && i < secondary.len() {
            out.push(secondary[i]);
        }
        i += 1;
    }
    out
}

async fn dial_quic_one(
    sock_addr: SocketAddr,
    server_name: String,
    client_cfg: quinn::ClientConfig,
) -> Result<(ReliableLink, Arc<QuicMediaConn>), SignalError> {
    let bind: SocketAddr = if sock_addr.is_ipv4() {
        "0.0.0.0:0".parse().unwrap()
    } else {
        "[::]:0".parse().unwrap()
    };
    let mut ep_cfg = quinn::EndpointConfig::default();
    ep_cfg.cid_generator(|| Box::new(ZeroLenCidGenerator));
    let sock =
        std::net::UdpSocket::bind(bind).map_err(|e| SignalError::Transport(e.to_string()))?;
    let rt = quinn::default_runtime()
        .ok_or_else(|| SignalError::Transport("no QUIC async runtime".into()))?;
    let mut endpoint = quinn::Endpoint::new(ep_cfg, None, sock, rt)
        .map_err(|e| SignalError::Transport(e.to_string()))?;
    endpoint.set_default_client_config(client_cfg);

    let conn = endpoint
        .connect(sock_addr, &server_name)
        .map_err(|e| SignalError::Transport(e.to_string()))?
        .await
        .map_err(|e| SignalError::Transport(e.to_string()))?;
    if conn.max_datagram_size().is_none() {
        conn.close(1u32.into(), b"no datagrams");
        return Err(SignalError::Transport(
            "peer does not support QUIC datagrams".into(),
        ));
    }
    let (send, recv) = conn.open_bi().await.map_err(|e| {
        conn.close(1u32.into(), b"open stream failed");
        SignalError::Transport(e.to_string())
    })?;
    let media = QuicMediaConn::new(conn.clone());
    let link = ReliableLink {
        transport: "quic",
        reader: Box::new(VarintAsyncReader::new(recv)),
        writer: Box::new(QuicStreamWriter::new(send, conn)),
    };
    Ok((link, media))
}

/// Dial a QUIC connection with ALPN `stream-sfu-v2`, datagrams enabled, and one
/// bidirectional control stream (stream 0). Uses RFC 8305 Happy Eyeballs
/// interleaving and staggering so dual-stack hostnames (e.g. `localhost` ->
/// `[::1, 127.0.0.1]`) connect quickly when only one address family is reachable.
pub async fn dial_quic(
    addr: &str,
    server_name: &str,
    roots: &Arc<rustls::RootCertStore>,
) -> Result<(ReliableLink, Arc<QuicMediaConn>), SignalError> {
    let sock_addrs = interleave_addrs(resolve_addrs(addr).await?);
    dial_quic_addrs(&sock_addrs, server_name, roots).await
}

async fn dial_quic_addrs(
    sock_addrs: &[SocketAddr],
    server_name: &str,
    roots: &Arc<rustls::RootCertStore>,
) -> Result<(ReliableLink, Arc<QuicMediaConn>), SignalError> {
    let rustls_cfg = tls_client_config(roots, &[ALPN])?;
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(rustls_cfg)
        .map_err(|e| SignalError::Tls(e.to_string()))?;
    let mut client_cfg = quinn::ClientConfig::new(Arc::new(crypto));
    let mut tc = quinn::TransportConfig::default();
    // initial_rtt = 75 ms sets RFC 9002 PTO #1 to 225 ms and PTO #2 to 450 ms,
    // allowing two handshake recovery rounds inside the 1.2 s preference window.
    tc.initial_rtt(Duration::from_millis(75));
    tc.keep_alive_interval(Some(Duration::from_secs(5)));
    tc.max_idle_timeout(Some(Duration::from_secs(15).try_into().unwrap()));
    tc.datagram_receive_buffer_size(Some(256 * 1024));
    tc.datagram_send_buffer_size(16 * 1024);
    tc.max_concurrent_uni_streams((crate::MAX_INCOMING_UNI_STREAMS as u32).into());
    client_cfg.transport_config(Arc::new(tc));

    if sock_addrs.len() == 1 {
        return dial_quic_one(sock_addrs[0], server_name.to_string(), client_cfg).await;
    }

    let mut set = tokio::task::JoinSet::new();
    let mut next_idx = 0usize;
    let mut last_err = None;

    set.spawn(dial_quic_one(
        sock_addrs[next_idx],
        server_name.to_string(),
        client_cfg.clone(),
    ));
    next_idx += 1;

    while next_idx < sock_addrs.len() {
        tokio::select! {
            res = set.join_next() => match res {
                Some(Ok(Ok(v))) => {
                    set.abort_all();
                    return Ok(v);
                }
                Some(Ok(Err(e))) => {
                    last_err = Some(e);
                }
                Some(Err(e)) => {
                    last_err = Some(SignalError::Transport(e.to_string()));
                }
                None => {}
            },
            _ = tokio::time::sleep(HAPPY_EYEBALLS_DELAY) => {}
        }
        set.spawn(dial_quic_one(
            sock_addrs[next_idx],
            server_name.to_string(),
            client_cfg.clone(),
        ));
        next_idx += 1;
    }

    while let Some(res) = set.join_next().await {
        match res {
            Ok(Ok(v)) => {
                set.abort_all();
                return Ok(v);
            }
            Ok(Err(e)) => last_err = Some(e),
            Err(e) => last_err = Some(SignalError::Transport(e.to_string())),
        }
    }
    Err(last_err.unwrap_or_else(|| SignalError::Transport("QUIC dial failed".into())))
}

async fn dial_tcp_one(sock_addr: SocketAddr) -> Result<TcpStream, SignalError> {
    let tcp = TcpStream::connect(sock_addr)
        .await
        .map_err(|e| SignalError::Transport(e.to_string()))?;
    let _ = tcp.set_nodelay(true);
    let _ = detect_dead_peer(&tcp);
    Ok(tcp)
}

/// Fail a TCP connection whose path died silently: active unacknowledged writes time out
/// in about 5 s on Linux/Android (`TCP_USER_TIMEOUT`), and idle links fail in about 10 s
/// on Linux/Android (where `TCP_USER_TIMEOUT` caps unanswered keepalive probes after the
/// 5 s idle timer) or about 15 s on macOS/iOS (5 s idle, 5 s interval, 2 retries).
fn detect_dead_peer(tcp: &TcpStream) -> std::io::Result<()> {
    let sock = socket2::SockRef::from(tcp);
    sock.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(5))
            .with_interval(Duration::from_secs(5))
            .with_retries(2),
    )?;
    // On Linux/Android, TCP_USER_TIMEOUT fires both for unacknowledged writes (~5 s) and
    // for unanswered keepalive probes (~10 s total including the 5 s idle period).
    #[cfg(any(target_os = "android", target_os = "linux"))]
    sock.set_tcp_user_timeout(Some(Duration::from_secs(5)))?;
    Ok(())
}

async fn dial_tcp_happy_eyeballs_addrs(
    sock_addrs: &[SocketAddr],
) -> Result<TcpStream, SignalError> {
    if sock_addrs.len() == 1 {
        return dial_tcp_one(sock_addrs[0]).await;
    }

    let mut set = tokio::task::JoinSet::new();
    let mut next_idx = 0usize;
    let mut last_err = None;

    set.spawn(dial_tcp_one(sock_addrs[next_idx]));
    next_idx += 1;

    while next_idx < sock_addrs.len() {
        tokio::select! {
            res = set.join_next() => match res {
                Some(Ok(Ok(tcp))) => {
                    set.abort_all();
                    return Ok(tcp);
                }
                Some(Ok(Err(e))) => {
                    last_err = Some(e);
                }
                Some(Err(e)) => {
                    last_err = Some(SignalError::Transport(e.to_string()));
                }
                None => {}
            },
            _ = tokio::time::sleep(HAPPY_EYEBALLS_DELAY) => {}
        }
        set.spawn(dial_tcp_one(sock_addrs[next_idx]));
        next_idx += 1;
    }

    while let Some(res) = set.join_next().await {
        match res {
            Ok(Ok(tcp)) => {
                set.abort_all();
                return Ok(tcp);
            }
            Ok(Err(e)) => last_err = Some(e),
            Err(e) => last_err = Some(SignalError::Transport(e.to_string())),
        }
    }
    Err(last_err.unwrap_or_else(|| SignalError::Transport("TCP dial failed".into())))
}

/// Dial a TLS/TCP connection with ALPN `stream-sfu-v2` and varint framing.
pub async fn dial_tcp(
    addr: &str,
    server_name: &str,
    roots: &Arc<rustls::RootCertStore>,
) -> Result<ReliableLink, SignalError> {
    let sock_addrs = interleave_addrs(resolve_addrs(addr).await?);
    dial_tcp_addrs(&sock_addrs, server_name, roots).await
}

async fn dial_tcp_addrs(
    sock_addrs: &[SocketAddr],
    server_name: &str,
    roots: &Arc<rustls::RootCertStore>,
) -> Result<ReliableLink, SignalError> {
    let cfg = tls_client_config(roots, &[ALPN])?;
    let connector = TlsConnector::from(Arc::new(cfg));
    let name = rustls::pki_types::ServerName::try_from(server_name.to_string())
        .map_err(|e| SignalError::Tls(e.to_string()))?;
    let tcp = dial_tcp_happy_eyeballs_addrs(sock_addrs).await?;
    let stream = connector
        .connect(name, tcp)
        .await
        .map_err(|e| SignalError::Tls(e.to_string()))?;
    if stream.get_ref().1.alpn_protocol() != Some(ALPN) {
        return Err(SignalError::Tls(format!(
            "server negotiated unexpected ALPN {:?}",
            stream.get_ref().1.alpn_protocol()
        )));
    }
    let (rd, wr) = tokio::io::split(stream);
    Ok(ReliableLink {
        transport: "tcp",
        reader: Box::new(VarintAsyncReader::new(rd)),
        writer: Box::new(VarintAsyncWriter::new(wr)),
    })
}

/// Dial a binary WebSocket (`wss://` or explicit `ws://`) Signal v2 connection.
pub async fn dial_ws(
    url: &str,
    roots: &Arc<rustls::RootCertStore>,
) -> Result<ReliableLink, SignalError> {
    dial_ws_addrs(url, None, roots).await
}

enum WsIo {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl AsyncRead for WsIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> core::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WsIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
        buf: &[u8],
    ) -> core::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

async fn dial_ws_addrs(
    url: &str,
    sock_addrs: Option<&[SocketAddr]>,
    roots: &Arc<rustls::RootCertStore>,
) -> Result<ReliableLink, SignalError> {
    let req = url
        .into_client_request()
        .map_err(|e| SignalError::Transport(e.to_string()))?;
    let is_ws = match req.uri().scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("ws") => true,
        Some(s) if s.eq_ignore_ascii_case("wss") => false,
        _ => {
            return Err(SignalError::Transport(format!(
                "unsupported WebSocket URL scheme: {url}"
            )));
        }
    };
    let host = req
        .uri()
        .host()
        .ok_or_else(|| SignalError::Transport(format!("WebSocket URL missing host: {url}")))?;
    let port = req.uri().port_u16().unwrap_or(if is_ws { 80 } else { 443 });
    let dial_addr = format!("{host}:{port}");
    let ws_cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_MESSAGE_BYTES));
    let tcp = match sock_addrs {
        Some(addrs) => dial_tcp_happy_eyeballs_addrs(addrs).await?,
        None => {
            let addrs = interleave_addrs(resolve_addrs(&dial_addr).await?);
            dial_tcp_happy_eyeballs_addrs(&addrs).await?
        }
    };
    let ws_io = if is_ws {
        WsIo::Plain(tcp)
    } else {
        let tls_cfg = tls_client_config(roots, &[b"http/1.1"])?;
        let server_name =
            rustls::pki_types::ServerName::try_from(strip_ipv6_brackets(host).to_string())
                .map_err(|e| SignalError::Tls(e.to_string()))?;
        let tls = TlsConnector::from(Arc::new(tls_cfg))
            .connect(server_name, tcp)
            .await
            .map_err(|e| SignalError::Transport(e.to_string()))?;
        WsIo::Tls(Box::new(tls))
    };
    let (ws, _) = tokio_tungstenite::client_async_with_config(req, ws_io, Some(ws_cfg))
        .await
        .map_err(|e| SignalError::Transport(e.to_string()))?;
    let (wr, rd) = ws.split();
    let wr = Arc::new(tokio::sync::Mutex::new(WsSinkState {
        sink: wr,
        poisoned: false,
    }));
    Ok(ReliableLink {
        transport: "ws",
        reader: Box::new(WsReader {
            rd,
            wr: Arc::clone(&wr),
            ctrl_limiter: ControlRateLimiter::new(),
        }),
        writer: Box::new(WsWriter { wr }),
    })
}

// -----------------------------------------------------------------------------
// Concrete stream adapters
// -----------------------------------------------------------------------------

struct QuicStreamWriter {
    inner: VarintAsyncWriter<quinn::SendStream>,
    conn: quinn::Connection,
    closed: bool,
}

impl QuicStreamWriter {
    fn new(send: quinn::SendStream, conn: quinn::Connection) -> Self {
        Self {
            inner: VarintAsyncWriter::new(send),
            conn,
            closed: false,
        }
    }
}

impl Drop for QuicStreamWriter {
    fn drop(&mut self) {
        if !self.closed {
            let _ = self.inner.inner_mut().reset(0u32.into());
            self.conn.close(0u32.into(), b"cancelled");
        }
    }
}

impl ReliableWriter for QuicStreamWriter {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        self.inner.write_frame(frame)
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.closed = true;
            let _ = self.inner.inner_mut().finish();
            self.conn.close(0u32.into(), b"closed");
        })
    }
}

struct VarintAsyncReader<R> {
    rd: R,
    framer: VarintFrameReader,
    scratch: Vec<u8>,
}

impl<R> VarintAsyncReader<R> {
    fn new(rd: R) -> Self {
        Self {
            rd,
            framer: VarintFrameReader::new(),
            scratch: vec![0u8; RX_CHUNK_SIZE],
        }
    }
}

impl<R: AsyncRead + Unpin + Send> ReliableReader for VarintAsyncReader<R> {
    fn read_frame<'a>(
        &'a mut self,
        dst: &'a mut Vec<u8>,
    ) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            loop {
                if self.framer.next_frame_into(dst)? {
                    return Ok(());
                }
                match self.rd.read(&mut self.scratch).await {
                    Ok(0) => return Err(SignalError::Eof),
                    Ok(n) => self.framer.try_push(&self.scratch[..n])?,
                    Err(e) => return Err(SignalError::Transport(e.to_string())),
                }
            }
        })
    }
}

struct VarintAsyncWriter<W> {
    wr: W,
    tx_buf: Vec<u8>,
    dirty: bool,
}

impl<W> VarintAsyncWriter<W> {
    fn new(wr: W) -> Self {
        Self {
            wr,
            tx_buf: Vec::with_capacity(512),
            dirty: false,
        }
    }

    fn inner_mut(&mut self) -> &mut W {
        &mut self.wr
    }
}

impl<W: AsyncWrite + Unpin + Send> ReliableWriter for VarintAsyncWriter<W> {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            if self.dirty {
                return Err(SignalError::Transport(
                    "writer invalidated by interrupted write".into(),
                ));
            }
            write_varint_frame_into(frame, &mut self.tx_buf)?;
            self.dirty = true;
            let res = tokio::time::timeout(WRITE_TIMEOUT, async {
                self.wr.write_all(&self.tx_buf).await?;
                self.wr.flush().await
            })
            .await
            .map_err(|_| SignalError::Timeout)?
            .map_err(|e| SignalError::Transport(e.to_string()));
            if res.is_ok() {
                self.dirty = false;
            }
            if self.tx_buf.capacity() > MAX_RETAINED_BUF {
                self.tx_buf = Vec::with_capacity(512);
            }
            res
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let _ = self.wr.shutdown().await;
        })
    }
}

type WsStream = tokio_tungstenite::WebSocketStream<WsIo>;
type WsSink = futures_util::stream::SplitSink<WsStream, Message>;
type WsSource = futures_util::stream::SplitStream<WsStream>;

struct WsSinkState {
    sink: WsSink,
    poisoned: bool,
}

struct ControlRateLimiter {
    window_start: tokio::time::Instant,
    count: usize,
}

impl ControlRateLimiter {
    fn new() -> Self {
        Self {
            window_start: tokio::time::Instant::now(),
            count: 0,
        }
    }

    fn allow(&mut self) -> bool {
        self.allow_at(tokio::time::Instant::now())
    }

    fn allow_at(&mut self, now: tokio::time::Instant) -> bool {
        if now.duration_since(self.window_start) >= WS_CONTROL_WINDOW {
            self.window_start = now;
            self.count = 0;
        }
        self.count += 1;
        self.count <= MAX_WS_CONTROL_PER_WINDOW
    }
}

struct WsReader {
    rd: WsSource,
    wr: Arc<tokio::sync::Mutex<WsSinkState>>,
    ctrl_limiter: ControlRateLimiter,
}

impl ReliableReader for WsReader {
    fn read_frame<'a>(
        &'a mut self,
        dst: &'a mut Vec<u8>,
    ) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            loop {
                match self.rd.next().await {
                    Some(Ok(Message::Binary(b))) => {
                        if b.is_empty() || b.len() > MAX_MESSAGE_BYTES {
                            return Err(SignalError::InvalidFrameLength(b.len()));
                        }
                        dst.clear();
                        dst.extend_from_slice(&b);
                        return Ok(());
                    }
                    Some(Ok(Message::Ping(p))) => {
                        if !self.ctrl_limiter.allow() {
                            return Err(SignalError::Transport(
                                "ws control frame rate exceeded".into(),
                            ));
                        }
                        let mut w = self.wr.lock().await;
                        if !w.poisoned {
                            let res =
                                tokio::time::timeout(WRITE_TIMEOUT, w.sink.send(Message::Pong(p)))
                                    .await;
                            if !matches!(res, Ok(Ok(()))) {
                                w.poisoned = true;
                            }
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        if !self.ctrl_limiter.allow() {
                            return Err(SignalError::Transport(
                                "ws control frame rate exceeded".into(),
                            ));
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => return Err(SignalError::Eof),
                    Some(Ok(other)) => {
                        let (kind, len) = match &other {
                            Message::Text(t) => ("Text", t.len()),
                            Message::Binary(b) => ("Binary", b.len()),
                            Message::Ping(p) => ("Ping", p.len()),
                            Message::Pong(p) => ("Pong", p.len()),
                            Message::Close(_) => ("Close", 0),
                            Message::Frame(f) => ("Frame", f.payload().len()),
                        };
                        return Err(SignalError::Transport(format!(
                            "unexpected ws message {kind} ({len} bytes)"
                        )));
                    }
                    Some(Err(e)) => return Err(SignalError::Transport(e.to_string())),
                }
            }
        })
    }
}

struct WsWriter {
    wr: Arc<tokio::sync::Mutex<WsSinkState>>,
}

impl ReliableWriter for WsWriter {
    fn write_frame<'a>(&'a mut self, frame: &'a [u8]) -> BoxFuture<'a, Result<(), SignalError>> {
        Box::pin(async move {
            if frame.is_empty() || frame.len() > MAX_MESSAGE_BYTES {
                return Err(SignalError::InvalidFrameLength(frame.len()));
            }
            let mut w = self.wr.lock().await;
            if w.poisoned {
                return Err(SignalError::Transport(
                    "ws writer invalidated by interrupted write".into(),
                ));
            }
            w.poisoned = true;
            let res = tokio::time::timeout(
                WRITE_TIMEOUT,
                w.sink.send(Message::Binary(Bytes::copy_from_slice(frame))),
            )
            .await
            .map_err(|_| SignalError::Timeout)?
            .map_err(|e| SignalError::Transport(e.to_string()));
            if res.is_ok() {
                w.poisoned = false;
            }
            res
        })
    }

    fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut w = self.wr.lock().await;
            let _ = tokio::time::timeout(WRITE_TIMEOUT, w.sink.close()).await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dial_ws_maps_transient_tls_handshake_failure_to_transport() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            if let Ok((sock, _)) = listener.accept().await {
                drop(sock);
            }
        });
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();
        let err = dial_ws(&format!("wss://{addr}/signal/v2"), &Arc::new(roots))
            .await
            .err()
            .expect("closed peer must fail TLS handshake");
        accept.await.unwrap();
        assert!(
            matches!(err, SignalError::Transport(_)),
            "expected retryable SignalError::Transport, got {err:?}"
        );
    }

    #[tokio::test]
    async fn dial_ws_rejects_non_ws_schemes_and_strips_ipv6_brackets() {
        let roots = Arc::new(rustls::RootCertStore::empty());
        let err = dial_ws("https://example.com/signal/v2", &roots)
            .await
            .err()
            .expect("https scheme must be rejected");
        assert!(
            matches!(err, SignalError::Transport(ref m) if m.contains("unsupported WebSocket URL scheme"))
        );
        assert_eq!(strip_ipv6_brackets("[::1]"), "::1");
        assert_eq!(strip_ipv6_brackets("example.com"), "example.com");
        assert_eq!(strip_ipv6_brackets("[::1"), "[::1");
    }

    #[tokio::test(start_paused = true)]
    async fn stats_refill_preserves_partial_intervals() {
        let mut gate = StatsGate::new();
        for seq in 1..=4 {
            assert!(gate.allow(seq, false));
        }
        tokio::time::advance(Duration::from_millis(1500)).await;
        assert!(gate.allow(5, false));
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(gate.allow(6, false));
    }

    #[test]
    fn interleave_addrs_alternates_and_caps() {
        let a = |s: &str| s.parse::<SocketAddr>().unwrap();

        // Preserves initial family (IPv6 first) and alternates v6/v4, capping at 4.
        let out = interleave_addrs(vec![
            a("[::1]:443"),
            a("[::2]:443"),
            a("[::3]:443"),
            a("127.0.0.1:443"),
            a("127.0.0.2:443"),
        ]);
        assert_eq!(
            out,
            vec![
                a("[::1]:443"),
                a("127.0.0.1:443"),
                a("[::2]:443"),
                a("127.0.0.2:443"),
            ]
        );

        // Preserves initial family (IPv4 first).
        let out = interleave_addrs(vec![a("127.0.0.1:443"), a("127.0.0.2:443"), a("[::1]:443")]);
        assert_eq!(
            out,
            vec![a("127.0.0.1:443"), a("[::1]:443"), a("127.0.0.2:443")]
        );

        // Single-family list keeps order and caps at 4.
        let out = interleave_addrs(vec![
            a("127.0.0.1:443"),
            a("127.0.0.2:443"),
            a("127.0.0.3:443"),
            a("127.0.0.4:443"),
            a("127.0.0.5:443"),
        ]);
        assert_eq!(
            out,
            vec![
                a("127.0.0.1:443"),
                a("127.0.0.2:443"),
                a("127.0.0.3:443"),
                a("127.0.0.4:443"),
            ]
        );
    }

    #[tokio::test]
    async fn ws_control_rate_limiter_allows_periodic_and_blocks_burst() {
        let mut rl = ControlRateLimiter::new();
        let base = rl.window_start;
        // 17 periodic pings spaced 100ms apart (1.6s total) are allowed across windows.
        for i in 0..17u64 {
            assert!(rl.allow_at(base + Duration::from_millis(i * 100)));
        }
        // In a fresh window, a burst of 17 pings rejects the 17th immediately.
        let burst_start = base + Duration::from_secs(3);
        for _ in 0..MAX_WS_CONTROL_PER_WINDOW {
            assert!(rl.allow_at(burst_start));
        }
        assert!(!rl.allow_at(burst_start));
    }

    #[tokio::test]
    async fn tunnel_writer_strictly_prioritizes_signaling_and_drops_overflow_media() {
        struct GatedWriter {
            gate: Arc<tokio::sync::Notify>,
            first_started: Arc<tokio::sync::Notify>,
            first: bool,
            written: Arc<Mutex<Vec<Vec<u8>>>>,
            closed: Arc<AtomicBool>,
        }
        impl ReliableWriter for GatedWriter {
            fn write_frame<'a>(
                &'a mut self,
                frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                let frame = frame.to_vec();
                Box::pin(async move {
                    if self.first {
                        self.first = false;
                        self.first_started.notify_one();
                        self.gate.notified().await;
                    }
                    self.written.lock().unwrap().push(frame);
                    Ok(())
                })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async move {
                    self.closed.store(true, Ordering::Release);
                })
            }
        }
        struct NopReader;
        impl ReliableReader for NopReader {
            fn read_frame<'a>(
                &'a mut self,
                _dst: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Err(SignalError::Eof) })
            }
        }

        let gate = Arc::new(tokio::sync::Notify::new());
        let first_started = Arc::new(tokio::sync::Notify::new());
        let written = Arc::new(Mutex::new(Vec::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let (mut link, tunnel) = TunnelMediaConn::wrap(ReliableLink {
            transport: "tcp",
            reader: Box::new(NopReader),
            writer: Box::new(GatedWriter {
                gate: Arc::clone(&gate),
                first_started: Arc::clone(&first_started),
                first: true,
                written: Arc::clone(&written),
                closed: Arc::clone(&closed),
            }),
        });
        assert_eq!(tunnel.max_datagram_size(), Some(MAX_TUNNEL_MEDIA_FRAME));

        // First RTP frame enters the gated writer and pauses.
        let mut rtp = [0x80u8; 16];
        rtp[8] = 1;
        assert!(tunnel.send_rtp(&rtp));
        first_started.notified().await;

        // Fill the bounded media queue (cap 64); sending a 65th RTP evicts the oldest
        // queued RTP instead of blocking or rejecting.
        for i in 0..TUNNEL_MEDIA_QUEUE_CAP {
            rtp[8] = (i + 2) as u8;
            assert!(tunnel.send_rtp(&rtp));
        }
        rtp[8] = (TUNNEL_MEDIA_QUEUE_CAP + 2) as u8;
        assert!(tunnel.send_rtp(&rtp));

        // Enqueue a signaling frame while all 64 media slots are queued.
        let sig_frame = vec![0x0au8, 0x02, 0x08, 0x01];
        let sig_task = tokio::spawn({
            let sig = sig_frame.clone();
            async move {
                link.writer.write_frame(&sig).await.unwrap();
                link.writer.close().await;
            }
        });
        tokio::task::yield_now().await;
        gate.notify_one();
        tokio::time::timeout(Duration::from_secs(2), sig_task)
            .await
            .unwrap()
            .unwrap();

        let got = written.lock().unwrap();
        assert!(got.len() >= 2);
        // Frame 0 was the in-flight RTP frame; frame 1 MUST be the signaling frame.
        assert_eq!(got[0][0], FLOW_RTP as u8);
        assert_eq!(got[1], sig_frame);
        assert!(closed.load(Ordering::Acquire));
        tunnel.close();
    }

    #[test]
    fn pre_sink_uni_frames_drain_fifo_on_set_sink() {
        struct Recv(Arc<Mutex<Vec<Vec<u8>>>>);
        impl MediaSink for Recv {
            fn on_uni_frame(&self, frame: &[u8]) {
                self.0.lock().unwrap().push(frame.to_vec());
            }
        }
        let slot = Arc::new(Mutex::new(SinkSlot {
            sink: None,
            generation: 0,
            pre_sink_uni: VecDeque::new(),
        }));
        {
            let mut g = slot.lock().unwrap();
            g.pre_sink_uni.push_back(vec![0x25, 1]);
            g.pre_sink_uni.push_back(vec![0x25, 2]);
        }
        let got = Arc::new(Mutex::new(Vec::new()));
        let sink: Arc<dyn MediaSink> = Arc::new(Recv(Arc::clone(&got)));
        set_sink_slot(&slot, Some(sink), 1);
        assert_eq!(*got.lock().unwrap(), vec![vec![0x25, 1], vec![0x25, 2]]);
        assert!(slot.lock().unwrap().pre_sink_uni.is_empty());
    }

    #[test]
    fn stats_gate_allows_only_one_final_bypass_and_uses_1s_refill() {
        assert_eq!(STATS_REFILL_INTERVAL, Duration::from_millis(1000));
        let mut gate = StatsGate::new();
        for seq in 1..=STATS_BUCKET_CAP {
            assert!(gate.allow(seq, false));
        }
        assert!(!gate.allow(5, false));
        // First final bypasses empty bucket once.
        assert!(gate.allow(6, true));
        // Subsequent final frames must obey the empty bucket.
        assert!(!gate.allow(7, true));
    }

    #[test]
    fn tunnel_inbound_rejects_oversized_rtcp_frame() {
        struct CountingSink(Arc<Mutex<usize>>);
        impl MediaSink for CountingSink {
            fn on_rtcp_with_gen(&self, _gen: u32, _pkt: &[u8]) {
                *self.0.lock().unwrap() += 1;
            }
        }
        struct NopReader;
        impl ReliableReader for NopReader {
            fn read_frame<'a>(
                &'a mut self,
                _dst: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Err(SignalError::Eof) })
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
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (_link, tunnel) = TunnelMediaConn::wrap(ReliableLink {
                transport: "tcp",
                reader: Box::new(NopReader),
                writer: Box::new(NopWriter),
            });
            let count = Arc::new(Mutex::new(0usize));
            tunnel.set_sink(Some(Arc::new(CountingSink(Arc::clone(&count)))), 1);

            let mut oversized = vec![0u8; 1 + MAX_TUNNEL_MEDIA_FRAME + 1];
            oversized[0] = FLOW_RTCP as u8;
            oversized[1] = 0x80; // valid RTCP version bits
            tunnel.handle_inbound(&oversized);
            assert_eq!(*count.lock().unwrap(), 0);

            let mut valid = vec![0u8; 1 + 8];
            valid[0] = FLOW_RTCP as u8;
            valid[1] = 0x80;
            tunnel.handle_inbound(&valid);
            assert_eq!(*count.lock().unwrap(), 1);
            tunnel.close();
        });
    }

    #[tokio::test]
    async fn dialed_tcp_sockets_detect_a_dead_peer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp = dial_tcp_one(listener.local_addr().unwrap()).await.unwrap();
        let sock = socket2::SockRef::from(&tcp);
        assert!(sock.keepalive().unwrap());
        assert_eq!(sock.tcp_keepalive_time().unwrap(), Duration::from_secs(5));
        assert_eq!(
            sock.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(sock.tcp_keepalive_retries().unwrap(), 2);
        #[cfg(any(target_os = "android", target_os = "linux"))]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            Some(Duration::from_secs(5))
        );
    }

    #[tokio::test]
    async fn tunnel_writer_media_failure_unblocks_reader() {
        struct HangingReader {
            parked: Arc<tokio::sync::Notify>,
        }
        impl ReliableReader for HangingReader {
            fn read_frame<'a>(
                &'a mut self,
                _dst: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                let parked = Arc::clone(&self.parked);
                Box::pin(async move {
                    parked.notify_one();
                    std::future::pending().await
                })
            }
        }
        struct FailingWriter;
        impl ReliableWriter for FailingWriter {
            fn write_frame<'a>(
                &'a mut self,
                _frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(async { Err(SignalError::Transport("write stalled".into())) })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }
        let parked = Arc::new(tokio::sync::Notify::new());
        let (mut link, tunnel) = TunnelMediaConn::wrap(ReliableLink {
            transport: "tcp",
            reader: Box::new(HangingReader {
                parked: Arc::clone(&parked),
            }),
            writer: Box::new(FailingWriter),
        });
        let read_task = tokio::spawn(async move {
            let mut dst = Vec::new();
            link.reader.read_frame(&mut dst).await
        });
        parked.notified().await;
        assert!(tunnel.send_rtp(&[0x80; 12]));
        let res = tokio::time::timeout(Duration::from_millis(250), read_task)
            .await
            .expect("reader must unblock promptly when media write fails")
            .unwrap();
        assert!(res.is_err());
        tunnel.close();
    }

    #[tokio::test(start_paused = true)]
    async fn tunnel_media_queue_prioritizes_control_and_drops_stale_rtp() {
        struct HangingReader;
        impl ReliableReader for HangingReader {
            fn read_frame<'a>(
                &'a mut self,
                _dst: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(std::future::pending())
            }
        }
        struct GateWriter {
            gate: Arc<tokio::sync::Notify>,
            started: Arc<tokio::sync::Notify>,
            written: Arc<Mutex<Vec<Vec<u8>>>>,
            written_notify: Arc<tokio::sync::Notify>,
        }
        impl ReliableWriter for GateWriter {
            fn write_frame<'a>(
                &'a mut self,
                frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                let data = frame.to_vec();
                let gate = Arc::clone(&self.gate);
                let started = Arc::clone(&self.started);
                let written = Arc::clone(&self.written);
                let written_notify = Arc::clone(&self.written_notify);
                Box::pin(async move {
                    if data[0] == 0x10 {
                        started.notify_one();
                        gate.notified().await;
                    }
                    written.lock().unwrap().push(data);
                    written_notify.notify_waiters();
                    Ok(())
                })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }

        // Part 1: immediate ordering checks that RTCP and stats drain before queued RTP.
        {
            let gate = Arc::new(tokio::sync::Notify::new());
            let started = Arc::new(tokio::sync::Notify::new());
            let written = Arc::new(Mutex::new(Vec::new()));
            let written_notify = Arc::new(tokio::sync::Notify::new());
            let (mut link, tunnel) = TunnelMediaConn::wrap(ReliableLink {
                transport: "tcp",
                reader: Box::new(HangingReader),
                writer: Box::new(GateWriter {
                    gate: Arc::clone(&gate),
                    started: Arc::clone(&started),
                    written: Arc::clone(&written),
                    written_notify: Arc::clone(&written_notify),
                }),
            });
            let sig_task = tokio::spawn(async move {
                link.writer.write_frame(&[0x10, 0x01]).await.unwrap();
            });
            started.notified().await;
            for i in 0..4u8 {
                let mut pkt = [0x80u8; 12];
                pkt[11] = i;
                assert!(tunnel.send_rtp(&pkt));
            }
            assert!(tunnel.send_rtcp(&[0x80; 8]));
            assert!(tunnel
                .send_stats(1, false, &[], AudioHealthStats::default())
                .is_ok());
            gate.notify_one();
            sig_task.await.unwrap();

            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let notified = written_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    {
                        let snap = written.lock().unwrap();
                        if snap.len() >= 7 {
                            assert_eq!(snap[0][0], 0x10);
                            assert_eq!(snap[1][0], FLOW_RTCP as u8);
                            assert_eq!(snap[2][0], FLOW_STATS as u8);
                            assert_eq!(snap[3][0], FLOW_RTP as u8);
                            break;
                        }
                    }
                    notified.await;
                }
            })
            .await
            .expect("frames did not drain");
            tunnel.close();
        }

        // Part 2: aged RTP is dropped while queued control frames survive eviction and drain.
        let gate = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let written = Arc::new(Mutex::new(Vec::new()));
        let written_notify = Arc::new(tokio::sync::Notify::new());
        let (mut link, tunnel) = TunnelMediaConn::wrap(ReliableLink {
            transport: "tcp",
            reader: Box::new(HangingReader),
            writer: Box::new(GateWriter {
                gate: Arc::clone(&gate),
                started: Arc::clone(&started),
                written: Arc::clone(&written),
                written_notify: Arc::clone(&written_notify),
            }),
        });
        let sig_task = tokio::spawn(async move {
            link.writer.write_frame(&[0x10, 0x01]).await.unwrap();
        });
        started.notified().await;

        for i in 0..TUNNEL_MEDIA_QUEUE_CAP {
            let mut pkt = [0x80u8; 12];
            pkt[11] = i as u8;
            assert!(tunnel.send_rtp(&pkt));
        }
        assert!(tunnel.send_rtcp(&[0x80; 8]));
        assert!(tunnel
            .send_stats(1, false, &[], AudioHealthStats::default())
            .is_ok());

        tokio::time::advance(TUNNEL_MAX_RTP_AGE + Duration::from_millis(30)).await;
        gate.notify_one();
        sig_task.await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let notified = written_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let snap = written.lock().unwrap();
                    let got_rtcp = snap.iter().any(|f| f[0] == FLOW_RTCP as u8);
                    let got_stats = snap.iter().any(|f| f[0] == FLOW_STATS as u8);
                    if got_rtcp && got_stats {
                        let rtp_count = snap.iter().filter(|f| f[0] == FLOW_RTP as u8).count();
                        assert_eq!(rtp_count, 0, "stale RTP frames must be dropped");
                        break;
                    }
                }
                notified.await;
            }
        })
        .await
        .expect("control frames were evicted or delayed");
        tunnel.close();
    }

    #[tokio::test(start_paused = true)]
    async fn tunnel_ephemeral_flood_never_evicts_or_preempts_rtcp_stats_or_rtp() {
        struct HangingReader;
        impl ReliableReader for HangingReader {
            fn read_frame<'a>(
                &'a mut self,
                _dst: &'a mut Vec<u8>,
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                Box::pin(std::future::pending())
            }
        }
        struct GateWriter {
            gate: Arc<tokio::sync::Notify>,
            started: Arc<tokio::sync::Notify>,
            written: Arc<Mutex<Vec<Vec<u8>>>>,
            written_notify: Arc<tokio::sync::Notify>,
        }
        impl ReliableWriter for GateWriter {
            fn write_frame<'a>(
                &'a mut self,
                frame: &'a [u8],
            ) -> BoxFuture<'a, Result<(), SignalError>> {
                let data = frame.to_vec();
                let gate = Arc::clone(&self.gate);
                let started = Arc::clone(&self.started);
                let written = Arc::clone(&self.written);
                let written_notify = Arc::clone(&self.written_notify);
                Box::pin(async move {
                    if data[0] == 0x10 {
                        started.notify_one();
                        gate.notified().await;
                    }
                    written.lock().unwrap().push(data);
                    written_notify.notify_waiters();
                    Ok(())
                })
            }
            fn close<'a>(&'a mut self) -> BoxFuture<'a, ()> {
                Box::pin(async {})
            }
        }

        let gate = Arc::new(tokio::sync::Notify::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let written = Arc::new(Mutex::new(Vec::new()));
        let written_notify = Arc::new(tokio::sync::Notify::new());
        let (mut link, tunnel) = TunnelMediaConn::wrap(ReliableLink {
            transport: "tcp",
            reader: Box::new(HangingReader),
            writer: Box::new(GateWriter {
                gate: Arc::clone(&gate),
                started: Arc::clone(&started),
                written: Arc::clone(&written),
                written_notify: Arc::clone(&written_notify),
            }),
        });
        let sig_task = tokio::spawn(async move {
            link.writer.write_frame(&[0x10, 0x01]).await.unwrap();
        });
        started.notified().await;

        for _ in 0..TUNNEL_MEDIA_QUEUE_CAP {
            assert!(tunnel.send_ephemeral(&[0x01, 0x02]).is_ok());
        }
        assert!(
            tunnel.send_ephemeral(&[0x01, 0x03]).is_err(),
            "ephemeral must drop once the queue is full"
        );
        assert!(tunnel.send_rtp(&[0x80; 12]));
        assert!(tunnel.send_rtcp(&[0x80; 8]));
        assert!(tunnel
            .send_stats(1, false, &[], AudioHealthStats::default())
            .is_ok());
        assert!(
            tunnel.send_ephemeral(&[0x01, 0x04]).is_err(),
            "ephemeral must not evict RTP or control frames"
        );

        gate.notify_one();
        sig_task.await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let notified = written_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let snap = written.lock().unwrap();
                    if snap.len() >= 5 {
                        assert_eq!(snap[0][0], 0x10);
                        assert_eq!(snap[1][0], FLOW_RTCP as u8);
                        assert_eq!(snap[2][0], FLOW_STATS as u8);
                        assert_eq!(snap[3][0], FLOW_RTP as u8);
                        assert_eq!(snap[4][0], FLOW_EPHEMERAL as u8);
                        break;
                    }
                }
                notified.await;
            }
        })
        .await
        .expect("frames did not drain in priority order");
        tunnel.close();
    }

    #[tokio::test(start_paused = true)]
    async fn race_quic_wins_over_faster_tcp_during_prefer_hold() {
        let tcp_dropped = Arc::new(AtomicBool::new(false));
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let start = tokio::time::Instant::now();
        let tcp_flag = Arc::clone(&tcp_dropped);
        let winner = race_quic_tcp(
            async {
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                Ok::<_, SignalError>("quic")
            },
            move || async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok::<_, SignalError>(DropFlag(tcp_flag))
            },
            Duration::from_millis(600),
            Duration::from_millis(1_800),
        )
        .await;
        assert!(matches!(winner, Some(DialWinner::Quic("quic"))));
        assert_eq!(start.elapsed(), Duration::from_millis(1_500));
        assert!(
            tcp_dropped.load(Ordering::Acquire),
            "held TCP link must be dropped when QUIC wins"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn race_held_tcp_promotes_at_prefer_hold_when_quic_hangs() {
        let start = tokio::time::Instant::now();
        let winner = race_quic_tcp(
            async { std::future::pending::<Result<&'static str, SignalError>>().await },
            || async {
                tokio::time::sleep(Duration::from_millis(70)).await;
                Ok::<_, SignalError>("tcp")
            },
            Duration::from_millis(600),
            Duration::from_millis(1_800),
        )
        .await;
        assert!(matches!(winner, Some(DialWinner::Tcp("tcp"))));
        assert_eq!(start.elapsed(), Duration::from_millis(1_800));
    }

    #[tokio::test(start_paused = true)]
    async fn race_held_tcp_promotes_immediately_when_quic_fails_mid_hold() {
        let start = tokio::time::Instant::now();
        let winner = race_quic_tcp(
            async {
                tokio::time::sleep(Duration::from_millis(800)).await;
                Err::<&'static str, _>(SignalError::Transport("icmp unreachable".into()))
            },
            || async {
                tokio::time::sleep(Duration::from_millis(70)).await;
                Ok::<_, SignalError>("tcp")
            },
            Duration::from_millis(600),
            Duration::from_millis(1_800),
        )
        .await;
        assert!(matches!(winner, Some(DialWinner::Tcp("tcp"))));
        assert_eq!(start.elapsed(), Duration::from_millis(800));
    }

    #[tokio::test(start_paused = true)]
    async fn race_fast_quic_error_starts_tcp_without_stagger() {
        let start = tokio::time::Instant::now();
        let winner = race_quic_tcp(
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Err::<&'static str, _>(SignalError::Transport("refused".into()))
            },
            || async {
                tokio::time::sleep(Duration::from_millis(30)).await;
                Ok::<_, SignalError>("tcp")
            },
            Duration::from_millis(600),
            Duration::from_millis(1_800),
        )
        .await;
        assert!(matches!(winner, Some(DialWinner::Tcp("tcp"))));
        assert_eq!(start.elapsed(), Duration::from_millis(50));
    }

    #[tokio::test(start_paused = true)]
    async fn dns_hedge_recovers_from_stalled_primary_lookup() {
        let start = tokio::time::Instant::now();
        let res = hedge_lookup(
            async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Err::<&'static str, _>(SignalError::Transport("primary timeout".into()))
            },
            || async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok::<_, SignalError>("hedged")
            },
            Duration::from_millis(300),
        )
        .await;
        assert_eq!(res.unwrap(), "hedged");
        assert_eq!(start.elapsed(), Duration::from_millis(320));
    }

    #[tokio::test(start_paused = true)]
    async fn dns_hedge_does_not_start_second_when_primary_fast() {
        let second_started = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&second_started);
        let res = hedge_lookup(
            async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Ok::<_, SignalError>("primary")
            },
            move || {
                flag.store(true, Ordering::Release);
                async { Ok::<_, SignalError>("hedged") }
            },
            Duration::from_millis(300),
        )
        .await;
        assert_eq!(res.unwrap(), "primary");
        assert!(!second_started.load(Ordering::Acquire));
    }
}
