//! Poll-only event queue, token broker, signal listener, and bounded inbound RTP/RTCP queues.
use super::*;

/// A ring endpoint has one owner at a time. Reject overlapping JNI calls without waiting.
pub(super) struct Endpoint<T>(Mutex<T>);

impl<T> Endpoint<T> {
    pub(super) fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }

    pub(super) fn try_with<R>(&self, f: impl FnOnce(&mut T) -> R) -> Option<R> {
        let mut guard = match self.0.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::WouldBlock) => return None,
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
        };
        Some(f(&mut guard))
    }
}

// -----------------------------------------------------------------------------
// Poll-only event queue (bounded reliable FIFO)
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EventPriority {
    /// May be dropped on overflow (sets `resync_required`).
    Delta,
    /// Evicted after `Delta` and before `Critical` (`state_changed`, `error`).
    Replaceable,
    /// Always preserved across queue pressure (attached, snapshot, grants, remote mute, token, closed).
    Critical,
}

pub(super) struct EventQueueInner {
    pub(super) reliable: VecDeque<(EventPriority, String)>,
    pub(super) pending_audio_levels: Vec<media_base::level::TrackAudioLevel>,
    pub(super) spare_audio_levels: Vec<media_base::level::TrackAudioLevel>,
    pub(super) pending_audio_pub_track_id: u32,
    pub(super) resync_notice_needed: bool,
    pub(super) critical_dropped: u64,
    pub(super) closed: bool,
}

pub(super) struct EventQueue {
    pub(super) inner: Mutex<EventQueueInner>,
    pub(super) cv: Condvar,
}

fn is_closed_event(ev: &str) -> bool {
    mini_json::parse_value(ev)
        .ok()
        .and_then(|v| {
            v.as_object()
                .and_then(|o| o.get("type"))
                .and_then(JsonVal::as_str)
                .map(|t| t == "closed")
        })
        .unwrap_or(false)
}

impl EventQueue {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(EventQueueInner {
                reliable: VecDeque::new(),
                pending_audio_levels: Vec::with_capacity(
                    media_base::engine::MAX_AUDIO_LEVEL_ENTRIES,
                ),
                spare_audio_levels: Vec::with_capacity(media_base::engine::MAX_AUDIO_LEVEL_ENTRIES),
                pending_audio_pub_track_id: 1,
                resync_notice_needed: false,
                critical_dropped: 0,
                closed: false,
            }),
            cv: Condvar::new(),
        })
    }

    pub(super) fn push_reliable(&self, priority: EventPriority, json_event: String) {
        if let Ok(mut g) = self.inner.lock() {
            if priority == EventPriority::Delta && g.reliable.len() >= MAX_RELIABLE_EVENTS {
                g.resync_notice_needed = true;
                return;
            }
            if g.reliable.len() >= MAX_RELIABLE_EVENTS {
                // Evict oldest droppable delta first, then replaceable state/error entries,
                // before ever evicting a lifecycle-critical event.
                if let Some(pos) = g
                    .reliable
                    .iter()
                    .position(|(p, _)| *p == EventPriority::Delta)
                {
                    g.reliable.remove(pos);
                    g.resync_notice_needed = true;
                } else if let Some(pos) = g
                    .reliable
                    .iter()
                    .position(|(p, _)| *p == EventPriority::Replaceable)
                {
                    g.reliable.remove(pos);
                    g.resync_notice_needed = true;
                } else if priority == EventPriority::Replaceable {
                    g.resync_notice_needed = true;
                    return;
                } else {
                    g.reliable.pop_front();
                    g.critical_dropped = g.critical_dropped.saturating_add(1);
                    g.resync_notice_needed = true;
                }
            }
            g.reliable.push_back((priority, json_event));
            self.cv.notify_one();
        }
    }

    pub(super) fn push_audio_levels(
        &self,
        levels: &[media_base::level::TrackAudioLevel],
        pub_track_id: u32,
    ) {
        if levels.is_empty() {
            return;
        }
        if let Ok(mut g) = self.inner.lock() {
            if g.closed {
                return;
            }
            g.pending_audio_pub_track_id = pub_track_id;
            for lv in levels {
                if let Some(existing) = g.pending_audio_levels.iter_mut().find(|e| {
                    e.is_local == lv.is_local
                        && e.participant_id == lv.participant_id
                        && e.track_id == lv.track_id
                }) {
                    *existing = *lv;
                } else if g.pending_audio_levels.len() < media_base::engine::MAX_AUDIO_LEVEL_ENTRIES
                {
                    g.pending_audio_levels.push(*lv);
                }
            }
            self.cv.notify_one();
        }
    }

    pub(super) fn close(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
            g.pending_audio_levels.clear();
            self.cv.notify_all();
        }
    }

    #[cfg(test)]
    pub(super) fn poll(&self, timeout: Duration) -> Option<String> {
        self.poll_with_levels(timeout, |levels, pub_track_id| {
            JsonWriter::object_string(|o| {
                o.field_str("type", "audio_levels");
                o.field_with("levels", |w| {
                    w.write_array(|arr| {
                        for lv in levels {
                            arr.push_object(|item| {
                                item.field_u32("participant_id", lv.participant_id);
                                item.field_str("user_id", "");
                                item.field_str("session_id", "");
                                item.field_u32(
                                    "track_id",
                                    if lv.is_local {
                                        pub_track_id
                                    } else {
                                        lv.track_id
                                    },
                                );
                                item.field_u32("ssrc", lv.ssrc);
                                item.field_f32("level", lv.level);
                                item.field_u8("dbov", lv.dbov);
                                item.field_bool("is_speaking", lv.is_speaking);
                                item.field_bool("is_local", lv.is_local);
                                item.field_bool("from_extension", lv.from_extension);
                            });
                        }
                    });
                });
            })
        })
    }

    pub(super) fn poll_with_levels(
        &self,
        timeout: Duration,
        format_levels: impl FnOnce(&[media_base::level::TrackAudioLevel], u32) -> String,
    ) -> Option<String> {
        let deadline = Instant::now() + timeout;
        let mut g = self.inner.lock().ok()?;
        loop {
            if let Some((_, ev)) = g.reliable.pop_front() {
                if g.resync_notice_needed && is_closed_event(&ev) {
                    g.resync_notice_needed = false;
                    g.critical_dropped = 0;
                }
                return Some(ev);
            }
            if g.resync_notice_needed && !g.closed {
                g.resync_notice_needed = false;
                let critical_dropped = std::mem::take(&mut g.critical_dropped);
                let message = if critical_dropped > 0 {
                    format!(
                        "event queue overflowed ({critical_dropped} critical event(s) dropped); fetch snapshot to resync state"
                    )
                } else {
                    "event queue overflowed; fetch snapshot to resync state".into()
                };
                return Some(JsonWriter::object_string(|o| {
                    o.field_str("type", "error");
                    o.field_str("code", "event_overflow");
                    o.field_str("message", &message);
                }));
            }
            if g.closed {
                return None;
            }
            if !g.pending_audio_levels.is_empty() {
                let mut drained = std::mem::take(&mut g.spare_audio_levels);
                drained.clear();
                if drained.capacity() < media_base::engine::MAX_AUDIO_LEVEL_ENTRIES {
                    drained.reserve(media_base::engine::MAX_AUDIO_LEVEL_ENTRIES);
                }
                std::mem::swap(&mut g.pending_audio_levels, &mut drained);
                let pub_track_id = g.pending_audio_pub_track_id;
                drop(g);
                let formatted = format_levels(&drained, pub_track_id);
                drained.clear();
                if let Ok(mut g) = self.inner.lock() {
                    if g.spare_audio_levels.capacity() < drained.capacity() {
                        g.spare_audio_levels = drained;
                    }
                }
                return Some(formatted);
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

pub(super) struct TokenBrokerInner {
    pub(super) next_req_id: u64,
    pub(super) prefetched: Option<String>,
    pub(super) waiters: HashMap<u64, oneshot::Sender<String>>,
    pub(super) closed: bool,
}

pub(super) struct TokenBroker {
    pub(super) inner: Mutex<TokenBrokerInner>,
    pub(super) events: Arc<EventQueue>,
}

pub(super) struct WaiterGuard {
    pub(super) broker: Arc<TokenBroker>,
    pub(super) req_id: u64,
    pub(super) armed: bool,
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
    pub(super) fn new(initial_token: Option<String>, events: Arc<EventQueue>) -> Arc<Self> {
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
    pub(super) fn supply(&self, request_id: u64, jwt: String) {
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

    pub(super) fn close(&self) {
        let waiters = {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            g.closed = true;
            g.prefetched = None;
            std::mem::take(&mut g.waiters)
        };
        drop(waiters);
    }

    #[cfg(test)]
    pub(super) fn pending_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiters
            .len()
    }
}

pub(super) struct TokenProviderBroker(pub(super) Arc<TokenBroker>);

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
                if g.waiters.len() >= MAX_RELIABLE_EVENTS {
                    return Err(SignalError::Unavailable(
                        "too many pending token requests".into(),
                    ));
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
                JsonWriter::object_string(|o| {
                    o.field_str("type", "token_required");
                    o.field_u64("request_id", req_id);
                }),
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

pub(super) const MAX_DEPARTED_IDENTITIES: usize = 512;

#[derive(Default)]
pub(super) struct ParticipantIdentityCache {
    live: HashMap<u32, (String, String)>,
    departed: HashMap<u32, (String, String, u64)>,
    next_seq: u64,
}

impl ParticipantIdentityCache {
    pub(super) fn apply_delta(&mut self, delta: &StateDelta) {
        if delta.is_snapshot {
            let mut prev_live = std::mem::take(&mut self.live);
            for p in &delta.upserted {
                prev_live.remove(&p.participant_id);
                self.departed.remove(&p.participant_id);
                self.live
                    .insert(p.participant_id, (p.user_id.clone(), p.session_id.clone()));
            }
            for (pid, (u, s)) in prev_live {
                self.next_seq = self.next_seq.wrapping_add(1);
                self.departed.insert(pid, (u, s, self.next_seq));
            }
        } else {
            for pid in &delta.removed {
                if let Some((u, s)) = self.live.remove(pid) {
                    self.next_seq = self.next_seq.wrapping_add(1);
                    self.departed.insert(*pid, (u, s, self.next_seq));
                }
            }
            for p in &delta.upserted {
                self.departed.remove(&p.participant_id);
                self.live
                    .insert(p.participant_id, (p.user_id.clone(), p.session_id.clone()));
            }
        }
        if self.departed.len() > MAX_DEPARTED_IDENTITIES {
            let mut order: Vec<(u64, u32)> = self
                .departed
                .iter()
                .map(|(&pid, (_, _, seq))| (*seq, pid))
                .collect();
            let drop_count = order.len() - MAX_DEPARTED_IDENTITIES;
            order.select_nth_unstable_by_key(drop_count, |&(seq, _)| seq);
            for &(_, pid) in &order[..drop_count] {
                self.departed.remove(&pid);
            }
        }
    }

    pub(super) fn lookup(&self, pid: u32) -> Option<(&str, &str)> {
        self.departed
            .get(&pid)
            .map(|(u, s, _)| (u.as_str(), s.as_str()))
            .or_else(|| self.live.get(&pid).map(|(u, s)| (u.as_str(), s.as_str())))
    }

    pub(super) fn evict_departed(&mut self, pid: u32) {
        self.departed.remove(&pid);
    }

    pub(super) fn clear(&mut self) {
        self.live.clear();
        self.departed.clear();
    }

    #[cfg(test)]
    pub(super) fn insert_departed_for_test(&mut self, pid: u32, user_id: &str, session_id: &str) {
        self.next_seq = self.next_seq.wrapping_add(1);
        self.departed.insert(
            pid,
            (user_id.to_owned(), session_id.to_owned(), self.next_seq),
        );
    }

    #[cfg(test)]
    pub(super) fn live_len(&self) -> usize {
        self.live.len()
    }

    #[cfg(test)]
    pub(super) fn departed_len(&self) -> usize {
        self.departed.len()
    }

    #[cfg(test)]
    pub(super) fn has_live(&self, pid: u32) -> bool {
        self.live.contains_key(&pid)
    }

    #[cfg(test)]
    pub(super) fn has_departed(&self, pid: u32) -> bool {
        self.departed.contains_key(&pid)
    }
}

pub(super) struct HostListener {
    pub(super) events: Arc<EventQueue>,
    pub(super) shutdown: Arc<Notify>,
    pub(super) media_blocked: Arc<AtomicBool>,
    pub(super) transport_is_quic: Arc<AtomicBool>,
    pub(super) inbound_dirty: Arc<AtomicBool>,
    pub(super) inbound_auth_gen: Arc<AtomicU64>,
    pub(super) has_snapshot: Arc<AtomicBool>,
    pub(super) last_epoch: AtomicU32,
    pub(super) last_generation: AtomicU32,
    pub(super) last_session: Mutex<String>,
    pub(super) self_participant_id: Arc<AtomicU32>,
    pub(super) self_session_id: Arc<Mutex<String>>,
    pub(super) participant_identities: Arc<Mutex<ParticipantIdentityCache>>,
    pub(super) closed_once: Arc<AtomicBool>,
}

impl Listener for HostListener {
    fn on_attached(&self, info: AttachedInfo) {
        if info.e2ee_enabled {
            self.media_blocked.store(true, Ordering::Release);
            self.events.push_reliable(
                EventPriority::Critical,
                JsonWriter::object_string(|o| {
                    o.field_str("type", "error");
                    o.field_str("code", "e2ee_unsupported");
                    o.field_str(
                        "message",
                        "SFU requires E2EE which is not supported by this Android audio host",
                    );
                }),
            );
            self.shutdown.notify_one();
            return;
        }
        self.transport_is_quic
            .store(info.transport == "quic", Ordering::Release);
        let prev_epoch = self.last_epoch.swap(info.epoch, Ordering::AcqRel);
        self.last_generation
            .store(info.generation, Ordering::Release);
        self.self_participant_id
            .store(info.self_participant_id, Ordering::Release);
        {
            let mut sid = self
                .self_session_id
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *sid = info.session_id.clone();
        }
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

        let ev = JsonWriter::object_string(|o| {
            o.field_str("type", "attached");
            o.field_str("session_id", &info.session_id);
            o.field_u32("self_participant_id", info.self_participant_id);
            o.field_u32("epoch", info.epoch);
            o.field_u32("started_at_unix", info.started_at_unix);
            o.field_bool("e2ee_enabled", info.e2ee_enabled);
            o.field_u32("generation", info.generation);
            o.field_str("url", &info.url);
            o.field_str("transport", info.transport);
            o.field_bool("media_capable", info.media_capable);
        });
        self.events.push_reliable(EventPriority::Critical, ev);

        if !info.media_capable {
            let msg = format!("connected over {} without media transport", info.transport);
            self.events.push_reliable(
                EventPriority::Replaceable,
                JsonWriter::object_string(|o| {
                    o.field_str("type", "error");
                    o.field_str("code", "media_unavailable");
                    o.field_str("message", &msg);
                }),
            );
        }
    }

    fn on_state_delta(&self, delta: StateDelta) {
        if delta.is_snapshot {
            self.has_snapshot.store(true, Ordering::Release);
        }
        if delta.is_snapshot || !delta.upserted.is_empty() || !delta.removed.is_empty() {
            let mut ids = self
                .participant_identities
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            ids.apply_delta(&delta);
        }
        self.inbound_dirty.store(true, Ordering::Release);
        let ev = JsonWriter::object_string(|o| {
            o.field_str("type", "state_delta");
            o.field_u32("epoch", delta.epoch);
            o.field_u32("version", delta.version);
            o.field_bool("is_snapshot", delta.is_snapshot);
            o.field_bool("truncated", delta.truncated);
            o.field_u32("total", delta.total);
            o.field_u32("anonymous", delta.anonymous);
            o.field_bool("pins_changed", delta.pins_changed);
            o.field_u32_array("pins", &delta.pins);
            o.field_with("upserted", |w| {
                w.write_array(|arr| {
                    for p in &delta.upserted {
                        arr.push_object(|po| write_participant(po, p));
                    }
                });
            });
            o.field_u32_array("removed", &delta.removed);
        });
        let prio = if delta.is_snapshot {
            EventPriority::Critical
        } else {
            EventPriority::Delta
        };
        self.events.push_reliable(prio, ev);
    }

    fn on_session_update(&self, dir: SessionUpdate) {
        if dir.inbound_tracks.is_some() {
            let gen = self.last_generation.load(Ordering::Acquire);
            self.inbound_auth_gen
                .store(gen as u64 + 1, Ordering::Release);
            self.inbound_dirty.store(true, Ordering::Release);
        }
        let ev = JsonWriter::object_string(|o| {
            write_session_update_fields(o, &dir);
            o.field_str("type", "session_update");
        });
        self.events.push_reliable(EventPriority::Critical, ev);
    }

    fn on_custom_event(&self, ev: CustomEvent) {
        let data_b64 = base64_encode(&ev.data);
        let msg = JsonWriter::object_string(|o| {
            o.field_str("type", "custom_event");
            o.field_str("name", &ev.name);
            o.field_str("data_b64", &data_b64);
        });
        self.events.push_reliable(EventPriority::Delta, msg);
    }

    fn on_connection_state_changed(&self, from: ClientState, to: ClientState) {
        let ev = JsonWriter::object_string(|o| {
            o.field_str("type", "state_changed");
            o.field_str("from", from.as_str());
            o.field_str("to", to.as_str());
        });
        self.events.push_reliable(EventPriority::Replaceable, ev);
    }

    fn on_closed(&self, code: CloseCode) {
        self.transport_is_quic.store(false, Ordering::Release);
        self.has_snapshot.store(false, Ordering::Release);
        self.self_participant_id.store(0, Ordering::Release);
        {
            let mut sid = self
                .self_session_id
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            sid.clear();
        }
        {
            self.participant_identities
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
        }
        if !self.closed_once.swap(true, Ordering::AcqRel) {
            if code == CloseCode::E2eeRequired && !self.media_blocked.swap(true, Ordering::AcqRel) {
                self.events.push_reliable(
                    EventPriority::Critical,
                    JsonWriter::object_string(|o| {
                        o.field_str("type", "error");
                        o.field_str("code", "e2ee_unsupported");
                        o.field_str(
                            "message",
                            "SFU requires E2EE which is not supported by this Android audio host",
                        );
                    }),
                );
            }
            let ev = JsonWriter::object_string(|o| {
                o.field_str("type", "closed");
                o.field_str("code", code.as_str());
            });
            self.events.push_reliable(EventPriority::Critical, ev);
        }
        self.shutdown.notify_one();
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

pub(super) const MAX_INLINE_RTP: usize = 1500;

pub(super) struct InboundRtp {
    pub(super) generation: u32,
    pub(super) arrival: Instant,
    pub(super) pt: u8,
    pub(super) ssrc: u32,
    pub(super) raw: [u8; MAX_INLINE_RTP],
    pub(super) raw_len: u16,
}

impl InboundRtp {
    pub(super) fn raw(&self) -> &[u8] {
        &self.raw[..self.raw_len as usize]
    }

    #[cfg(test)]
    pub(super) fn from_parts(
        generation: u32,
        arrival: Instant,
        pt: u8,
        seq: u16,
        ts: u32,
        ssrc: u32,
        payload: Vec<u8>,
    ) -> Self {
        let wire = encode_rtp(pt, false, seq, ts, ssrc, &payload);
        assert!(wire.len() <= MAX_INLINE_RTP, "test RTP exceeds MTU");
        let mut raw = [0u8; MAX_INLINE_RTP];
        raw[..wire.len()].copy_from_slice(&wire);
        Self {
            generation,
            arrival,
            pt,
            ssrc,
            raw,
            raw_len: wire.len() as u16,
        }
    }

    #[cfg(test)]
    pub(super) fn from_wire(generation: u32, arrival: Instant, wire: Vec<u8>) -> Self {
        assert!(wire.len() <= MAX_INLINE_RTP, "test RTP exceeds MTU");
        let (pt, _seq, _ts, ssrc, _payload_offset, _payload_len) =
            decode_rtp_span(&wire).expect("valid test RTP packet");
        let mut raw = [0u8; MAX_INLINE_RTP];
        raw[..wire.len()].copy_from_slice(&wire);
        Self {
            generation,
            arrival,
            pt,
            ssrc,
            raw,
            raw_len: wire.len() as u16,
        }
    }
}

pub(super) struct InboundRtcpQueue {
    pub(super) buf: Mutex<VecDeque<(u32, Vec<u8>)>>,
    pub(super) closed: AtomicBool,
}

impl InboundRtcpQueue {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            buf: Mutex::new(VecDeque::with_capacity(INBOUND_RTCP_CAP)),
            closed: AtomicBool::new(false),
        })
    }

    pub(super) fn push(&self, generation: u32, pkt: Vec<u8>) {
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

    pub(super) fn pop(&self) -> Option<(u32, Vec<u8>)> {
        self.buf.lock().ok()?.pop_front()
    }

    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut q) = self.buf.lock() {
            q.clear();
        }
    }
}

pub(super) struct InboundRtpQueue {
    pub(super) buf: Mutex<VecDeque<InboundRtp>>,
    pub(super) notify: Notify,
    pub(super) active_gen: AtomicU32,
    pub(super) min_gen: AtomicU32,
    pub(super) drops: AtomicU64,
    pub(super) closed: AtomicBool,
    pub(super) inbound_dirty: Arc<AtomicBool>,
}

impl InboundRtpQueue {
    pub(super) fn new(inbound_dirty: Arc<AtomicBool>) -> Arc<Self> {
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

    pub(super) fn on_generation(&self, generation: u32) {
        if generation == 0 {
            return;
        }
        let prev = self.active_gen.fetch_max(generation, Ordering::AcqRel);
        if generation >= prev {
            self.min_gen.fetch_max(generation, Ordering::AcqRel);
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

    pub(super) fn on_handover_generation(&self, prev_gen: u32, new_gen: u32) {
        if new_gen == 0 {
            return;
        }
        self.active_gen.fetch_max(new_gen, Ordering::AcqRel);
        let floor = if prev_gen > 0 && prev_gen < new_gen {
            prev_gen
        } else {
            new_gen
        };
        self.min_gen.fetch_max(floor, Ordering::AcqRel);
        if let Ok(mut q) = self.buf.lock() {
            q.retain(|p| p.generation == 0 || p.generation >= floor);
        }
        self.inbound_dirty.store(true, Ordering::Release);
        self.notify.notify_one();
    }

    pub(super) fn push(&self, pkt: InboundRtp) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if let Ok(mut q) = self.buf.lock() {
            if self.closed.load(Ordering::Acquire) {
                return;
            }
            let floor = self.min_gen.load(Ordering::Acquire);
            if pkt.generation != 0 && floor != 0 && pkt.generation < floor {
                self.drops.fetch_add(1, Ordering::Relaxed);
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

    pub(super) fn pop(&self) -> Option<InboundRtp> {
        self.buf.lock().ok()?.pop_front()
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut q) = self.buf.lock() {
            q.clear();
        }
        self.notify.notify_waiters();
    }

    pub(super) fn active_generation(&self) -> u32 {
        self.active_gen.load(Ordering::Acquire)
    }

    pub(super) fn min_generation(&self) -> u32 {
        self.min_gen.load(Ordering::Acquire)
    }

    pub(super) fn tighten_min_generation(&self, gen: u32) {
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
    pub(super) fn len(&self) -> usize {
        self.buf.lock().map(|q| q.len()).unwrap_or(0)
    }
}

pub(super) struct HostMediaSink {
    pub(super) queue: Arc<InboundRtpQueue>,
    pub(super) rtcp_queue: Arc<InboundRtcpQueue>,
}

impl MediaSink for HostMediaSink {
    fn on_rtp(&self, pkt: &[u8]) {
        self.on_rtp_with_gen(0, pkt);
    }

    fn on_rtp_with_gen(&self, generation: u32, pkt: &[u8]) {
        if pkt.len() > MAX_INLINE_RTP {
            return;
        }
        if let Some((pt, _seq, _ts, ssrc, _payload_offset, payload_len)) = decode_rtp_span(pkt) {
            if payload_len > 0 {
                let mut raw = [0u8; MAX_INLINE_RTP];
                raw[..pkt.len()].copy_from_slice(pkt);
                self.queue.push(InboundRtp {
                    generation,
                    arrival: Instant::now(),
                    pt,
                    ssrc,
                    raw,
                    raw_len: pkt.len() as u16,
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
